package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

	// Verify GetContract returns an isolated copy (R11-P1-01) so caller
	// mutations do not silently diverge layout from committed metadata, while
	// storageLayoutMatchesMeta still detects internal obj.contractMeta mutations.
	gotMeta := s2.GetContract(addr)
	addrHash1, _, hashSlot1 := s2.resolveStorageLayout(addr)
	obj := s2.getStateObject(addr)
	if !obj.storageKeyLayoutCached || !obj.storageLayoutFromMeta || hashSlot1 {
		t.Fatalf("expected cached layout from materialized meta: cached=%v fromMeta=%v hashSlot=%v",
			obj.storageKeyLayoutCached, obj.storageLayoutFromMeta, hashSlot1)
	}
	gotMeta.TrxHash[0] ^= 0xff
	addrHashAfterCallerEdit, _, _ := s2.resolveStorageLayout(addr)
	if addrHashAfterCallerEdit != addrHash1 {
		t.Fatal("mutating GetContract return value unexpectedly mutated cached StateDB storage layout")
	}
	obj.contractMeta.TrxHash[0] ^= 0xff
	if obj.storageLayoutMatchesMeta() {
		t.Fatal("storageLayoutMatchesMeta failed to detect internal obj.contractMeta.TrxHash mutation")
	}
	addrHash2, _, _ := s2.resolveStorageLayout(addr)
	if addrHash2 == addrHash1 {
		t.Fatal("resolveStorageLayout failed to recompute after internal obj.contractMeta.TrxHash mutation")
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

	// Nested rollback A -> B (SetState Y) -> Snapshot -> A -> Revert -> (Commit OR re-enter A -> Commit)
	// for BOTH typed SetContract and generic SetAccountKV/DeleteAccountKV under both history modes,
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

		// R4-P1-01: Nested dirty rollback + re-entry (typed SetContract and generic KV, with/without history).
		metaABytes, err := statecodec.Marshal(metaA)
		if err != nil {
			t.Fatal(err)
		}
		metaBBytes, err := statecodec.Marshal(metaB)
		if err != nil {
			t.Fatal(err)
		}
		vZ := tcommon.Hash{31: 0xee}
		for _, withHistory := range []bool{false, true} {
			for _, useGenericKV := range []bool{false, true} {
				for _, reenterA := range []bool{false, true} {
					for _, secondSetZ := range []bool{false, true} {
						if !reenterA && secondSetZ {
							continue
						}
						diskR := ethrawdb.NewMemoryDatabase()
						dbR := NewDatabase(diskR)
						b1Hash := tcommon.Hash{31: 1}
						b2Hash := tcommon.Hash{31: 2}

						seed, err := New(tcommon.Hash{}, dbR)
						if err != nil {
							t.Fatal(err)
						}
						if withHistory {
							seed.BeginDomainChangeJournalCapture(diskR, 1, b1Hash, 1, 1)
						}
						mSeed := seed.DomainChangeJournalMark()
						seed.CreateAccount(addr, corepb.AccountType_Contract)
						seed.SetContract(addr, metaA)
						addrHashA, _, _ := seed.resolveStorageLayout(addr)
						legKeyA := seed.LegacyTVMStorageRowKey(addr, slot)
						optKeyA := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slot)
						if err := seed.SetAccountKV(addr, kvdomains.ContractStorage, legKeyA[:], vLeg[:]); err != nil {
							t.Fatal(err)
						}
						if err := seed.SetAccountKV(addr, kvdomains.ContractStorage, optKeyA, vX[:]); err != nil {
							t.Fatal(err)
						}
						if withHistory {
							if err := seed.FlushDomainChangesSince(mSeed, 1); err != nil {
								t.Fatal(err)
							}
						}
						r1, _, err := seed.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
						if err != nil {
							t.Fatal(err)
						}
						// Explicitly verify BOTH durable legacy(A,K)=vLeg and opt(A,K)=vX exist on disk before run!
						if got, ok, err := rawdb.ReadStateKVLatest(diskR, addr, 0, kvdomains.ContractStorage, legKeyA[:]); err != nil || !ok || !bytes.Equal(got, vLeg[:]) {
							t.Fatalf("seed legacy(A,K)=(%x,%v,%v), want %x", got, ok, err, vLeg[:])
						}
						if got, ok, err := rawdb.ReadStateKVLatest(diskR, addr, 0, kvdomains.ContractStorage, optKeyA); err != nil || !ok || !bytes.Equal(got, vX[:]) {
							t.Fatalf("seed opt(A,K)=(%x,%v,%v), want %x", got, ok, err, vX[:])
						}

						run, err := New(r1, dbR)
						if err != nil {
							t.Fatal(err)
						}
						if withHistory {
							run.BeginDomainChangeJournalCapture(diskR, 2, b2Hash, 2, 2)
						}
						mRun := run.DomainChangeJournalMark()
						setMeta := func(toA bool) {
							if useGenericKV {
								if toA {
									if err := run.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaABytes); err != nil {
										t.Fatal(err)
									}
								} else {
									if err := run.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaBBytes); err != nil {
										t.Fatal(err)
									}
								}
							} else {
								if toA {
									run.SetContract(addr, metaA)
								} else {
									run.SetContract(addr, metaB)
								}
							}
						}
						// Switch A -> B, stage dirty logical Y, snapshot, switch to A (mutating reconciledAddrHash=A), revert!
						setMeta(false)
						run.SetState(addr, slot, vY)
						snap := run.Snapshot()
						setMeta(true)
						run.RevertToSnapshot(snap)

						want := vY
						if reenterA {
							setMeta(true)
							if secondSetZ {
								run.SetState(addr, slot, vZ)
								want = vZ
							}
						}
						run.FinalizeTransaction()
						if withHistory {
							if err := run.FlushDomainChangesSince(mRun, 2); err != nil {
								t.Fatal(err)
							}
						}
						r2, _, err := run.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
						if err != nil {
							t.Fatal(err)
						}
						rebuilt, err := statedomains.RebuildMuHashCommitment(diskR)
						if err != nil || rebuilt != r2 {
							t.Fatalf("hist=%v generic=%v reenter=%v setZ=%v MuHash=%s err=%v want %s",
								withHistory, useGenericKV, reenterA, secondSetZ, rebuilt.Hex(), err, r2.Hex())
						}
						_ = dbR.Close()

						dbCheck := NewDatabase(diskR)
						check, err := New(r2, dbCheck)
						if err != nil {
							t.Fatal(err)
						}
						// Verify opt(A,K) survived ONLY when !reenterA (committed under B), and was deleted when reenterA!
						// Check BEFORE tvm.Read (which migrates legacy -> opt when ProtectLegacyReads=false).
						optRaw, optExists, err := check.GetAccountKV(addr, kvdomains.ContractStorage, optKeyA)
						if err != nil {
							t.Fatal(err)
						}
						if reenterA && optExists {
							t.Fatalf("hist=%v generic=%v reenterA=true: stale opt(A,K)=%x survived Commit!", withHistory, useGenericKV, optRaw)
						}
						if !reenterA && (!optExists || !bytes.Equal(optRaw, vX[:])) {
							t.Fatalf("hist=%v generic=%v reenterA=false: opt(A,K)=(%x,%v), want (%x,true)", withHistory, useGenericKV, optRaw, optExists, vX[:])
						}
						gotStrict, err := check.GetStateStrict(addr, slot)
						if err != nil || gotStrict != want {
							t.Fatalf("hist=%v generic=%v reenter=%v setZ=%v reopened GetStateStrict=(%x,%v), want (%x,nil)",
								withHistory, useGenericKV, reenterA, secondSetZ, gotStrict, err, want)
						}
						tvm := &TVMStorage{Optimize: true}
						gotTVM, okTVM, oot, err := tvm.Read(check, addr, slot)
						if err != nil || oot || !okTVM || gotTVM != want {
							t.Fatalf("hist=%v generic=%v reenter=%v setZ=%v reopened TVMStorage.Read=(%x,%v,%v,%v), want (%x,true,false,nil)",
								withHistory, useGenericKV, reenterA, secondSetZ, gotTVM, okTVM, oot, err, want)
						}
						_ = dbCheck.Close()
					}
				}
			}
		}

		// Also verify generic DeleteAccountKV(ContractMetadata) nested rollback + re-entry against default address layout.
		diskDel := ethrawdb.NewMemoryDatabase()
		dbDel := NewDatabase(diskDel)
		t.Cleanup(func() { _ = dbDel.Close() })
		seedDel, err := New(tcommon.Hash{}, dbDel)
		if err != nil {
			t.Fatal(err)
		}
		seedDel.CreateAccount(addr, corepb.AccountType_Contract)
		seedDel.SetContract(addr, metaB)
		defaultAddrHash := javaStorageAddressHash(addr, nil)
		optDefault := appendOptimizedStorageRowKeyWithAddrHash(nil, defaultAddrHash, slot)
		if err := seedDel.SetAccountKV(addr, kvdomains.ContractStorage, optDefault, vX[:]); err != nil {
			t.Fatal(err)
		}
		rDel1, err := seedDel.Commit()
		if err != nil {
			t.Fatal(err)
		}
		runDel, err := New(rDel1, dbDel)
		if err != nil {
			t.Fatal(err)
		}
		runDel.SetState(addr, slot, vY)
		snapDel := runDel.Snapshot()
		if err := runDel.DeleteAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
			t.Fatal(err)
		}
		runDel.RevertToSnapshot(snapDel)
		if err := runDel.DeleteAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
			t.Fatal(err)
		}
		rDel2, err := runDel.Commit()
		if err != nil {
			t.Fatal(err)
		}
		checkDel, err := New(rDel2, dbDel)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := checkDel.GetStateStrict(addr, slot); err != nil || got != vY {
			t.Fatalf("DeleteAccountKV nested rollback+reentry GetStateStrict=(%x,%v), want (%x,nil)", got, err, vY)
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

// Round-5 R4-P1-02: Net-zero write-through on short nonzero (1/2/8/31-byte)
// legacy rows must canonicalize to 32B consistently across disk, MuHash,
// retained StateDB second mutation, and temporal history + unwind, while an
// untouched SetState(K, valShort) remains a true no-op.
func TestShortNonZeroLegacyNetZeroCanonicalizesMuHashAndHistory(t *testing.T) {
	shortValues := [][]byte{
		{0x7f},
		{0x12, 0x34},
		{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef},
		bytes.Repeat([]byte{0x5a}, 31),
	}
	vB := tcommon.Hash{31: 0xbb}
	vD := tcommon.Hash{31: 0xdd}

	for _, rawShort := range shortValues {
		valShort := tcommon.BytesToHash(rawShort)
		t.Run("len_"+string(rune('0'+len(rawShort)/10))+string(rune('0'+len(rawShort)%10)), func(t *testing.T) {
			addr := testAddr(0xe1)
			slot := tcommon.Hash{31: byte(len(rawShort))}
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			b3Hash := tcommon.Hash{31: 3}

			// Part A: Untouched SetState(K, valShort) stays a no-op; later SetState(K, vD) still matches MuHash.
			{
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })
				s1, _ := New(tcommon.Hash{}, db)
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				row := s1.LegacyTVMStorageRowKey(addr, slot)
				if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, row[:], rawShort); err != nil {
					t.Fatal(err)
				}
				r1, err := s1.Commit()
				if err != nil {
					t.Fatal(err)
				}
				s2, _ := New(r1, db)
				s2.SetState(addr, slot, valShort)
				if obj := s2.getStateObject(addr); len(obj.dirtyStorage) != 0 {
					t.Fatalf("untouched equal SetState dirtied storage: %d", len(obj.dirtyStorage))
				}
				s2.SetState(addr, slot, vD)
				r2, err := s2.Commit()
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("untouched then SetState(vD) MuHash mismatch: rebuilt=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
			}

			// Part B: Single-tx net-zero SetState(B) -> SetState(valShort) -> Commit -> retained StateDB SetState(D) -> Commit -> Unwind!
			{
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })
				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				row := s1.LegacyTVMStorageRowKey(addr, slot)
				if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, row[:], rawShort); err != nil {
					t.Fatal(err)
				}
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				m2 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot, vB)
				s2.SetState(addr, slot, valShort)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				// Disk must now hold canonical 32B valShort[:] and match MuHash rebuild.
				diskVal, okDisk, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, row[:])
				if err != nil || !okDisk || !bytes.Equal(diskVal, valShort[:]) {
					t.Fatalf("post-net-zero disk row=(%x,%v,%v), want canonical 32B %x", diskVal, okDisk, err, valShort[:])
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("post-net-zero MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, r2.Hex())
				}

				// Retained StateDB second mutation SetState(D) -> Commit must match MuHash rebuild!
				s2.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
				m3 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot, vD)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(m3, 3); err != nil {
					t.Fatal(err)
				}
				r3, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
					t.Fatalf("retained StateDB 2nd mutation MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, r3.Hex())
				}

				// Unwind block 3 -> block 2 -> block 1 must restore exact rawShort bytes & exact MuHash roots!
				u2, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
					r2,
				)
				if err != nil || u2 != r2 {
					t.Fatalf("unwind 3->2=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind 2->1=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
				restored, okRestored, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, row[:])
				if err != nil || !okRestored || !bytes.Equal(restored, rawShort) {
					t.Fatalf("unwound row=(%x,%v,%v), want original short %x", restored, okRestored, err, rawShort)
				}
			}

			// Part C: Two-tx write-through net-zero (Tx2: B, Tx3: valShort) temporal history + unwind.
			{
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })
				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				row := s1.LegacyTVMStorageRowKey(addr, slot)
				if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, row[:], rawShort); err != nil {
					t.Fatal(err)
				}
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}
				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
				mTx2 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot, vB)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
					t.Fatal(err)
				}
				mTx3 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot, valShort)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("2-tx net-zero MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				reader := NewPersistentHistoryReader(disk, nil, 2)
				if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, row[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vB[:]) {
					t.Fatalf("AsOfTxNum(2)=(%x,%v,%v), want %x", got, ok, err, vB[:])
				}
				if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, row[:], 3, 3); err != nil || !ok || !bytes.Equal(got, valShort[:]) {
					t.Fatalf("AsOfTxNum(3)=(%x,%v,%v), want %x", got, ok, err, valShort[:])
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("2-tx unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
			}
		})
	}
}

// Round-5 R4-P1-03: Layout transition inside a history-enabled transaction
// (meta=A, legacy(A,K)=L, opt(A,K)=X; tx: SetContract(B)->SetState(K,Y)->SetContract(A))
// must record Prev=L for legacy(A,K) and unwind cleanly to original MuHash.
func TestLayoutTransitionInHistoryEnabledTxRawBeforeImageAndUnwind(t *testing.T) {
	addr := testAddr(0xe2)
	slot := tcommon.Hash{31: 0x05}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}
	vL := tcommon.Hash{31: 0x1a}
	vX := tcommon.Hash{31: 0x2b}
	vY := tcommon.Hash{31: 0x3c}
	vM := tcommon.Hash{31: 0x4d}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, overlayClearAtEnd := range []bool{false, true} {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		addrHashA, _, _ := s1.resolveStorageLayout(addr)
		legKeyA := s1.LegacyTVMStorageRowKey(addr, slot)
		optKeyA := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slot)
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKeyA[:], vL[:]); err != nil {
			t.Fatal(err)
		}
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optKeyA, vX[:]); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		// Explicitly verify both durable legacy(A,K)=L and opt(A,K)=X exist on disk before tx2!
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legKeyA[:]); err != nil || !ok || !bytes.Equal(got, vL[:]) {
			t.Fatalf("seed legacy(A,K)=(%x,%v,%v), want %x", got, ok, err, vL[:])
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKeyA); err != nil || !ok || !bytes.Equal(got, vX[:]) {
			t.Fatalf("seed opt(A,K)=(%x,%v,%v), want %x", got, ok, err, vX[:])
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot, vY)
		s2.SetContract(addr, metaA)
		if overlayClearAtEnd {
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legKeyA[:], vM[:]); err != nil {
				t.Fatal(err)
			}
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("overlayClear=%v MuHash rebuild=%s err=%v, want %s", overlayClearAtEnd, rebuilt.Hex(), err, r2.Hex())
		}

		// Historical query at Tx1 must observe legacy(A,K)=L (NOT absent!) and opt(A,K)=X!
		reader := NewPersistentHistoryReader(disk, nil, 2)
		gotL, okL, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legKeyA[:], 1, 2)
		if err != nil || !okL || !bytes.Equal(gotL, vL[:]) {
			t.Fatalf("overlayClear=%v history legacy(A,K) at tx1=(%x,%v,%v), want (%x,true,nil)", overlayClearAtEnd, gotL, okL, err, vL[:])
		}
		gotX, okX, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, optKeyA, 1, 2)
		if err != nil || !okX || !bytes.Equal(gotX, vX[:]) {
			t.Fatalf("overlayClear=%v history opt(A,K) at tx1=(%x,%v,%v), want (%x,true,nil)", overlayClearAtEnd, gotX, okX, err, vX[:])
		}

		// Unwind block 2 -> block 1 must restore legacy(A,K)=L, opt(A,K)=X, and exact r1 MuHash!
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("overlayClear=%v unwind=(%s,%v), want %s", overlayClearAtEnd, u1.Hex(), err, r1.Hex())
		}
		restoredL, okRestoredL, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legKeyA[:])
		if err != nil || !okRestoredL || !bytes.Equal(restoredL, vL[:]) {
			t.Fatalf("overlayClear=%v unwound legacy(A,K)=(%x,%v,%v), want %x", overlayClearAtEnd, restoredL, okRestoredL, err, vL[:])
		}
		restoredX, okRestoredX, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKeyA)
		if err != nil || !okRestoredX || !bytes.Equal(restoredX, vX[:]) {
			t.Fatalf("overlayClear=%v unwound opt(A,K)=(%x,%v,%v), want %x", overlayClearAtEnd, restoredX, okRestoredX, err, vX[:])
		}
		_ = db.Close()
	}
}

// Round-5 R4-P2-01: Oversized (>32B) ContractStorage rows in cold disk AND dirty
// kvDirty must record a sticky state error in GetStateWithExist instead of
// silently truncating via BytesToHash, while reverting a dirty 33B write keeps
// StateDB clean.
func TestGetStateWithExistDirtyOversized33ByteRecordsStickyError(t *testing.T) {
	addr := testAddr(0xe3)
	slot := tcommon.Hash{31: 0x07}
	vOrig := tcommon.Hash{31: 0x42}
	bad33 := bytes.Repeat([]byte{0x99}, 33)

	// Case 1: Dirty 33B kvDirty -> GetStateWithExist records sticky error, Commit fails.
	{
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slot, vOrig)
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, s.db)
		row := s2.LegacyTVMStorageRowKey(addr, slot)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, row[:], bad33); err != nil {
			t.Fatal(err)
		}
		if got, ok := s2.GetStateWithExist(addr, slot); ok || got != (tcommon.Hash{}) {
			t.Fatalf("dirty 33B GetStateWithExist=(%x,%v), want (0,false)", got, ok)
		}
		if s2.Error() == nil {
			t.Fatal("dirty 33B GetStateWithExist did not record sticky error")
		}
		if _, err := s2.GetStateStrict(addr, slot); err == nil {
			t.Fatal("dirty 33B GetStateStrict succeeded, want error")
		}
		if _, err := s2.Commit(); err == nil {
			t.Fatal("Commit succeeded after dirty 33B sticky error")
		}
	}

	// Case 2: Cold 33B durable row -> GetStateWithExist records sticky error, GetStateStrict fails.
	{
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		row := s.LegacyTVMStorageRowKey(addr, slot)
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, row[:], bad33); err != nil {
			t.Fatal(err)
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, s.db)
		if got, ok := s2.GetStateWithExist(addr, slot); ok || got != (tcommon.Hash{}) {
			t.Fatalf("cold 33B GetStateWithExist=(%x,%v), want (0,false)", got, ok)
		}
		if s2.Error() == nil {
			t.Fatal("cold 33B GetStateWithExist did not record sticky error")
		}
		if _, err := s2.GetStateStrict(addr, slot); err == nil {
			t.Fatal("cold 33B GetStateStrict succeeded, want error")
		}
	}

	// Case 3: Dirty 33B write reverted before read -> StateDB stays healthy and commits cleanly.
	{
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slot, vOrig)
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, s.db)
		row := s2.LegacyTVMStorageRowKey(addr, slot)
		snap := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, row[:], bad33); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)
		if got, ok := s2.GetStateWithExist(addr, slot); !ok || got != vOrig {
			t.Fatalf("reverted 33B GetStateWithExist=(%x,%v), want (%x,true)", got, ok, vOrig)
		}
		if s2.Error() != nil {
			t.Fatalf("reverted 33B left sticky error: %v", s2.Error())
		}
		if _, err := s2.Commit(); err != nil {
			t.Fatalf("Commit after reverted 33B failed: %v", err)
		}
	}
}

// Round-5 R4-P2-02: TVMStorage.Write must revalidate preserveLegacy when an
// unrelated reverted ResetAccountKV bumps storageOverlayEpoch, preserving a
// legacy row behind an existing optimized row (and still deleting legacy when
// only legacy existed under ProtectLegacyReads).
func TestTVMStorageWritePreservesLegacyAfterUnrelatedRevertedResetAccountKV(t *testing.T) {
	addr := testAddr(0xe4)
	other := testAddr(0xe5)
	slot := tcommon.Hash{31: 0x09}
	vLeg := tcommon.Hash{31: 0x11}
	vOpt := tcommon.Hash{31: 0x22}
	vNew := tcommon.Hash{31: 0x33}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}

	t.Run("preserve_legacy_behind_existing_opt", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.CreateAccount(other, corepb.AccountType_Normal)
		s.SetContract(addr, meta)
		addrHash, _, _ := s.resolveStorageLayout(addr)
		legKey := s.LegacyTVMStorageRowKey(addr, slot)
		optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vLeg[:]); err != nil {
			t.Fatal(err)
		}
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vOpt[:]); err != nil {
			t.Fatal(err)
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		// Explicitly verify both durable legacy and opt rows exist before TVMStorage.Read/Write!
		sCheckSeed, _ := New(r1, s.db)
		if got, ok, err := sCheckSeed.GetAccountKV(addr, kvdomains.ContractStorage, legKey[:]); err != nil || !ok || !bytes.Equal(got, vLeg[:]) {
			t.Fatalf("seed legacy row=(%x,%v,%v), want %x", got, ok, err, vLeg[:])
		}
		if got, ok, err := sCheckSeed.GetAccountKV(addr, kvdomains.ContractStorage, optKey); err != nil || !ok || !bytes.Equal(got, vOpt[:]) {
			t.Fatalf("seed opt row=(%x,%v,%v), want %x", got, ok, err, vOpt[:])
		}

		s2, _ := New(r1, s.db)
		tvm := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		got, exists, oot, err := tvm.Read(s2, addr, slot)
		if err != nil || oot || !exists || got != vOpt {
			t.Fatalf("Read=(%x,%v,%v,%v), want (%x,true,false,nil)", got, exists, oot, err, vOpt)
		}
		// Unrelated reverted ResetAccountKV bumps storageOverlayEpoch.
		snap := s2.Snapshot()
		if err := s2.ResetAccountKV(other); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)

		if err := tvm.Write(s2, addr, slot, vNew); err != nil {
			t.Fatal(err)
		}
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, _ := New(r2, s.db)
		optVal, optOK, err := s3.GetAccountKV(addr, kvdomains.ContractStorage, optKey)
		if err != nil || !optOK || !bytes.Equal(optVal, vNew[:]) {
			t.Fatalf("opt row=(%x,%v,%v), want %x", optVal, optOK, err, vNew[:])
		}
		legVal, legOK, err := s3.GetAccountKV(addr, kvdomains.ContractStorage, legKey[:])
		if err != nil || !legOK || !bytes.Equal(legVal, vLeg[:]) {
			t.Fatalf("legacy row behind opt=(%x,%v,%v), want preserved %x", legVal, legOK, err, vLeg[:])
		}
	})

	t.Run("delete_legacy_when_only_legacy_existed", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.CreateAccount(other, corepb.AccountType_Normal)
		s.SetContract(addr, meta)
		s.SetState(addr, slot, vLeg)
		addrHash, _, _ := s.resolveStorageLayout(addr)
		legKey := s.LegacyTVMStorageRowKey(addr, slot)
		optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, s.db)
		tvm := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		got, exists, oot, err := tvm.Read(s2, addr, slot)
		if err != nil || oot || !exists || got != vLeg {
			t.Fatalf("Read=(%x,%v,%v,%v), want (%x,true,false,nil)", got, exists, oot, err, vLeg)
		}
		snap := s2.Snapshot()
		if err := s2.ResetAccountKV(other); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)

		if err := tvm.Write(s2, addr, slot, vNew); err != nil {
			t.Fatal(err)
		}
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s3, _ := New(r2, s.db)
		optVal, optOK, err := s3.GetAccountKV(addr, kvdomains.ContractStorage, optKey)
		if err != nil || !optOK || !bytes.Equal(optVal, vNew[:]) {
			t.Fatalf("opt row=(%x,%v,%v), want %x", optVal, optOK, err, vNew[:])
		}
		if _, legOK, err := s3.GetAccountKV(addr, kvdomains.ContractStorage, legKey[:]); err != nil || legOK {
			t.Fatalf("legacy row should have been deleted on migration write: ok=%v err=%v", legOK, err)
		}
	})
}

// Round-5 R4-P2-03: TVMStorage txWritten tracking for optimized-zero slots must
// survive V0 <-> V1 metadata switches with the same salt, revert on snapshot
// rollback, and clear after FinalizeTransaction.
func TestTVMStorageTxWrittenSurvivesV0V1SameSaltSwitch(t *testing.T) {
	addr := testAddr(0xe6)
	slot := tcommon.Hash{31: 0x0a}
	slotRev := tcommon.Hash{31: 0x0b}
	salt := bytes.Repeat([]byte{0x55}, 32)
	metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: salt, Version: 0}
	metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: salt, Version: 1}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, metaV0)
	tvm := &TVMStorage{Optimize: true}
	if err := tvm.Write(s, addr, slot, tcommon.Hash{}); err != nil {
		t.Fatal(err)
	}
	if v, exists, oot, err := tvm.Read(s, addr, slot); err != nil || oot || !exists || v != (tcommon.Hash{}) {
		t.Fatalf("V0 Read=(%x,%v,%v,%v), want (0,true,false,nil)", v, exists, oot, err)
	}

	// Switch V0 -> V1 with same salt (same addrHash, hashSlot flips false->true).
	s.SetContract(addr, metaV1)
	if v, exists, oot, err := tvm.Read(s, addr, slot); err != nil || oot || !exists || v != (tcommon.Hash{}) {
		t.Fatalf("post-V0->V1 Read=(%x,%v,%v,%v), want (0,true,false,nil) (txWritten lost!)", v, exists, oot, err)
	}

	// Snapshot rollback must undo txWritten.
	snap := s.Snapshot()
	if err := tvm.Write(s, addr, slotRev, tcommon.Hash{}); err != nil {
		t.Fatal(err)
	}
	s.RevertToSnapshot(snap)
	if v, exists, oot, err := tvm.Read(s, addr, slotRev); err != nil || oot || exists || v != (tcommon.Hash{}) {
		t.Fatalf("reverted slotRev Read=(%x,%v,%v,%v), want (0,false,false,nil)", v, exists, oot, err)
	}

	// Transaction boundary must clear txWritten semantics for optimized zero.
	s.FinalizeTransaction()
	if v, exists, oot, err := tvm.Read(s, addr, slot); err != nil || oot || exists || v != (tcommon.Hash{}) {
		t.Fatalf("post-FinalizeTransaction Read=(%x,%v,%v,%v), want (0,false,false,nil)", v, exists, oot, err)
	}
}

// Round-5 R4-P2-04: ReplaceContractStorageForOverride(..., true) followed by
// equal, changed, or zero SetState must stay coherent across GetState,
// GetStateStrict, and TVMStorage.Read(Optimize: true).
func TestReplaceContractStorageForOverrideThenSetStateCoherence(t *testing.T) {
	addr := testAddr(0xe7)
	slot := tcommon.Hash{31: 0x0c}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x66}, 32), Version: 1}

	checkAllReaders := func(t *testing.T, s *StateDB, wantVal tcommon.Hash, wantExist bool) {
		t.Helper()
		gVal, gExist := s.GetStateWithExist(addr, slot)
		if gVal != wantVal || gExist != wantExist {
			t.Fatalf("GetStateWithExist=(%x,%v), want (%x,%v)", gVal, gExist, wantVal, wantExist)
		}
		sVal, err := s.GetStateStrict(addr, slot)
		if err != nil || sVal != wantVal {
			t.Fatalf("GetStateStrict=(%x,%v), want (%x,nil)", sVal, err, wantVal)
		}
		tvm := &TVMStorage{Optimize: true}
		tVal, tExist, oot, err := tvm.Read(s, addr, slot)
		if err != nil || oot || tVal != wantVal || tExist != wantExist {
			t.Fatalf("TVMStorage.Read=(%x,%v,%v,%v), want (%x,%v,false,nil)", tVal, tExist, oot, err, wantVal, wantExist)
		}
	}

	// Equal-value SetState(K, vA) after override {K: vA}.
	t.Run("equal_value", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		s.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{slot: vA}, true)
		s.SetState(addr, slot, vA)
		checkAllReaders(t, s, vA, true)
		// Subsequent TVMStorage.Write must update cleanly.
		tvm := &TVMStorage{Optimize: true}
		if err := tvm.Write(s, addr, slot, vC); err != nil {
			t.Fatal(err)
		}
		if v, ex, oot, err := tvm.Read(s, addr, slot); err != nil || oot || !ex || v != vC {
			t.Fatalf("post-Write TVMStorage.Read=(%x,%v,%v,%v), want (%x,true,false,nil)", v, ex, oot, err, vC)
		}
	})

	// Changed-value SetState(K, vB) after override {K: vA}.
	t.Run("changed_value", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		s.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{slot: vA}, true)
		s.SetState(addr, slot, vB)
		checkAllReaders(t, s, vB, true)
	})

	// Zero-value SetState(K, 0) after override {K: vA}.
	t.Run("zero_value", func(t *testing.T) {
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		s.ReplaceContractStorageForOverride(addr, map[tcommon.Hash]tcommon.Hash{slot: vA}, true)
		s.SetState(addr, slot, tcommon.Hash{})
		checkAllReaders(t, s, tcommon.Hash{}, true)
		s.FinalizeTransaction()
		checkAllReaders(t, s, tcommon.Hash{}, false)
	})
}

// Round-5 R4-P2-05: Generic DeleteAccountKV(ContractMetadata, contractMetaKVKey)
// must capture and replay as generic TransactionAccessAccountKV (preserving
// ContractABI), whereas typed SetContract(nil) continues to delete ContractABI.
func TestGenericDeleteAccountKVContractMetadataWriteSetReplayKeepsABI(t *testing.T) {
	addr := testAddr(0xe8)
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "MetaTest"}
	abi := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "foo"}},
	}

	seedContract := func(t *testing.T) (*Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		abiBytes, err := statecodec.Marshal(abi)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiBytes); err != nil {
			t.Fatal(err)
		}
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		return db, root
	}

	t.Run("generic_DeleteAccountKV_keeps_ABI_across_replay", func(t *testing.T) {
		db, root := seedContract(t)
		worker, _ := New(root, db)
		var rec TransactionAccessRecorder
		worker.SetTransactionAccessRecorder(&rec)
		mark := worker.JournalMark()
		if err := worker.DeleteAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
			t.Fatal(err)
		}
		writes, known, err := worker.CaptureTransactionWriteSet(mark, &rec, NewDynamicProperties())
		if err != nil || !known {
			t.Fatalf("CaptureTransactionWriteSet=(known=%v, err=%v), want true/nil", known, err)
		}
		if _, hasTyped := writes[TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: addr}]; hasTyped {
			t.Fatalf("generic DeleteAccountKV was misclassified as TransactionAccessContractMetadata: %+v", writes)
		}
		kvKey := TransactionAccessKey{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}
		if v, ok := writes[kvKey]; !ok || v.Exists {
			t.Fatalf("expected generic KV tombstone in writes, got (%+v, %v)", v, ok)
		}

		// ApplyTransactionWriteSet must conservatively REJECT generic ContractMetadata
		// account-KV writes (forcing safe serial execution instead of silently calling
		// SetContract(nil) and deleting ContractABI), leaving publisher untouched!
		pub, _ := New(root, db)
		if err := pub.ApplyTransactionWriteSet(writes, NewDynamicProperties(), ethrawdb.NewMemoryDatabase()); err == nil {
			t.Fatal("ApplyTransactionWriteSet unexpectedly accepted generic ContractMetadata KV write")
		}
		if got := pub.GetContract(addr); got == nil || got.Name != "MetaTest" {
			t.Fatalf("rejected ApplyTransactionWriteSet mutated publisher ContractMetadata: %+v", got)
		}
		if gotABI, okABI, err := pub.ReadContractABIStrict(addr); err != nil || !okABI || gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "foo" {
			t.Fatalf("rejected ApplyTransactionWriteSet mutated publisher ContractABI: (%+v,%v,%v)", gotABI, okABI, err)
		}

		// Serial worker commit deletes ContractMetadata while preserving ContractABI!
		root2, err := worker.Commit()
		if err != nil {
			t.Fatal(err)
		}
		check, _ := New(root2, db)
		if got := check.GetContract(addr); got != nil {
			t.Fatalf("serial generic delete left ContractMetadata=%+v", got)
		}
		if gotABI, okABI, err := check.ReadContractABIStrict(addr); err != nil || !okABI || gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "foo" {
			t.Fatalf("serial generic delete clobbered ContractABI: got (%+v, %v, %v)", gotABI, okABI, err)
		}
	})

	t.Run("typed_SetContract_nil_still_deletes_ABI_across_replay", func(t *testing.T) {
		db, root := seedContract(t)
		worker, _ := New(root, db)
		var rec TransactionAccessRecorder
		worker.SetTransactionAccessRecorder(&rec)
		mark := worker.JournalMark()
		worker.SetContract(addr, nil)
		writes, known, err := worker.CaptureTransactionWriteSet(mark, &rec, NewDynamicProperties())
		if err != nil || !known {
			t.Fatalf("CaptureTransactionWriteSet=(known=%v, err=%v), want true/nil", known, err)
		}
		if v, ok := writes[TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: addr}]; !ok || v.Exists {
			t.Fatalf("expected typed ContractMetadata tombstone in writes, got (%+v, %v)", v, ok)
		}

		pub, _ := New(root, db)
		if err := pub.ApplyTransactionWriteSet(writes, NewDynamicProperties(), ethrawdb.NewMemoryDatabase()); err != nil {
			t.Fatal(err)
		}
		root2, err := pub.Commit()
		if err != nil {
			t.Fatal(err)
		}
		check, _ := New(root2, db)
		if got := check.GetContract(addr); got != nil {
			t.Fatalf("replayed SetContract(nil) left ContractMetadata=%+v", got)
		}
		if gotABI, okABI, err := check.ReadContractABIStrict(addr); err != nil || okABI || gotABI != nil {
			t.Fatalf("replayed SetContract(nil) left ContractABI=(%+v,%v,%v), want nil/false", gotABI, okABI, err)
		}
	})
}

// Round-5 R4-P2-06: Multi-stage sparse UnfrozenV2 {5, 9, 13} -> del 13 ->
// append 10 -> del 9 must discover seq 10 while tombstoning 9 and 13.
func TestVersionedReaderMultiStageSparseUnfrozenV2(t *testing.T) {
	addr := testAddr(0xe9)
	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	enc5, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_BANDWIDTH, UnfreezeAmount: 500, UnfreezeExpireTime: 1000})
	enc9, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_BANDWIDTH, UnfreezeAmount: 900, UnfreezeExpireTime: 2000})
	enc13, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_ENERGY, UnfreezeAmount: 1300, UnfreezeExpireTime: 3000})
	enc10, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{Type: corepb.ResourceCode_ENERGY, UnfreezeAmount: 1000, UnfreezeExpireTime: 4000})
	for seq, enc := range map[uint64][]byte{5: enc5, 9: enc9, 13: enc13} {
		if err := s.SetAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(seq), enc); err != nil {
			t.Fatal(err)
		}
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	worker, _ := New(root, s.db)
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(13))}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(10))}: {
			{txIndex: 2, value: TransactionWriteValue{Exists: true, Value: enc10}},
		},
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountUnfrozenV2Aux, LogicalKey: string(accountUnfrozenV2Key(9))}: {
			{txIndex: 3, value: TransactionWriteValue{Exists: false}},
		},
	}
	worker.SetTransactionVersionedValueReader(reader, 4)
	got := worker.GetUnfrozenV2(addr)
	if len(got) != 2 || got[0].UnfreezeAmount != 500 || got[1].UnfreezeAmount != 1000 {
		t.Fatalf("multi-stage sparse UnfrozenV2 = %+v, want amounts [500, 1000]", got)
	}
}

// Round-5 R4-P2-07, R4-P2-08, R4-P2-09, R4-P2-10:
//   - R4-P2-07: Surviving local scalar write (SetAllowance) reloads unrelated
//     durable/replacement fields on unbind/rebind while preserving local scalar.
//   - R4-P2-08: Replacing codeHash on unbind/rebind clears clean obj.code &
//     codeReadOnly* so stale bytecode never attaches to the new hash.
//   - R4-P2-09: Surviving dirtyStorage/kvDirty writes staged while bound reset
//     speculative pre-images on unbind so direct Commit matches MuHash rebuild.
//   - R4-P2-10: Absent durable account hydrated + SetAccountKV + Revert + Unbind
//     is evicted cleanly (AccountExists == false, no fabricated empty Account).
func TestVersionedReaderUnbindRebindRetainedLocalScalarCodeStorageAndRevertedKV(t *testing.T) {
	t.Run("R4-P2-07_local_scalar_unbind_and_rebind", func(t *testing.T) {
		addr := testAddr(0xea)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, _ := New(tcommon.Hash{}, db)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		s.SetAllowance(addr, 10)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		var bal999, allow20, bal555, allow888 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		binary.BigEndian.PutUint64(allow20[:], 20)
		binary.BigEndian.PutUint64(bal555[:], 555)
		binary.BigEndian.PutUint64(allow888[:], 888)
		reader1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldAllowance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: allow20[:]}},
			},
		}
		reader2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal555[:]}},
			},
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldAllowance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: allow888[:]}},
			},
		}

		w, _ := New(root, db)
		w.SetTransactionVersionedValueReader(reader1, 2)
		if got := w.GetBalance(addr); got != 999 {
			t.Fatalf("bound reader1 GetBalance=%d, want 999", got)
		}
		w.SetAllowance(addr, 7)
		// Nested AddBalance+Revert must NOT leave Balance bit set!
		snap := w.Snapshot()
		w.AddBalance(addr, 5)
		w.RevertToSnapshot(snap)

		// Unbind -> Balance reloads durable 100, local Allowance=7 preserved!
		w.SetTransactionVersionedValueReader(nil, 0)
		if got := w.GetBalance(addr); got != 100 {
			t.Fatalf("post-unbind GetBalance=%d, want durable 100 (speculative 999 leaked!)", got)
		}
		if got := w.GetAllowance(addr); got != 7 {
			t.Fatalf("post-unbind GetAllowance=%d, want local 7", got)
		}

		// Rebind reader2 -> Balance overlays 555, local Allowance=7 STILL preserved!
		w.SetTransactionVersionedValueReader(reader2, 3)
		if got := w.GetBalance(addr); got != 555 {
			t.Fatalf("post-rebind reader2 GetBalance=%d, want 555", got)
		}
		if got := w.GetAllowance(addr); got != 7 {
			t.Fatalf("post-rebind reader2 GetAllowance=%d, want local 7", got)
		}

		// Unbind again and commit directly -> MuHash rebuild matches!
		w.SetTransactionVersionedValueReader(nil, 0)
		if got := w.GetBalance(addr); got != 100 {
			t.Fatalf("second unbind GetBalance=%d, want durable 100", got)
		}
		r2, err := w.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("post-unbind scalar Commit MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("R4-P2-08_code_cache_cleared_on_codehash_change", func(t *testing.T) {
		addr := testAddr(0xeb)
		otherCodeHolder := testAddr(0xfb)
		code1 := []byte{0x60, 0x01, 0x60, 0x00, 0x55}
		code2 := []byte{0x60, 0x02, 0x60, 0x00, 0xf3}
		hash1 := tcommon.Keccak256(code1)
		hash2 := tcommon.Keccak256(code2)

		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetCode(addr, code1)
		// Persist code2 in content-addressed code store so hash2 resolves cleanly.
		s.CreateAccount(otherCodeHolder, corepb.AccountType_Contract)
		s.SetCode(otherCodeHolder, code2)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// Build full account envelope carrying hash2 and code2 in reader1.
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, err := acc.MarshalStorageCoreV4(addr)
		if err != nil {
			t.Fatal(err)
		}
		env2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, hash2)
		reader1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env2}},
			},
			{Kind: TransactionAccessCode, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: code2}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader1, 2)
		if got := w.GetCode(addr); !bytes.Equal(got, code2) {
			t.Fatalf("bound GetCode=%x, want %x", got, code2)
		}
		if got, gotH, err := w.GetCodeReadOnlyStrict(addr); err != nil || gotH != hash2 || !bytes.Equal(got, code2) {
			t.Fatalf("bound GetCodeReadOnlyStrict=(%x,%x,%v), want (%x,%x,nil)", got, gotH, err, code2, hash2)
		}
		// Keep object alive across unbind with a surviving local KV write.
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("keep"), []byte{1}); err != nil {
			t.Fatal(err)
		}

		// Unbind -> durable hash1 & code1 must replace speculative hash2 & code2!
		w.SetTransactionVersionedValueReader(nil, 0)
		if gotHash := w.GetCodeHash(addr); gotHash != hash1 {
			t.Fatalf("post-unbind GetCodeHash=%x, want %x", gotHash, hash1)
		}
		if got := w.GetCode(addr); !bytes.Equal(got, code1) {
			t.Fatalf("post-unbind GetCode=%x, want durable %x (stale speculative bytecode!)", got, code1)
		}
		if got, gotH, err := w.GetCodeReadOnlyStrict(addr); err != nil || gotH != hash1 || !bytes.Equal(got, code1) {
			t.Fatalf("post-unbind GetCodeReadOnlyStrict=(%x,%x,%v), want (%x,%x,nil)", got, gotH, err, code1, hash1)
		}

		// Rebind reader1 -> speculative hash2 & code2 must replace clean durable code1!
		w.SetTransactionVersionedValueReader(reader1, 3)
		if gotHash := w.GetCodeHash(addr); gotHash != hash2 {
			t.Fatalf("post-rebind GetCodeHash=%x, want %x", gotHash, hash2)
		}
		if got := w.GetCode(addr); !bytes.Equal(got, code2) {
			t.Fatalf("post-rebind GetCode=%x, want speculative %x (stale durable bytecode!)", got, code2)
		}
	})

	t.Run("R4-P2-09_surviving_dirty_storage_and_kv_unbind_commit_muhash", func(t *testing.T) {
		addr := testAddr(0xec)
		slotChange := tcommon.Hash{31: 0x01}
		slotNoop := tcommon.Hash{31: 0x02}
		vDur := tcommon.Hash{31: 0x11}
		vSpec := tcommon.Hash{31: 0x22}
		vFinal := tcommon.Hash{31: 0x33}
		kvKey := []byte("k1")

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, _ := New(tcommon.Hash{}, db)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slotChange, vDur)
		s.SetState(addr, slotNoop, vDur)
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("dur")); err != nil {
			t.Fatal(err)
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessStorage, Address: addr, StorageKey: slotChange}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
			},
			{Kind: TransactionAccessStorage, Address: addr, StorageKey: slotNoop}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: string(kvKey)}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("spec")}},
			},
		}

		w, _ := New(r1, db)
		w.SetTransactionVersionedValueReader(reader, 2)
		w.SetState(addr, slotChange, vFinal)
		w.SetState(addr, slotNoop, vDur) // differs from vSpec, but equals durable vDur!
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("final")); err != nil {
			t.Fatal(err)
		}

		// Unbind and directly Commit -> must reload exact durable pre-images for MuHash!
		w.SetTransactionVersionedValueReader(nil, 0)
		r2, err := w.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("post-unbind dirty storage/KV Commit MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("R4-P2-10_absent_durable_hydrated_reverted_kv_unbind", func(t *testing.T) {
		addr := testAddr(0xed)
		s := newTestStateDB(t)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		acc.SetBalance(42)
		coreBytes, err := acc.MarshalStorageCoreV4(addr)
		if err != nil {
			t.Fatal(err)
		}
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		if got := w.GetBalance(addr); got != 42 {
			t.Fatalf("bound GetBalance=%d, want 42", got)
		}
		snap := w.Snapshot()
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("tmp"), []byte{1}); err != nil {
			t.Fatal(err)
		}
		w.RevertToSnapshot(snap)
		w.SetTransactionVersionedValueReader(nil, 0)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists(addr)==true after reverting KV and unbinding absent durable account (fabricated empty Account!)")
		}
	})
}

// Round-5 R4-P2-11: Under V0 storage (K1 < K2 < K3 aliasing physical row P),
// Tx1: SetState(K1,A); SetState(K2,B) -> emits ONE change durable->B;
// Tx2: SetState(K1,C) -> emits NOTHING (untouched higher K2=B wins both entry & exit);
// Tx3: SetState(K3,D) -> emits ONE change B->D; Commit & unwind match MuHash!
func TestV0CollidingLowerAliasTx2HistoryConsolidation(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	addr := testAddr(0xee)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x77}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x77}
	slot3 := tcommon.Hash{0: 0x03, 31: 0x77}
	vDur := tcommon.Hash{31: 0x10}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	vD := tcommon.Hash{31: 0xdd}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slot1, vDur)
	rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
	if rowP != s1.LegacyTVMStorageRowKey(addr, slot2) || rowP != s1.LegacyTVMStorageRowKey(addr, slot3) {
		t.Fatal("expected V0 physical collision across slot1/slot2/slot3")
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)

	countStorageChangesForRow := func(changes []*rawdb.StateDomainChange) []*rawdb.StateDomainChange {
		var out []*rawdb.StateDomainChange
		for _, ch := range changes {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
				out = append(out, ch)
			}
		}
		return out
	}

	// Tx 2: SetState(K1, A); SetState(K2, B) -> MUST emit ONE change: vDur -> vB!
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot1, vA)
	s2.SetState(addr, slot2, vB)
	s2.FinalizeTransaction()
	ch2, err := s2.collectDomainChangesSince(mTx2, 2)
	if err != nil {
		t.Fatal(err)
	}
	pCh2 := countStorageChangesForRow(ch2)
	if len(pCh2) != 1 || !pCh2[0].PrevExists || !bytes.Equal(pCh2[0].Prev, vDur[:]) || !pCh2[0].NextExists || !bytes.Equal(pCh2[0].Next, vB[:]) {
		t.Fatalf("Tx2 changes for P = %+v, want single change vDur->vB", pCh2)
	}
	if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
		t.Fatal(err)
	}

	// Tx 3: SetState(K1, C) -> untouched higher K2=B wins both entry & exit -> MUST emit ZERO changes for P!
	mTx3 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot1, vC)
	s2.FinalizeTransaction()
	ch3, err := s2.collectDomainChangesSince(mTx3, 3)
	if err != nil {
		t.Fatal(err)
	}
	if pCh3 := countStorageChangesForRow(ch3); len(pCh3) != 0 {
		t.Fatalf("Tx3 lower-alias rewrite emitted spurious changes for P: %+v", pCh3)
	}
	if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
		t.Fatal(err)
	}

	// Tx 4: SetState(K3, D) -> K3 > K2 -> MUST emit ONE change: vB -> vD!
	mTx4 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slot3, vD)
	s2.FinalizeTransaction()
	ch4, err := s2.collectDomainChangesSince(mTx4, 4)
	if err != nil {
		t.Fatal(err)
	}
	pCh4 := countStorageChangesForRow(ch4)
	if len(pCh4) != 1 || !pCh4[0].PrevExists || !bytes.Equal(pCh4[0].Prev, vB[:]) || !pCh4[0].NextExists || !bytes.Equal(pCh4[0].Next, vD[:]) {
		t.Fatalf("Tx4 changes for P = %+v, want single change vB->vD", pCh4)
	}
	if err := s2.FlushDomainChangesSince(mTx4, 4); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("V0 multi-alias MuHash rebuild=%s err=%v, want %s", rebuilt.Hex(), err, r2.Hex())
	}

	reader := NewPersistentHistoryReader(disk, nil, 2)
	for txNum, want := range map[uint64]tcommon.Hash{1: vDur, 2: vB, 3: vB, 4: vD} {
		got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], txNum, 4)
		if err != nil || !ok || !bytes.Equal(got, want[:]) {
			t.Fatalf("AsOfTxNum(%d)=(%x,%v,%v), want %x", txNum, got, ok, err, want[:])
		}
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("V0 multi-alias unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-5 R4-P2-12 & R4-P2-13: Storage preimage disk coordinator must handle:
//   - late-created wrapper after a closed wrapper wrote to a delayed buffer,
//   - pending close before recordFlushed still evicting remaining sibling,
//   - concurrent direct publication vs admission reordering barrier,
//   - and active dedup cache hits on fresh single-writer commits.
func TestStoragePreimageCoordinatorLateRegCloseAndConcurrentReordering(t *testing.T) {
	addr := testAddr(0xef)
	slotA := tcommon.Hash{0: 0x01, 31: 0xab}
	slotB := tcommon.Hash{0: 0x02, 31: 0xab}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}
	v3 := tcommon.Hash{31: 0x33}

	t.Run("late_registration_after_close_preserves_bypass", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		s0, _ := New(tcommon.Hash{}, db2)
		s0.CreateAccount(addr, corepb.AccountType_Contract)
		physKey := s0.LegacyTVMStorageRowKey(addr, slotA)
		if physKey != s0.LegacyTVMStorageRowKey(addr, slotB) {
			t.Fatal("expected V0 collision")
		}
		r0, err := s0.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// db2 writes colliding slotB to delayed buffer, then CLOSES before db1 is even created!
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		buf := blockbuffer.New(disk)
		sBuf, _ := New(r0, db2)
		sBuf.SetAccountKVIndexStore(buf)
		buf.BeginBlock(b1Hash, 1)
		sBuf.SetState(addr, slotB, v1)
		rBuf, _, err := sBuf.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		buf.CommitBlock()
		_ = db2.Close()

		// Late-created db1 opens AFTER db2 closed!
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db1.Close() })
		sMid, _ := New(r0, db1)
		sMid.SetState(addr, slotA, v2)
		if _, _, err := sMid.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
			t.Fatal(err)
		}
		if err := buf.Flush(disk); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
			t.Fatalf("after buf.Flush preimage=(%x,%v,%v), want slotB", got, ok, err)
		}

		// db1 must NOT deduplicate slotA because coordinator preserved db2's bypass!
		sFinal, _ := New(rBuf, db1)
		sFinal.SetState(addr, slotA, v3)
		if _, _, err := sFinal.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
			t.Fatalf("late-registered db1 final preimage=(%x,%v,%v), want slotA", got, ok, err)
		}
	})

	t.Run("pending_close_still_notifies_remaining_sibling", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() {
			_ = db1.Close()
			_ = db2.Close()
		})
		sTmp, _ := New(tcommon.Hash{}, db1)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)

		// db1 flushes slotA and admits it into db1's cache.
		if err := db1.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		// Verify db1 cached slotA (dedup hit!).
		if toW, hits := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit before db2 write, got toW=%d hits=%d", len(toW), hits)
		}

		// db2 prepares & writes slotB, CLOSES before recordFlushed, then completes recordFlushed!
		toW2, hits2 := db2.storagePreimages.prepareFlush([]StoragePreimageRecord{recB}, true)
		coord2, seq2 := db2.storagePreimages.beginWrite()
		if err := writeStoragePreimageRecords(disk, []StoragePreimageRecord{recB}, toW2); err != nil {
			db2.storagePreimages.abortWrite(coord2, toW2)
			t.Fatal(err)
		}
		_ = db2.Close() // unregisters db2 so len(coord.peers)==1 (only db1 left!)
		db2.storagePreimages.recordFlushed(toW2, hits2, true, coord2, seq2)

		// db1 MUST have been evicted and must write slotA back to disk!
		if err := db1.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
			t.Fatalf("post-pending-close db1 preimage=(%x,%v,%v), want slotA", got, ok, err)
		}
	})

	t.Run("concurrent_direct_write_reordering_barrier", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() {
			storagePreimageAfterWriteHook = nil
			_ = db1.Close()
			_ = db2.Close()
		})
		sTmp, _ := New(tcommon.Hash{}, db1)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)

		d1Written := make(chan struct{})
		releaseD1 := make(chan struct{})
		var hooked atomic.Bool
		storagePreimageAfterWriteHook = func() {
			if hooked.CompareAndSwap(false, true) {
				close(d1Written)
				<-releaseD1
			}
		}

		errCh := make(chan error, 1)
		go func() {
			errCh <- db1.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true)
		}()

		<-d1Written
		// While db1 is paused after writing slotA, db2 writes slotB and finishes recordFlushed!
		if err := db2.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recB}, true); err != nil {
			close(releaseD1)
			t.Fatal(err)
		}
		close(releaseD1)
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
		storagePreimageAfterWriteHook = nil

		// Disk currently holds slotB (db2 wrote second).
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
			t.Fatalf("after concurrent race disk preimage=(%x,%v,%v), want slotB", got, ok, err)
		}
		// db1 MUST NOT have admitted stale slotA during the race: flushing slotA now must ACTUALLY write slotA!
		if toW, _ := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
			t.Fatalf("db1 poisoned its cache with stale slotA during concurrent race (toWrite=%d, want 1)", len(toW))
		}
		if err := db1.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
			t.Fatalf("after recovery flush preimage=(%x,%v,%v), want slotA", got, ok, err)
		}
	})

	t.Run("active_dedup_hit_still_works", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })
		sTmp, _ := New(tcommon.Hash{}, db)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)

		if err := db.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		toW, hits := db.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true)
		if len(toW) != 0 || hits != 1 {
			t.Fatalf("expected active dedup hit on second flush, got toWrite=%d hits=%d", len(toW), hits)
		}
	})
}

type countingTransactionVersionedReader struct {
	inner testTransactionVersionedReader
	mu    sync.Mutex
	reads map[TransactionAccessKey]int
}

func (r *countingTransactionVersionedReader) ReadTransactionVersionedValue(key TransactionAccessKey, txIndex int) (TransactionWriteValue, int, bool) {
	r.mu.Lock()
	if r.reads == nil {
		r.reads = make(map[TransactionAccessKey]int)
	}
	r.reads[key]++
	r.mu.Unlock()
	return r.inner.ReadTransactionVersionedValue(key, txIndex)
}

// Round-5 R4-P3-01: reconcileOptimizedStorageSlotForSetState ->
// deleteAccountKVForObjectWithPrevOpts must read the 48-byte optimized row from
// an active TransactionVersionedValueReader AT MOST ONCE (no duplicate lookup).
func TestReconcileOptimizedStorageSingleReadUnderVersionedReader(t *testing.T) {
	addr := testAddr(0xf0)
	slot := tcommon.Hash{31: 0x0f}
	vOpt := tcommon.Hash{31: 0xaa}
	vNew := tcommon.Hash{31: 0xbb}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x77}, 32), Version: 1}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, meta)
	addrHash, _, _ := s.resolveStorageLayout(addr)
	optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	optAccessKey := TransactionAccessKey{
		Kind:       TransactionAccessAccountKV,
		Address:    addr,
		KVDomain:   kvdomains.ContractStorage,
		LogicalKey: string(optKey),
	}
	counter := &countingTransactionVersionedReader{
		inner: testTransactionVersionedReader{
			optAccessKey: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vOpt[:]}},
			},
		},
	}

	w, _ := New(root, s.db)
	w.SetTransactionVersionedValueReader(counter, 2)
	w.SetState(addr, slot, vNew)

	if count := counter.reads[optAccessKey]; count != 1 {
		t.Fatalf("versioned reader optKey reads = %d, want exactly 1 (redundant second read!)", count)
	}
	obj := w.getStateObject(addr)
	if entry, ok := lookupKVEntry(obj.kvDirty, kvdomains.ContractStorage, optKey); !ok || !entry.deleted {
		t.Fatalf("expected optKey tombstoned in kvDirty, got (%+v, %v)", entry, ok)
	}
}

// Round-6 R5-P1-01: ResetAccountKV must keep storage and KV touches strictly
// generation-scoped:
//   - Same-tx pre-reset touches are discarded so gen 1 writes emit absent->val
//     even when val equals gen 0's durable value.
//   - Cross-tx pre-reset uncommitted writes already flushed in gen 0 emit
//     inverse gen 0 restorations back to pre-block durable values so Commit
//     and UnwindMuHashCommitment stay 100% consistent.
func TestResetAccountKVTemporalHistorySameTxAndCrossTxUnwind(t *testing.T) {
	addr := testAddr(0xf1)
	slot := tcommon.Hash{31: 0x01}
	kvKey := []byte("q")
	vL := tcommon.Hash{31: 0x11}
	vY := tcommon.Hash{31: 0x22}
	vY2 := tcommon.Hash{31: 0x23}
	vZ := tcommon.Hash{31: 0x33}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("same_tx_SetState_and_KV_across_ResetAccountKV", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slot, vL)
		rowP := s1.LegacyTVMStorageRowKey(addr, slot)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Same tx: modify gen 0 -> ResetAccountKV (gen 0 -> 1) -> write SAME values (vL and "X") in gen 1!
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vY)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X2")); err != nil {
			t.Fatal(err)
		}
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s2.SetState(addr, slot, vL)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		changes, err := s2.collectDomainChangesSince(m2, 2)
		if err != nil {
			t.Fatal(err)
		}
		var sawGen1P, sawGen1Q bool
		for _, ch := range changes {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr {
				continue
			}
			if ch.Generation == 1 && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vL[:]) {
					t.Fatalf("gen1 P change = %+v, want absent->vL", ch)
				}
				sawGen1P = true
			}
			if ch.Generation == 1 && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, kvKey) {
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, []byte("X")) {
					t.Fatalf("gen1 Q change = %+v, want absent->X", ch)
				}
				sawGen1Q = true
			}
		}
		if !sawGen1P || !sawGen1Q {
			t.Fatalf("missing gen1 insertions: sawGen1P=%v sawGen1Q=%v changes=%+v", sawGen1P, sawGen1Q, changes)
		}
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("same-tx reset MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("same-tx reset unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("cross_tx_flushed_gen0_then_ResetAccountKV_emits_inverse_and_unwinds", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slot, vL)
		rowP := s1.LegacyTVMStorageRowKey(addr, slot)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx 2 modifies gen 0 and flushes to history.
		mTx2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vY)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X2")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		// Tx 3 modifies gen 0 again, resets to gen 1, and writes gen 1 rows.
		mTx3 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vY2)
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s2.SetState(addr, slot, vZ)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, kvKey, []byte("X3")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}

		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("cross-tx reset MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}

		// Historical reads at tx2 see gen0=(vY,"X2"), at tx3 see gen0=(vL,"X") and gen1=(vZ,"X3")!
		reader := NewPersistentHistoryReader(disk, nil, 2)
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
			t.Fatalf("AsOf(tx2) gen0 P=(%x,%v,%v), want %x", got, ok, err, vY[:])
		}
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
			t.Fatalf("AsOf(tx3) gen0 P=(%x,%v,%v), want restored durable %x", got, ok, err, vL[:])
		}
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 1, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vZ[:]) {
			t.Fatalf("AsOf(tx3) gen1 P=(%x,%v,%v), want %x", got, ok, err, vZ[:])
		}
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.AccountResourceAux, kvKey, 2, 3); err != nil || !ok || !bytes.Equal(got, []byte("X2")) {
			t.Fatalf("AsOf(tx2) gen0 Q=(%q,%v,%v), want X2", got, ok, err)
		}
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.AccountResourceAux, kvKey, 3, 3); err != nil || !ok || !bytes.Equal(got, []byte("X")) {
			t.Fatalf("AsOf(tx3) gen0 Q=(%q,%v,%v), want restored durable X", got, ok, err)
		}

		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("cross-tx reset unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); err != nil || !ok || !bytes.Equal(got, vL[:]) {
			t.Fatalf("unwound gen0 P=(%x,%v,%v), want %x", got, ok, err, vL[:])
		}
		if _, ok, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.ContractStorage, rowP[:]); err != nil || ok {
			t.Fatalf("unwound gen1 P still exists: ok=%v err=%v", ok, err)
		}
	})
}

// Round-6 R5-P1-02: Cross-tx layout switch with pending dirtyStorage must emit
// old-row reversion + new-row transition (both with and without a Tx2 SetState),
// AND loadUnderlyingKVOrDisk must consult earlier-tx obj.kvDirty before disk.
func TestCrossTxLayoutSwitchAndEarlierTxKVDirtyHistoryUnwind(t *testing.T) {
	addr := testAddr(0xf2)
	slot := tcommon.Hash{31: 0x05}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}
	vL := tcommon.Hash{31: 0x1a}
	vM := tcommon.Hash{31: 0x2b}
	vY := tcommon.Hash{31: 0x3c}
	vZ := tcommon.Hash{31: 0x4d}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, tx3SetStateZ := range []bool{false, true} {
		name := "repro_a_Tx3_SetContractA_only"
		if tx3SetStateZ {
			name = "repro_a_Tx3_SetContractA_and_SetStateZ"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, metaA)
			legA := s1.LegacyTVMStorageRowKey(addr, slot)
			legB := LegacyStorageRowKey(addr, slot, metaB)
			s1.SetState(addr, slot, vL)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

			// Tx 2: SetContract(B); SetState(K, Y) -> emits B.K: absent -> Y.
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetContract(addr, metaB)
			s2.SetState(addr, slot, vY)
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
				t.Fatal(err)
			}

			// Tx 3: SetContract(A) (and optionally SetState(K, Z)) -> must revert B.K (Y->absent) and emit A.K (L->want)!
			mTx3 := s2.DomainChangeJournalMark()
			s2.SetContract(addr, metaA)
			wantA := vY
			if tx3SetStateZ {
				s2.SetState(addr, slot, vZ)
				wantA = vZ
			}
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
				t.Fatal(err)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}

			reader := NewPersistentHistoryReader(disk, nil, 2)
			if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
				t.Fatalf("AsOf(tx2) B.K=(%x,%v,%v), want %x", got, ok, err, vY[:])
			}
			if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 3, 3); err != nil || ok {
				t.Fatalf("AsOf(tx3) B.K=(%x,%v,%v), want absent", got, ok, err)
			}
			if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
				t.Fatalf("AsOf(tx2) A.K=(%x,%v,%v), want %x", got, ok, err, vL[:])
			}
			if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 3, 3); err != nil || !ok || !bytes.Equal(got, wantA[:]) {
				t.Fatalf("AsOf(tx3) A.K=(%x,%v,%v), want %x", got, ok, err, wantA[:])
			}

			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
		})
	}

	t.Run("repro_b_Tx2_SetAccountKV_AK_M_then_Tx3_layout_roundtrip_sees_M", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		legA := s1.LegacyTVMStorageRowKey(addr, slot)
		s1.SetState(addr, slot, vL)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx 2: SetAccountKV(A.K, M) -> flushes L -> M.
		mTx2 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], vM[:]); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		// Tx 3: SetContract(B); SetState(K, Y); SetContract(A) -> MUST emit A.K: M -> Y (NOT L -> Y)!
		mTx3 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot, vY)
		s2.SetContract(addr, metaA)
		s2.FinalizeTransaction()
		ch3, err := s2.collectDomainChangesSince(mTx3, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawMtoY := false
		for _, ch := range ch3 {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, legA[:]) {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vM[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vY[:]) {
					t.Fatalf("Tx3 A.K change = Prev(%x,%v)->Next(%x,%v), want M->Y", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
				sawMtoY = true
			}
		}
		if !sawMtoY {
			t.Fatalf("Tx3 missing A.K M->Y change: %+v", ch3)
		}
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}

		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		reader := NewPersistentHistoryReader(disk, nil, 2)
		if got, ok, err := reader.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vM[:]) {
			t.Fatalf("AsOf(tx2) A.K=(%x,%v,%v), want M", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})
}

// Round-6 R5-P2-01:
//   - Keeping scratch.kvList intact until after storage emission guarantees <8
//     and >=8 KV touches produce identical physical history.
//   - Clearing only K2 via opt(K2) while lower V0 alias K1 remains in
//     dirtyStorage emits P: B -> A (and leaves P unchanged when higher K3 wins).
func TestV0AliasKvListPreservationAndOptKeyClearEmitsAliasSwitch(t *testing.T) {
	addr := testAddr(0xf3)
	slot1 := tcommon.Hash{0: 0x01, 31: 0x66}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x66}
	slot3 := tcommon.Hash{0: 0x03, 31: 0x66}
	vDur := tcommon.Hash{31: 0x10}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	vD := tcommon.Hash{31: 0xdd}
	vM := tcommon.Hash{31: 0xee}
	vX := tcommon.Hash{31: 0xff}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, extraKVs := range []int{0, 10} {
		t.Run("kvList_vs_kvMap_extra_"+string(rune('0'+extraKVs/10))+string(rune('0'+extraKVs%10)), func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slot1, vDur)
			rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

			// Tx 2: K1=A, K2=B -> flushes P: vDur -> vB.
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetState(addr, slot1, vA)
			s2.SetState(addr, slot2, vB)
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
				t.Fatal(err)
			}

			// Tx 3: SetState(K1, C); SetAccountKV(P, M); SetState(K1, D) -> MUST emit P: vB -> vD regardless of extraKVs!
			mTx3 := s2.DomainChangeJournalMark()
			for i := 0; i < extraKVs; i++ {
				if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte{byte('a' + i)}, []byte{byte(i + 1)}); err != nil {
					t.Fatal(err)
				}
			}
			s2.SetState(addr, slot1, vC)
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowP[:], vM[:]); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slot1, vD)
			s2.FinalizeTransaction()
			ch3, err := s2.collectDomainChangesSince(mTx3, 3)
			if err != nil {
				t.Fatal(err)
			}
			sawBtoD := false
			for _, ch := range ch3 {
				if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
					if !ch.PrevExists || !bytes.Equal(ch.Prev, vB[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vD[:]) {
						t.Fatalf("extraKVs=%d Tx3 P change = %x->%x, want B->D", extraKVs, ch.Prev, ch.Next)
					}
					sawBtoD = true
				}
			}
			if !sawBtoD {
				t.Fatalf("extraKVs=%d missing P B->D change", extraKVs)
			}
			if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("extraKVs=%d MuHash=%s err=%v want=%s", extraKVs, rebuilt.Hex(), err, r2.Hex())
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("extraKVs=%d unwind=(%s,%v), want %s", extraKVs, u1.Hex(), err, r1.Hex())
			}
		})
	}

	t.Run("optKey_clear_K2_emits_B_to_A_and_higher_K3_emits_nothing", func(t *testing.T) {
		for _, withHigherK3 := range []bool{false, true} {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slot1, vDur)
			rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot2)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

			// Tx 2: stage V0 aliases.
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetState(addr, slot1, vA)
			s2.SetState(addr, slot2, vB)
			if withHigherK3 {
				s2.SetState(addr, slot3, vC)
			}
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
				t.Fatal(err)
			}

			// Tx 3: write ONLY opt(K2), which clears K2 from dirtyStorage while K1 (and optionally K3) remains!
			mTx3 := s2.DomainChangeJournalMark()
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
				t.Fatal(err)
			}
			s2.FinalizeTransaction()
			ch3, err := s2.collectDomainChangesSince(mTx3, 3)
			if err != nil {
				t.Fatal(err)
			}
			var pChanges []*rawdb.StateDomainChange
			for _, ch := range ch3 {
				if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
					pChanges = append(pChanges, ch)
				}
			}
			if withHigherK3 {
				if len(pChanges) != 0 {
					t.Fatalf("withHigherK3=true emitted spurious P change: %+v", pChanges)
				}
			} else {
				if len(pChanges) != 1 || !pChanges[0].PrevExists || !bytes.Equal(pChanges[0].Prev, vB[:]) || !pChanges[0].NextExists || !bytes.Equal(pChanges[0].Next, vA[:]) {
					t.Fatalf("withHigherK3=false P changes = %+v, want single B->A", pChanges)
				}
			}
			if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("withHigherK3=%v MuHash=%s err=%v want=%s", withHigherK3, rebuilt.Hex(), err, r2.Hex())
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("withHigherK3=%v unwind=(%s,%v), want %s", withHigherK3, u1.Hex(), err, r1.Hex())
			}
			_ = db.Close()
		}
	})
}

// Round-6 R5-P2-02: Eager migration (ProtectLegacyReads==false) of a physically
// present legacy zero row must mark txWritten so a post-epoch-bump Read in the
// same tx still returns exists==true (matching Storage.java:145-161).
func TestTVMStorageEagerMigrateLegacyZeroPreservesExistsAfterEpochBump(t *testing.T) {
	addr := testAddr(0xf4)
	other := testAddr(0xf5)
	slot := tcommon.Hash{31: 0x0d}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x33}, 32), Version: 1}

	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.CreateAccount(other, corepb.AccountType_Contract)
	s.SetContract(addr, meta)
	legKey := s.LegacyTVMStorageRowKey(addr, slot)
	zero32 := make([]byte, 32)
	if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], zero32); err != nil {
		t.Fatal(err)
	}
	r1, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, s.db)
	tvm := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
	val, exists, oot, err := tvm.Read(s2, addr, slot)
	if err != nil || oot || !exists || val != (tcommon.Hash{}) {
		t.Fatalf("eager-migrate Read=(%x,%v,%v,%v), want (0,true,false,nil)", val, exists, oot, err)
	}
	// Bump storageOverlayEpoch via unrelated contract write so v.slots cache invalidates.
	s2.SetState(other, slot, tcommon.Hash{31: 1})

	val, exists, oot, err = tvm.Read(s2, addr, slot)
	if err != nil || oot || !exists || val != (tcommon.Hash{}) {
		t.Fatalf("post-epoch-bump Read=(%x,%v,%v,%v), want (0,true,false,nil)", val, exists, oot, err)
	}

	s2.FinalizeTransaction()
	val, exists, oot, err = tvm.Read(s2, addr, slot)
	if err != nil || oot || exists || val != (tcommon.Hash{}) {
		t.Fatalf("post-FinalizeTransaction Read=(%x,%v,%v,%v), want (0,false,false,nil)", val, exists, oot, err)
	}
}

// Round-6 R5-P2-03: AccountUnfrozenV2Aux versioned probing must not stop at a
// fixed 64-step limit when sequences 0..63 are tombstoned and 64 is live.
func TestVersionedReaderUnfrozenV2LongTombstoneChainPast64(t *testing.T) {
	addr := testAddr(0xf6)
	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	enc64, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{
		Type:               corepb.ResourceCode_ENERGY,
		UnfreezeAmount:     6400,
		UnfreezeExpireTime: 9999,
	})
	reader := testTransactionVersionedReader{}
	for seq := uint64(0); seq < 64; seq++ {
		reader[TransactionAccessKey{
			Kind:       TransactionAccessAccountKV,
			Address:    addr,
			KVDomain:   kvdomains.AccountUnfrozenV2Aux,
			LogicalKey: string(accountUnfrozenV2Key(seq)),
		}] = []testTransactionVersion{{txIndex: 1, value: TransactionWriteValue{Exists: false}}}
	}
	reader[TransactionAccessKey{
		Kind:       TransactionAccessAccountKV,
		Address:    addr,
		KVDomain:   kvdomains.AccountUnfrozenV2Aux,
		LogicalKey: string(accountUnfrozenV2Key(64)),
	}] = []testTransactionVersion{{txIndex: 2, value: TransactionWriteValue{Exists: true, Value: enc64}}}

	w, _ := New(root, s.db)
	w.SetTransactionVersionedValueReader(reader, 3)
	got := w.GetUnfrozenV2(addr)
	if len(got) != 1 || got[0].UnfreezeAmount != 6400 {
		t.Fatalf("long tombstone chain UnfrozenV2 = %+v, want [6400]", got)
	}
}

// Round-6 R5-P2-04, R5-P2-05, R5-P2-06, R5-P2-07:
//   - R5-P2-04: Partial account setters (SetIsWitness, SetOldTronPower,
//     SetAccountName, SetAccountId, SetAssetIssued, AddDelegatedFrozenV2) track
//     exact localAccountFields bits so unbind/rebind reloads unrelated Balance.
//   - R5-P2-05: Reverted SetCode restores prevCodeDirty=false so unbind clears
//     speculative code and reloads durable codeHash/code.
//   - R5-P2-06: Net-zero KV overlay (Set+Delete) on an absent durable hydrated
//     account evicts on unbind (AccountExists == false).
//   - R5-P2-07: Unbinding scrubs journal-owned speculative before-images
//     (storageOverlayClearChange, kvChange, kvResetChange, storageChange).
func TestVersionedReaderPartialSettersRevertedCodeNetZeroKVAndJournalScrub(t *testing.T) {
	t.Run("R5-P2-04_partial_account_setters_reload_unrelated_balance", func(t *testing.T) {
		addr := testAddr(0xf7)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s, _ := New(tcommon.Hash{}, db)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		var bal999, bal555 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		binary.BigEndian.PutUint64(bal555[:], 555)
		reader1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
		}
		reader2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal555[:]}},
			},
		}

		w, _ := New(root, db)
		w.SetTransactionVersionedValueReader(reader1, 2)
		if got := w.GetBalance(addr); got != 999 {
			t.Fatalf("bound GetBalance=%d, want 999", got)
		}
		w.SetIsWitness(addr, true)
		w.SetOldTronPower(addr, 77)
		w.SetAccountName(addr, "alice")
		w.SetAccountId(addr, "id-1")
		w.AddDelegatedFrozenV2(addr, corepb.ResourceCode_BANDWIDTH, 50)

		// Unbind -> durable Balance=100 reloaded while all local partial fields survive!
		w.SetTransactionVersionedValueReader(nil, 0)
		if got := w.GetBalance(addr); got != 100 {
			t.Fatalf("post-unbind GetBalance=%d, want durable 100", got)
		}
		if !w.IsWitness(addr) || w.GetAccountName(addr) != "alice" || w.GetAccountId(addr) != "id-1" ||
			w.GetDelegatedFrozenV2(addr, corepb.ResourceCode_BANDWIDTH) != 50 ||
			w.getStateObject(addr).account.Proto().GetOldTronPower() != 77 {
			t.Fatal("post-unbind lost local partial account fields")
		}

		// Rebind reader2 -> Balance=555 overlaid while local partial fields survive!
		w.SetTransactionVersionedValueReader(reader2, 3)
		if got := w.GetBalance(addr); got != 555 {
			t.Fatalf("post-rebind GetBalance=%d, want 555", got)
		}
		if !w.IsWitness(addr) || w.GetAccountName(addr) != "alice" || w.GetAccountId(addr) != "id-1" {
			t.Fatal("post-rebind lost local partial account fields")
		}

		// Unbind again and commit -> matches MuHash rebuild!
		w.SetTransactionVersionedValueReader(nil, 0)
		r2, err := w.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("R5-P2-05_reverted_SetCode_clears_codeDirty_and_speculative_code_on_unbind", func(t *testing.T) {
		addr := testAddr(0xf8)
		other := testAddr(0xf9)
		code1 := []byte{0x60, 0x01, 0x00}
		code2 := []byte{0x60, 0x02, 0x00}
		code3 := []byte{0x60, 0x03, 0x00}
		hash1 := tcommon.Keccak256(code1)
		hash2 := tcommon.Keccak256(code2)

		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetCode(addr, code1)
		s.CreateAccount(other, corepb.AccountType_Contract)
		s.SetCode(other, code2)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, hash2)
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env2}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		if got := w.GetCode(addr); !bytes.Equal(got, code2) {
			t.Fatalf("bound GetCode=%x, want %x", got, code2)
		}
		snap := w.Snapshot()
		w.SetCode(addr, code3)
		w.RevertToSnapshot(snap)
		if w.getStateObject(addr).codeDirty {
			t.Fatal("codeChange.revert left codeDirty=true")
		}
		w.SetTransactionVersionedValueReader(nil, 0)
		if gotH := w.GetCodeHash(addr); gotH != hash1 {
			t.Fatalf("post-unbind GetCodeHash=%x, want durable %x", gotH, hash1)
		}
		if got := w.GetCode(addr); !bytes.Equal(got, code1) {
			t.Fatalf("post-unbind GetCode=%x, want durable %x", got, code1)
		}
	})

	t.Run("R5-P2-06_net_zero_KV_overlay_on_absent_durable_account_evicts_on_unbind", func(t *testing.T) {
		addr := testAddr(0xfa)
		s := newTestStateDB(t)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		acc.SetBalance(50)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		if got := w.GetBalance(addr); got != 50 {
			t.Fatalf("bound GetBalance=%d, want 50", got)
		}
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q"), []byte("v")); err != nil {
			t.Fatal(err)
		}
		if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
			t.Fatal(err)
		}
		w.SetTransactionVersionedValueReader(nil, 0)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists==true after net-zero KV Set+Delete and unbind on absent durable account")
		}
	})

	t.Run("R5-P2-07_journal_scrub_on_unbind_revert_commit_and_history", func(t *testing.T) {
		addr := testAddr(0xfc)
		slot := tcommon.Hash{31: 0x0e}
		vDur := tcommon.Hash{31: 0x11}
		vSpec := tcommon.Hash{31: 0x22}
		vMid := tcommon.Hash{31: 0x33}
		vPhys := tcommon.Hash{31: 0x44}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		// Case A: storageOverlayClearChange & kvChange reverted after unbind -> Commit matches MuHash!
		{
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })
			s, _ := New(tcommon.Hash{}, db)
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetState(addr, slot, vDur)
			row := s.LegacyTVMStorageRowKey(addr, slot)
			r1, err := s.Commit()
			if err != nil {
				t.Fatal(err)
			}

			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
				},
			}
			w, _ := New(r1, db)
			w.SetTransactionVersionedValueReader(reader, 2)
			w.SetState(addr, slot, vMid)
			snap := w.Snapshot()
			if err := w.SetAccountKV(addr, kvdomains.ContractStorage, row[:], vPhys[:]); err != nil {
				t.Fatal(err)
			}
			// Unbind scrubs storageOverlayClearChange.prevOrigin & kvChange.prevEntry!
			w.SetTransactionVersionedValueReader(nil, 0)
			w.RevertToSnapshot(snap)
			r2, err := w.Commit()
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("post-unbind revert storageOverlayClearChange MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
		}

		// Case B: storageChange captured while bound -> unbind -> FlushDomainChangesSince emits durable vDur (not vSpec) + unwind matches!
		{
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })
			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slot, vDur)
			row := s1.LegacyTVMStorageRowKey(addr, slot)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
				},
			}
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(reader, 2)
			s2.SetState(addr, slot, vMid)
			s2.SetTransactionVersionedValueReader(nil, 0)
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("post-unbind history Commit MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			hist := NewPersistentHistoryReader(disk, nil, 2)
			if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, row[:], 1, 2); err != nil || !ok || !bytes.Equal(got, vDur[:]) {
				t.Fatalf("post-unbind history AsOf(tx1)=(%x,%v,%v), want durable %x (speculative vSpec leaked!)", got, ok, err, vDur[:])
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("post-unbind history unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
		}

		// Case C: storageChange reverted after unbind evicts speculative clean cache -> reloads durable vDur!
		{
			s := newTestStateDB(t)
			s.CreateAccount(addr, corepb.AccountType_Contract)
			s.SetState(addr, slot, vDur)
			r1, err := s.Commit()
			if err != nil {
				t.Fatal(err)
			}
			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
				},
			}
			w, _ := New(r1, s.db)
			w.SetTransactionVersionedValueReader(reader, 2)
			snap := w.Snapshot()
			w.SetState(addr, slot, vMid)
			w.SetTransactionVersionedValueReader(nil, 0)
			w.RevertToSnapshot(snap)
			if got := w.GetState(addr, slot); got != vDur {
				t.Fatalf("post-unbind RevertToSnapshot GetState=%x, want durable %x", got, vDur)
			}
		}
	})
}

type panicPreimageWriter struct{}

func (panicPreimageWriter) Put([]byte, []byte) error { panic("injected preimage writer panic") }
func (panicPreimageWriter) Delete([]byte) error      { return nil }

// Round-6 R5-P2-08, R5-P2-09, R5-P3-01:
//   - R5-P2-08: Reverse-order overlapping writes (D1 begin -> D2 begin ->
//     D2 writes B -> D1 writes A -> D1 recordFlushed -> D2 recordFlushed) must
//     never admit stale B in D2.
//   - R5-P2-09a: >256 retired bypassed DBs latches storagePreimageRetiredOverflowed
//     so late-created wrappers default to bypassAll=true safely.
//   - R5-P2-09b: Post-close CapturedCommit flush resolves the live reopened
//     coordinator for diskdb and evicts D1's cache.
//   - R5-P3-01: Panic during preimage DB write aborts write via defer without
//     leaking coord.inFlightWrites.
func TestStoragePreimageReverseOrderBarrierOverflowLatchPostCloseAndPanicSafety(t *testing.T) {
	addr := testAddr(0xfd)
	slotA := tcommon.Hash{0: 0x01, 31: 0xcd}
	slotB := tcommon.Hash{0: 0x02, 31: 0xcd}

	t.Run("R5-P2-08_reverse_order_overlapping_writes_block_stale_B_admission", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() {
			_ = db1.Close()
			_ = db2.Close()
		})
		sTmp, _ := New(tcommon.Hash{}, db1)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)

		toW1, hits1 := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true)
		toW2, hits2 := db2.storagePreimages.prepareFlush([]StoragePreimageRecord{recB}, true)

		// Exact adversarial interleaving: D1 begin -> D2 begin -> D2 writes B ->
		// D1 writes A (disk now holds A) -> D1 finishes recordFlushed -> D2 finishes recordFlushed!
		coord1, seq1 := db1.storagePreimages.beginWrite()
		coord2, seq2 := db2.storagePreimages.beginWrite()
		if err := writeStoragePreimageRecords(disk, []StoragePreimageRecord{recB}, toW2); err != nil {
			t.Fatal(err)
		}
		if err := writeStoragePreimageRecords(disk, []StoragePreimageRecord{recA}, toW1); err != nil {
			t.Fatal(err)
		}
		db1.storagePreimages.recordFlushed(toW1, hits1, true, coord1, seq1)
		db2.storagePreimages.recordFlushed(toW2, hits2, true, coord2, seq2)

		// Disk holds slotA; D2 MUST NOT have admitted stale slotB!
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
			t.Fatalf("disk preimage=(%x,%v,%v), want slotA", got, ok, err)
		}
		if toWCheck, _ := db2.storagePreimages.prepareFlush([]StoragePreimageRecord{recB}, true); len(toWCheck) != 1 {
			t.Fatalf("D2 admitted stale slotB during reverse-order overlap (toWrite=%d, want 1)", len(toWCheck))
		}
		if err := db2.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recB}, true); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
			t.Fatalf("recovery flush preimage=(%x,%v,%v), want slotB", got, ok, err)
		}
	})

	t.Run("R5-P2-09a_retired_overflow_latch_preserves_safety_beyond_256_closed_DBs", func(t *testing.T) {
		storagePreimageCoordMu.Lock()
		savedOverflow := storagePreimageRetiredOverflowed
		savedRetired := append([]storagePreimageDiskKey(nil), storagePreimageRetiredBypassed...)
		savedCoords := make(map[storagePreimageDiskKey]*storagePreimageDiskCoordinator, len(storagePreimageCoords))
		for k, v := range storagePreimageCoords {
			savedCoords[k] = v
		}
		storagePreimageRetiredOverflowed = false
		storagePreimageRetiredBypassed = nil
		storagePreimageCoords = make(map[storagePreimageDiskKey]*storagePreimageDiskCoordinator)
		storagePreimageCoordMu.Unlock()
		t.Cleanup(func() {
			storagePreimageCoordMu.Lock()
			storagePreimageRetiredOverflowed = savedOverflow
			storagePreimageRetiredBypassed = savedRetired
			storagePreimageCoords = savedCoords
			storagePreimageCoordMu.Unlock()
		})

		firstDisk := ethrawdb.NewMemoryDatabase()
		// Retain all 257 MemoryDatabases live so GC cannot reuse pointer addresses.
		liveDisks := make([]ethdb.Database, 0, storagePreimageMaxRetiredCoords+1)
		var physKey tcommon.Hash
		for i := 0; i <= storagePreimageMaxRetiredCoords; i++ {
			d := firstDisk
			if i > 0 {
				d = ethrawdb.NewMemoryDatabase()
			}
			liveDisks = append(liveDisks, d)
			db := NewDatabaseWithConfig(d, DatabaseConfig{RecordStoragePreimages: true})
			if i == 0 {
				sTmp, _ := New(tcommon.Hash{}, db)
				physKey = sTmp.LegacyTVMStorageRowKey(addr, slotA)
			}
			recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)
			if err := db.storagePreimages.flushRecords(ethrawdb.NewMemoryDatabase(), []StoragePreimageRecord{recB}, false); err != nil {
				t.Fatal(err)
			}
			_ = db.Close()
		}
		storagePreimageCoordMu.Lock()
		overflowed := storagePreimageRetiredOverflowed
		storagePreimageCoordMu.Unlock()
		if !overflowed {
			t.Fatal("expected storagePreimageRetiredOverflowed=true after >256 retired bypassed DBs")
		}

		// Reopening on firstDisk (evicted from retired list) MUST initialize bypassAll=true!
		lateDB := NewDatabaseWithConfig(firstDisk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = lateDB.Close() })
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		if err := lateDB.storagePreimages.flushRecords(firstDisk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if toW, _ := lateDB.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
			t.Fatalf("lateDB after retired overflow deduplicated instead of bypassing (toWrite=%d, want 1)", len(toW))
		}
	})

	t.Run("R5-P2-09b_post_close_captured_commit_resolves_live_reopened_coordinator", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		sTmp, _ := New(tcommon.Hash{}, db2)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)

		// Capture db2's preimage cache handle (like CapturedCommit), then close db2 while clean!
		detachedCache := db2.storagePreimages
		_ = db2.Close()

		// Open db1 AFTER db2 closed (creates a fresh live coordinator for disk) and cache slotA!
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db1.Close() })
		if err := db1.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if toW, hits := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit before detached flush, got toW=%d hits=%d", len(toW), hits)
		}

		// Detached closed cache flushes colliding slotB -> MUST resolve live coordinator & evict db1!
		if err := detachedCache.flushRecords(disk, []StoragePreimageRecord{recB}, true); err != nil {
			t.Fatal(err)
		}
		if toW, _ := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
			t.Fatalf("post-close detached flush failed to evict reopened db1 cache (toWrite=%d, want 1)", len(toW))
		}
	})

	t.Run("R5-P3-01_panic_in_preimage_writer_releases_inFlightWrites", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })
		sTmp, _ := New(tcommon.Hash{}, db)
		physKey := sTmp.LegacyTVMStorageRowKey(addr, slotA)
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)

		panicked := false
		func() {
			defer func() {
				if r := recover(); r != nil {
					panicked = true
				}
			}()
			_ = db.storagePreimages.flushRecords(panicPreimageWriter{}, []StoragePreimageRecord{recA}, true)
		}()
		if !panicked {
			t.Fatal("expected panic from panicPreimageWriter")
		}
		db.storagePreimages.coord.mu.Lock()
		inFlight := db.storagePreimages.coord.inFlightWrites
		db.storagePreimages.coord.mu.Unlock()
		if inFlight != 0 {
			t.Fatalf("recovered panic leaked inFlightWrites=%d, want 0", inFlight)
		}
		// Subsequent healthy flush must admit and hit dedup cache normally!
		if err := db.storagePreimages.flushRecords(disk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if toW, hits := db.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("post-panic flush failed to cache-dedup: toW=%d hits=%d", len(toW), hits)
		}
	})
}

type failingDomainChangePublisher struct {
	err error
}

func (f failingDomainChangePublisher) PublishStateDomainChanges([]*rawdb.StateDomainChange) error {
	return f.err
}

type panicOnWriteBatch struct {
	ethdb.Batch
	armed   *atomic.Bool
	onPanic func()
}

func (b *panicOnWriteBatch) Write() error {
	if b.armed.Load() {
		if b.onPanic != nil {
			b.onPanic()
		}
		panic("injected FlushLatest batch write panic")
	}
	return b.Batch.Write()
}

type panicOnWriteDB struct {
	ethdb.Database
	armed   *atomic.Bool
	onPanic func()
}

func (d *panicOnWriteDB) NewBatch() ethdb.Batch {
	return &panicOnWriteBatch{Batch: d.Database.NewBatch(), armed: d.armed, onPanic: d.onPanic}
}

func (d *panicOnWriteDB) NewBatchWithSize(size int) ethdb.Batch {
	return &panicOnWriteBatch{Batch: d.Database.NewBatchWithSize(size), armed: d.armed, onPanic: d.onPanic}
}

// Round-7 R6-P1-01: Physical before-image selection across layout switches,
// overlay clears, and net-zero V0 alias winners (Counterexamples A, A2, B, C).
func TestRound7_R6P101_PhysicalBeforeImageOverlayClearLayoutMoveAndNetZeroV0(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("counterexample_A_layout_move_plus_SetAccountKV_AK", func(t *testing.T) {
		addr := testAddr(0xd1)
		slot := tcommon.Hash{31: 0x05}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}
		vL := tcommon.Hash{31: 0x1a}
		vY := tcommon.Hash{31: 0x2b}
		vM := tcommon.Hash{31: 0x3c}

		for _, tc := range []struct {
			name      string
			writeVal  tcommon.Hash
			wantEmitA bool
		}{
			{name: "overwrite_with_Y", writeVal: vY, wantEmitA: true},
			{name: "overwrite_with_M", writeVal: vM, wantEmitA: true},
			{name: "durable_noop_L", writeVal: vL, wantEmitA: false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetContract(addr, metaA)
				legA := s1.LegacyTVMStorageRowKey(addr, slot)
				legB := LegacyStorageRowKey(addr, slot, metaB)
				s1.SetState(addr, slot, vL)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

				// Tx2: SetContract(B); SetState(K, Y); Flush -> B.K: absent -> Y.
				mTx2 := s2.DomainChangeJournalMark()
				s2.SetContract(addr, metaB)
				s2.SetState(addr, slot, vY)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
					t.Fatal(err)
				}

				// Tx3: SetContract(A); SetAccountKV(A.K, writeVal); Flush.
				mTx3 := s2.DomainChangeJournalMark()
				s2.SetContract(addr, metaA)
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], tc.writeVal[:]); err != nil {
					t.Fatal(err)
				}
				s2.FinalizeTransaction()
				ch3, err := s2.collectDomainChangesSince(mTx3, 3)
				if err != nil {
					t.Fatal(err)
				}
				var aChanges, bChanges []*rawdb.StateDomainChange
				for _, ch := range ch3 {
					if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
						continue
					}
					if bytes.Equal(ch.Key, legA[:]) {
						aChanges = append(aChanges, ch)
					} else if bytes.Equal(ch.Key, legB[:]) {
						bChanges = append(bChanges, ch)
					}
				}
				if len(bChanges) != 1 || !bChanges[0].PrevExists || !bytes.Equal(bChanges[0].Prev, vY[:]) || bChanges[0].NextExists {
					t.Fatalf("Tx3 B.K changes = %+v, want single Y->absent", bChanges)
				}
				if tc.wantEmitA {
					if len(aChanges) != 1 || !aChanges[0].PrevExists || !bytes.Equal(aChanges[0].Prev, vL[:]) || !aChanges[0].NextExists || !bytes.Equal(aChanges[0].Next, tc.writeVal[:]) {
						t.Fatalf("Tx3 A.K changes = %+v, want single L->%x", aChanges, tc.writeVal)
					}
				} else if len(aChanges) != 0 {
					t.Fatalf("Tx3 A.K durable no-op emitted unexpected changes: %+v", aChanges)
				}
				if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				hist := NewPersistentHistoryReader(disk, nil, 2)
				if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("AsOf(tx2) A.K=(%x,%v,%v), want L", got, ok, err)
				}
				if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 3, 3); err != nil || !ok || !bytes.Equal(got, tc.writeVal[:]) {
					t.Fatalf("AsOf(tx3) A.K=(%x,%v,%v), want %x", got, ok, err, tc.writeVal)
				}
				if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
					t.Fatalf("AsOf(tx2) B.K=(%x,%v,%v), want Y", got, ok, err)
				}
				if _, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 3, 3); err != nil || ok {
					t.Fatalf("AsOf(tx3) B.K exists=%v err=%v, want absent", ok, err)
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
			})
		}
	})

	t.Run("counterexample_A2_layout_move_then_SetState_then_SetAccountKV", func(t *testing.T) {
		addr := testAddr(0xd2)
		slot := tcommon.Hash{31: 0x06}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 1}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x23}, 32), Version: 1}
		vL := tcommon.Hash{31: 0x1a}
		vY := tcommon.Hash{31: 0x2b}
		vZ := tcommon.Hash{31: 0x3c}
		vM := tcommon.Hash{31: 0x4d}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		legA := s1.LegacyTVMStorageRowKey(addr, slot)
		legB := LegacyStorageRowKey(addr, slot, metaB)
		s1.SetState(addr, slot, vL)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		mTx2 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot, vY)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		mTx3 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaA)
		s2.SetState(addr, slot, vZ)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], vM[:]); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		ch3, err := s2.collectDomainChangesSince(mTx3, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawA, sawB := false, false
		for _, ch := range ch3 {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
				continue
			}
			if bytes.Equal(ch.Key, legA[:]) {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vL[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vM[:]) {
					t.Fatalf("Tx3 A.K change = %x->%x, want L->M", ch.Prev, ch.Next)
				}
				sawA = true
			} else if bytes.Equal(ch.Key, legB[:]) {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || ch.NextExists {
					t.Fatalf("Tx3 B.K change = %+v, want Y->absent", ch)
				}
				sawB = true
			}
		}
		if !sawA || !sawB {
			t.Fatalf("Tx3 missing expected changes: sawA=%v sawB=%v", sawA, sawB)
		}
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("counterexample_B_V0_layout_move_plus_optAK2_clear_K1_survives", func(t *testing.T) {
		addr := testAddr(0xd3)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x77}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x77}
		// Version=0 contracts: K1 and K2 share the last 16 bytes -> alias on A.P and B.P!
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x13}, 32), Version: 0}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x24}, 32), Version: 0}
		vL := tcommon.Hash{31: 0x10}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		vX := tcommon.Hash{31: 0xff}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		legA := s1.LegacyTVMStorageRowKey(addr, slot1)
		if legA != s1.LegacyTVMStorageRowKey(addr, slot2) {
			t.Fatal("test setup error: V0 slot1 and slot2 must alias on A.P")
		}
		legB := LegacyStorageRowKey(addr, slot1, metaB)
		addrHashA, _, _ := s1.resolveStorageLayout(addr)
		optAK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slot2)
		s1.SetState(addr, slot1, vL)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx2: SetContract(B); SetState(K1, a); SetState(K2, b); Flush -> B.P: absent -> b.
		mTx2 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot1, vA)
		s2.SetState(addr, slot2, vB)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		// Tx3: SetContract(A); SetAccountKV(optA(K2), X); Flush -> MUST emit B.P: b->absent, A.P: L->a (NOT b->a!), optA(K2): absent->X.
		mTx3 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaA)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optAK2, vX[:]); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		ch3, err := s2.collectDomainChangesSince(mTx3, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawA, sawB, sawOpt := false, false, false
		for _, ch := range ch3 {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
				continue
			}
			switch {
			case bytes.Equal(ch.Key, legA[:]):
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vL[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vA[:]) {
					t.Fatalf("Tx3 A.P change = %x->%x, want L->a", ch.Prev, ch.Next)
				}
				sawA = true
			case bytes.Equal(ch.Key, legB[:]):
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vB[:]) || ch.NextExists {
					t.Fatalf("Tx3 B.P change = %+v, want b->absent", ch)
				}
				sawB = true
			case bytes.Equal(ch.Key, optAK2):
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vX[:]) {
					t.Fatalf("Tx3 optA(K2) change = %+v, want absent->X", ch)
				}
				sawOpt = true
			}
		}
		if !sawA || !sawB || !sawOpt {
			t.Fatalf("Tx3 missing expected changes: sawA=%v sawB=%v sawOpt=%v", sawA, sawB, sawOpt)
		}
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("counterexample_C_net_zero_V0_alias_then_optK1_clear", func(t *testing.T) {
		addr := testAddr(0xd4)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x88}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x88}
		vL := tcommon.Hash{31: 0x10}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		vX := tcommon.Hash{31: 0xff}

		for _, flushTx1 := range []bool{true, false} {
			name := "flushed_Tx1"
			if !flushTx1 {
				name = "unflushed_Tx1"
			}
			t.Run(name, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetState(addr, slot1, vL)
				rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
				addrHash, _, _ := s1.resolveStorageLayout(addr)
				optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot1)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

				// Tx2: net-zero on P (K1=a, K2=b, K2=L).
				mTx2 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.SetState(addr, slot2, vL)
				s2.FinalizeTransaction()
				if flushTx1 {
					if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
						t.Fatal(err)
					}
				}

				// Tx3: clear losing alias K1 via opt(K1) -> MUST emit ZERO changes for P (NOT a->L!).
				mTx3 := s2.DomainChangeJournalMark()
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vX[:]); err != nil {
					t.Fatal(err)
				}
				s2.FinalizeTransaction()
				ch3, err := s2.collectDomainChangesSince(mTx3, 3)
				if err != nil {
					t.Fatal(err)
				}
				for _, ch := range ch3 {
					if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
						t.Fatalf("spurious P change emitted after clearing losing alias K1: %+v", ch)
					}
				}
				if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
				if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); err != nil || !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("unwound P=(%x,%v,%v), want durable L", got, ok, err)
				}
			})
		}
	})
}

// Round-7 R6-P2-01: SetAccountKVFinal(ContractMetadata, ...) goes through
// appendNoJournalDomainChanges and must still mark layoutChangedAddrs so
// cross-tx storage layout transitions emit both vacated and target physical rows.
func TestRound7_R6P201_SetAccountKVFinalContractMetadataTriggersLayoutHistory(t *testing.T) {
	addr := testAddr(0xd5)
	slot := tcommon.Hash{31: 0x07}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x15}, 32), Version: 1}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x26}, 32), Version: 1}
	encodedMetaA, err := statecodec.Marshal(metaA)
	if err != nil {
		t.Fatal(err)
	}
	vL := tcommon.Hash{31: 0x1a}
	vY := tcommon.Hash{31: 0x2b}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, metaA)
	legA := s1.LegacyTVMStorageRowKey(addr, slot)
	legB := LegacyStorageRowKey(addr, slot, metaB)
	s1.SetState(addr, slot, vL)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	mTx2 := s2.DomainChangeJournalMark()
	s2.SetContract(addr, metaB)
	s2.SetState(addr, slot, vY)
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
		t.Fatal(err)
	}

	// Block-final non-journaled ContractMetadata switch back to metaA!
	mTx3 := s2.DomainChangeJournalMark()
	if err := s2.SetAccountKVFinal(addr, kvdomains.ContractMetadata, contractMetaKVKey, encodedMetaA); err != nil {
		t.Fatal(err)
	}
	if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	hist := NewPersistentHistoryReader(disk, nil, 2)
	if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
		t.Fatalf("AsOf(tx2) B.K=(%x,%v,%v), want Y", got, ok, err)
	}
	if _, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legB[:], 3, 3); err != nil || ok {
		t.Fatalf("AsOf(tx3) B.K exists=%v err=%v, want absent", ok, err)
	}
	if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, legA[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
		t.Fatalf("AsOf(tx3) A.K=(%x,%v,%v), want Y", got, ok, err)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-7 R6-P2-03: Failed domain-change publication must discard pending
// flushed bookkeeping before any subsequent empty flush can apply it.
func TestRound7_R6P203_FailedPublicationDiscardsPendingTrackingBeforeEmptyFlush(t *testing.T) {
	addr := testAddr(0xd6)
	slot := tcommon.Hash{31: 0x08}
	vL := tcommon.Hash{31: 0x1a}
	vY := tcommon.Hash{31: 0x2b}
	vZ := tcommon.Hash{31: 0x3c}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("failed_publish_revert_empty_flush_then_write_emits_L_to_Z", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slot, vL)
		rowP := s1.LegacyTVMStorageRowKey(addr, slot)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		mark := s2.DomainChangeJournalMark()
		snap := s2.Snapshot()
		s2.SetState(addr, slot, vY)

		// Fail publication before writing any row.
		if err := s2.publishDomainChangesSince(failingDomainChangePublisher{err: errors.New("boom")}, mark, 2); err == nil {
			t.Fatal("expected publish error")
		}
		// Revert and execute an empty flush (hits default: branch in appendDomainChangesSince).
		s2.RevertToSnapshot(snap)
		if err := s2.FlushDomainChangesSince(mark, 2); err != nil {
			t.Fatal(err)
		}

		// Now write Z and flush: MUST emit L -> Z (NOT Y -> Z!).
		mark2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vZ)
		s2.FinalizeTransaction()
		ch, err := s2.collectDomainChangesSince(mark2, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawLtoZ := false
		for _, c := range ch {
			if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == addr && c.Domain == kvdomains.ContractStorage && bytes.Equal(c.Key, rowP[:]) {
				if !c.PrevExists || !bytes.Equal(c.Prev, vL[:]) || !c.NextExists || !bytes.Equal(c.Next, vZ[:]) {
					t.Fatalf("post-failed-publish change = %x->%x, want L->Z", c.Prev, c.Next)
				}
				sawLtoZ = true
			}
		}
		if !sawLtoZ {
			t.Fatalf("missing L->Z change after failed publish recovery: %+v", ch)
		}
		if err := s2.FlushDomainChangesSince(mark2, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("failed_reset_publish_does_not_clear_flushed_gen0_on_empty_flush", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slot, vL)
		rowP := s1.LegacyTVMStorageRowKey(addr, slot)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)

		// Tx2 flushes L -> Y on gen 0.
		mTx2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slot, vY)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
			t.Fatal(err)
		}

		// Tx3 resets, fails publish, reverts, and does an empty flush.
		mTx3 := s2.DomainChangeJournalMark()
		snap := s2.Snapshot()
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s2.publishDomainChangesSince(failingDomainChangePublisher{err: errors.New("boom")}, mTx3, 3); err == nil {
			t.Fatal("expected publish error")
		}
		s2.RevertToSnapshot(snap)
		if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
			t.Fatal(err)
		}

		// Tx4 actually resets -> MUST still emit inverse gen0 Y -> L!
		mTx4 := s2.DomainChangeJournalMark()
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		chTx4, err := s2.collectDomainChangesSince(mTx4, 4)
		if err != nil {
			t.Fatal(err)
		}
		sawYtoL := false
		for _, ch := range chTx4 {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Generation == 0 && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vL[:]) {
					t.Fatalf("Tx4 gen0 inverse = %x->%x, want Y->L", ch.Prev, ch.Next)
				}
				sawYtoL = true
			}
		}
		if !sawYtoL {
			t.Fatalf("Tx4 missing gen0 Y->L inverse change: %+v", chTx4)
		}
		if err := s2.FlushDomainChangesSince(mTx4, 4); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		hist := NewPersistentHistoryReader(disk, nil, 2)
		if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 2, 4); err != nil || !ok || !bytes.Equal(got, vY[:]) {
			t.Fatalf("AsOf(tx2) gen0 P=(%x,%v,%v), want Y", got, ok, err)
		}
		if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, rowP[:], 4, 4); err != nil || !ok || !bytes.Equal(got, vL[:]) {
			t.Fatalf("AsOf(tx4) gen0 P=(%x,%v,%v), want restored L", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})
}

// Round-7 R6-P2-04: ResetAccountKV must not claim localAccFieldFull over
// unrelated speculative balance fields while preserving conservative OCC write
// recording.
func TestRound7_R6P204_ResetAccountKVPreservesUnrelatedDurableAndReboundBalance(t *testing.T) {
	addr := testAddr(0xd7)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	s, _ := New(tcommon.Hash{}, db)
	s.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s.DomainChangeJournalMark()
	s.CreateAccount(addr, corepb.AccountType_Normal)
	s.AddBalance(addr, 100)
	if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := s.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	root, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	var bal999, bal555 [8]byte
	binary.BigEndian.PutUint64(bal999[:], 999)
	binary.BigEndian.PutUint64(bal555[:], 555)
	reader1 := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
		},
	}
	reader2 := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal555[:]}},
		},
	}

	w, _ := New(root, db)
	w.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := w.DomainChangeJournalMark()
	var rec TransactionAccessRecorder
	rec.Reset(8)
	w.SetTransactionAccessRecorder(&rec)
	w.SetTransactionVersionedValueReader(reader1, 2)
	if got := w.GetBalance(addr); got != 999 {
		t.Fatalf("bound GetBalance=%d, want 999", got)
	}
	if err := w.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	w.SetTransactionAccessRecorder(nil)
	if rec.accessMode(TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr})&TransactionAccessWrite == 0 {
		t.Fatal("ResetAccountKV must preserve conservative TransactionAccessAccount OCC write")
	}

	// Unbind -> durable balance 100 must be restored, NOT 999, while gen=1 survives!
	w.SetTransactionVersionedValueReader(nil, 0)
	if got := w.GetBalance(addr); got != 100 {
		t.Fatalf("post-unbind GetBalance=%d, want durable 100", got)
	}
	if _, ok, err := w.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("k")); err != nil || ok {
		t.Fatalf("post-unbind ResetAccountKV lost generation bump: ok=%v err=%v", ok, err)
	}

	// Rebind reader2 -> balance 555 overlaid while gen=1 survives!
	w.SetTransactionVersionedValueReader(reader2, 3)
	if got := w.GetBalance(addr); got != 555 {
		t.Fatalf("post-rebind GetBalance=%d, want 555", got)
	}

	// Unbind, flush history, and commit -> durable balance 100 with gen=1, exact KVGeneration history, MuHash & unwind match!
	w.SetTransactionVersionedValueReader(nil, 0)
	ch2, err := w.collectDomainChangesSince(m2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sawGen := false
	for _, ch := range ch2 {
		if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
			if ch.PrevExists || !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 1 {
				t.Fatalf("KVGeneration change = Prev(%x,%v)->Next(%x,%v), want absent->1", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			sawGen = true
		}
	}
	if !sawGen {
		t.Fatalf("missing KVGeneration absent->1 change: %+v", ch2)
	}
	if err := w.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := w.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if g, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); !ok || g != 1 {
		t.Fatalf("persisted KVGeneration=(%d,%v), want (1,true)", g, ok)
	}
	verify, _ := New(r2, db)
	if got := verify.GetBalance(addr); got != 100 {
		t.Fatalf("committed GetBalance=%d, want durable 100", got)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		root,
	)
	if err != nil || u1 != root {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, root.Hex())
	}
	if _, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); ok {
		t.Fatal("unwound KVGeneration still exists, want absent")
	}
}

// Round-7 R6-P2-05: Unbinding must rebase accountChange, accountScalarChange,
// and codeChange journal entries so subsequent RevertToSnapshot or temporal
// history flush never resurrects speculative state.
func TestRound7_R6P205_AccountScalarCodeJournalRebaseOnUnbindRevertAndHistory(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("accountChange_unbind_then_revert", func(t *testing.T) {
		addr := testAddr(0xd8)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		var bal999 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
		}
		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		snap := w.Snapshot()
		w.SetIsWitness(addr, true)
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap)
		if got := w.GetBalance(addr); got != 100 {
			t.Fatalf("post-unbind-revert GetBalance=%d, want durable 100", got)
		}
		if w.IsWitness(addr) {
			t.Fatal("post-unbind-revert IsWitness=true, want false")
		}
	})

	t.Run("accountScalarChange_unbind_then_revert_nested_partial", func(t *testing.T) {
		addr := testAddr(0xd9)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		var bal999, allow50, net88 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		binary.BigEndian.PutUint64(allow50[:], 50)
		binary.BigEndian.PutUint64(net88[:], 88)
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldAllowance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: allow50[:]}},
			},
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldNetUsage}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: net88[:]}},
			},
		}
		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		snap1 := w.Snapshot()
		w.SetAllowance(addr, 7)
		snap2 := w.Snapshot()
		w.SetNetUsage(addr, 42)
		w.SetTransactionVersionedValueReader(nil, 0)

		w.RevertToSnapshot(snap2)
		if w.GetBalance(addr) != 100 || w.GetAllowance(addr) != 7 || w.GetNetUsage(addr) != 0 {
			t.Fatalf("after snap2 revert: bal=%d allow=%d net=%d, want (100,7,0)", w.GetBalance(addr), w.GetAllowance(addr), w.GetNetUsage(addr))
		}
		w.RevertToSnapshot(snap1)
		if w.GetBalance(addr) != 100 || w.GetAllowance(addr) != 0 || w.GetNetUsage(addr) != 0 {
			t.Fatalf("after snap1 revert: bal=%d allow=%d net=%d, want (100,0,0)", w.GetBalance(addr), w.GetAllowance(addr), w.GetNetUsage(addr))
		}
	})

	t.Run("accountChange_history_flush_without_revert", func(t *testing.T) {
		addr := testAddr(0xda)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		s1.AddBalance(addr, 100)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		var bal999 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetIsWitness(addr, true)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		hist := NewPersistentHistoryReader(disk, nil, 2)
		accAt1, err := hist.AccountAt(addr, 1)
		if err != nil || accAt1 == nil || accAt1.Balance() != 100 || accAt1.IsWitness() {
			t.Fatalf("AsOf(tx1) account = %+v err=%v, want bal=100 witness=false (999 leaked!)", accAt1, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("codeChange_unbind_then_revert_and_history_flush", func(t *testing.T) {
		addr := testAddr(0xdb)
		other := testAddr(0xdc)
		code1 := []byte{0x60, 0x01, 0x00}
		code2 := []byte{0x60, 0x02, 0x00}
		code3 := []byte{0x60, 0x03, 0x00}
		code4 := []byte{0x60, 0x04, 0x00}
		hash1 := tcommon.Keccak256(code1)
		hash2 := tcommon.Keccak256(code2)
		hash3 := tcommon.Keccak256(code3)

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.AddBalance(addr, 100)
		s1.SetCode(addr, code1)
		s1.CreateAccount(other, corepb.AccountType_Contract)
		s1.SetCode(other, code2)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		accSpec := types.NewAccount(addr, corepb.AccountType_Contract)
		accSpec.SetBalance(999)
		coreSpec, _ := accSpec.MarshalStorageCoreV4(addr)
		env2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreSpec, EmptyKVRoot, 0, hash2)
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env2}},
			},
		}

		// Reversed rollback ordering: Bind -> snap1 -> SetCode(C3) -> snap2 -> SetCode(C4) -> Unbind -> Revert(snap2) -> Revert(snap1).
		w, _ := New(r1, db)
		w.SetTransactionVersionedValueReader(reader, 2)
		snap1 := w.Snapshot()
		w.SetCode(addr, code3)
		snap2 := w.Snapshot()
		w.SetCode(addr, code4)
		w.SetTransactionVersionedValueReader(nil, 0)

		w.RevertToSnapshot(snap2)
		if w.GetCodeHash(addr) != hash3 || !bytes.Equal(w.GetCode(addr), code3) {
			t.Fatalf("after snap2 revert: hash=%x code=%x, want C3", w.GetCodeHash(addr), w.GetCode(addr))
		}
		w.RevertToSnapshot(snap1)
		if w.GetCodeHash(addr) != hash1 || !bytes.Equal(w.GetCode(addr), code1) {
			t.Fatalf("after snap1 revert: hash=%x code=%x, want durable C1", w.GetCodeHash(addr), w.GetCode(addr))
		}

		// History flush without revert: Bind -> SetCode(C3) -> Unbind -> Flush -> Commit -> Unwind.
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetCode(addr, code3)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("direct_rebind_then_revert_rehydrates_replacement_reader", func(t *testing.T) {
		addr := testAddr(0xdd)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		var bal999, bal555 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		binary.BigEndian.PutUint64(bal555[:], 555)
		reader1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal999[:]}},
			},
		}
		reader2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal555[:]}},
			},
		}
		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader1, 2)
		snap := w.Snapshot()
		w.SetIsWitness(addr, true)
		w.SetTransactionVersionedValueReader(reader2, 3)
		w.RevertToSnapshot(snap)
		if got := w.GetBalance(addr); got != 555 {
			t.Fatalf("direct-rebind-then-revert GetBalance=%d, want reader2 555", got)
		}
		// Unbinding afterward must still evict reader2's speculative 555 cleanly.
		w.SetTransactionVersionedValueReader(nil, 0)
		if got := w.GetBalance(addr); got != 100 {
			t.Fatalf("post-unbind GetBalance=%d, want durable 100", got)
		}
	})
}

// Round-7 R6-P2-06: Tombstone eviction on absent durable accounts must preserve
// local deletions across direct rebind AND preserve restorable snapshot writes
// across unbind-then-revert.
func TestRound7_R6P206_TombstoneEvictionDirectRebindAndUnbindRevert(t *testing.T) {
	t.Run("direct_rebind_preserves_local_KV_tombstone_and_zero_storage", func(t *testing.T) {
		addr := testAddr(0xde)
		slot := tcommon.Hash{31: 0x09}
		vSpec := tcommon.Hash{31: 0x77}
		s := newTestStateDB(t)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		makeReader := func() testTransactionVersionedReader {
			return testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "q"}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("live")}},
				},
				{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
				},
			}
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(makeReader(), 2)
		if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
			t.Fatal(err)
		}
		w.SetState(addr, slot, tcommon.Hash{})

		// Direct rebind to Reader2: local deletion & zero storage MUST still win!
		w.SetTransactionVersionedValueReader(makeReader(), 3)
		if val, ok, err := w.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || ok {
			t.Fatalf("post-rebind GetAccountKV=(%q,%v,%v), want deleted", val, ok, err)
		}
		if got := w.GetState(addr, slot); got != (tcommon.Hash{}) {
			t.Fatalf("post-rebind GetState=%x, want 0", got)
		}

		// Final unbind to durable (where addr is absent) cleanly evicts tombstone-only obj.
		w.SetTransactionVersionedValueReader(nil, 0)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists=true after unbinding tombstone-only absent durable account")
		}
	})

	t.Run("unbind_then_revert_restores_staged_local_KV_and_storage", func(t *testing.T) {
		addr := testAddr(0xdf)
		slot := tcommon.Hash{31: 0x0a}
		vLocal := tcommon.Hash{31: 0x55}
		s := newTestStateDB(t)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("r1")}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		snap0 := w.Snapshot()
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		w.SetState(addr, slot, vLocal)
		snap1 := w.Snapshot()
		if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
			t.Fatal(err)
		}
		w.SetState(addr, slot, tcommon.Hash{})

		// Unbind evicts tombstone-only object on absent durable account.
		w.SetTransactionVersionedValueReader(nil, 0)
		if w.AccountExists(addr) {
			t.Fatal("expected eviction on unbind before revert")
		}

		// Revert to snap1 MUST recreate local overlay and restore V & vLocal!
		w.RevertToSnapshot(snap1)
		if val, ok, err := w.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("after snap1 revert GetAccountKV=(%q,%v,%v), want (V,true,nil)", val, ok, err)
		}
		if got := w.GetState(addr, slot); got != vLocal {
			t.Fatalf("after snap1 revert GetState=%x, want %x", got, vLocal)
		}
		// Copy before reverting w; reverting w all the way back to snap0 removes
		// the phantom local object cleanly while cp still holds snap1's overlay.
		cp, err := w.Copy()
		if err != nil {
			t.Fatal(err)
		}
		w.RevertToSnapshot(snap0)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists=true after reverting all local writes to snap0 on absent durable account")
		}
		// Commit cp and verify it persists both the owning envelope and the
		// restored KV/storage overlay with exact MuHash parity.
		rCommit, err := cp.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(s.db.DiskDB()); err != nil || rebuilt != rCommit {
			t.Fatalf("committed restored overlay MuHash=%s err=%v want=%s", rebuilt.Hex(), err, rCommit.Hex())
		}
		reopen, err := New(rCommit, s.db)
		if err != nil {
			t.Fatal(err)
		}
		if !reopen.AccountExists(addr) {
			t.Fatal("expected cp.Commit() to persist owning envelope for restored durable-absent overlay")
		}
		if val, ok, err := reopen.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("reopened GetAccountKV=(%q,%v,%v), want (V,true,nil)", val, ok, err)
		}
		if got := reopen.GetState(addr, slot); got != vLocal {
			t.Fatalf("reopened GetState=%x, want %x", got, vLocal)
		}
	})
}

// Round-7 R6-P2-07: Reset journal must prune clean speculative storage slots and
// clean contractMeta on unbind, and storageOriginReconcileChange must scrub
// speculative reconciledOpt evidence.
func TestRound7_R6P207_ResetJournalCleanStoragePruneAndOriginReconcileScrub(t *testing.T) {
	t.Run("kvResetChange_prunes_clean_speculative_storage_and_keeps_dirty_local", func(t *testing.T) {
		addr := testAddr(0xe0)
		slotClean := tcommon.Hash{31: 0x01}
		slotDirty := tcommon.Hash{31: 0x02}
		vDurA := tcommon.Hash{31: 0xaa}
		vSpecB := tcommon.Hash{31: 0xbb}
		vLocal := tcommon.Hash{31: 0xcc}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "MetaA", TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "MetaB", TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}
		metaBBytes, _ := proto.Marshal(metaB)

		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, metaA)
		s.SetState(addr, slotClean, vDurA)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessStorage, Address: addr, StorageKey: slotClean}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpecB[:]}},
			},
			{Kind: TransactionAccessContractMetadata, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaBBytes}},
			},
		}

		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		if got := w.GetState(addr, slotClean); got != vSpecB {
			t.Fatalf("bound GetState=%x, want spec B", got)
		}
		if gotMeta := w.GetContract(addr); gotMeta == nil || gotMeta.Name != "MetaB" {
			t.Fatalf("bound GetContract=%v, want MetaB", gotMeta)
		}
		w.SetState(addr, slotDirty, vLocal)
		snap := w.Snapshot()
		if err := w.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap)

		if got := w.GetState(addr, slotClean); got != vDurA {
			t.Fatalf("post-unbind reset-revert clean slot=%x, want durable A (spec B leaked!)", got)
		}
		if got := w.GetState(addr, slotDirty); got != vLocal {
			t.Fatalf("post-unbind reset-revert dirty slot=%x, want local %x", got, vLocal)
		}
		if gotMeta := w.GetContract(addr); gotMeta == nil || gotMeta.Name != "MetaA" {
			t.Fatalf("post-unbind reset-revert GetContract=%v, want durable MetaA", gotMeta)
		}
	})

	t.Run("storageOriginReconcileChange_scrub_reconciles_opt_row_before_history_flush", func(t *testing.T) {
		addr := testAddr(0xe1)
		slot := tcommon.Hash{31: 0x0b}
		vA := tcommon.Hash{31: 0x11}
		vX := tcommon.Hash{31: 0x22}
		vC := tcommon.Hash{31: 0x33}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x1a}, 32), Version: 1}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x2b}, 32), Version: 1}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		legKey := s1.LegacyTVMStorageRowKey(addr, slot)
		addrHashA, _, _ := s1.resolveStorageLayout(addr)
		optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slot)
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vA[:]); err != nil {
			t.Fatal(err)
		}
		if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vX[:]); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		// Verify both durable rows exist on disk.
		if _, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legKey[:]); !ok {
			t.Fatal("durable legacy row missing")
		}
		if _, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); !ok {
			t.Fatal("durable optimized row missing")
		}

		// Reader supplies an opt(K) tombstone.
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractStorage, LogicalKey: string(optKey)}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetState(addr, slot, vC)
		snap := s2.Snapshot()
		// Switching metadata appends storageOriginReconcileChange{prevReconciledOpt: true}.
		s2.SetContract(addr, metaB)
		// Unbind scrubs storageOriginReconcileChange.prevReconciledOpt -> false AND reconciles!
		s2.SetTransactionVersionedValueReader(nil, 0)
		// Reverting to snap reverts SetContract(metaB) AND restores reconciledOpt=false (NOT stale true!).
		s2.RevertToSnapshot(snap)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if _, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); ok {
			t.Fatal("durable opt(K) was not deleted")
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); !ok || !bytes.Equal(got, vX[:]) {
			t.Fatalf("unwound opt(K)=(%x,%v), want durable X", got, ok)
		}
	})
}

// Round-7 R6-P2-08: Leaving a versioned reader that supplied an optimized-row
// tombstone must reconcile the durable optimized deletion BEFORE temporal
// history flush so inverse history includes opt(K): X -> absent.
func TestRound7_R6P208_UnbindVersionedOptTombstoneEmitsOptDeletionInHistory(t *testing.T) {
	addr := testAddr(0xe2)
	slot := tcommon.Hash{31: 0x0c}
	vA := tcommon.Hash{31: 0x11}
	vX := tcommon.Hash{31: 0x22}
	vC := tcommon.Hash{31: 0x33}
	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta)
	legKey := s1.LegacyTVMStorageRowKey(addr, slot)
	addrHash, _, _ := s1.resolveStorageLayout(addr)
	optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
	// Seed BOTH durable rows explicitly via SetAccountKV.
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vA[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vX[:]); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legKey[:]); !ok || !bytes.Equal(got, vA[:]) {
		t.Fatalf("seed legacy=(%x,%v), want A", got, ok)
	}
	if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); !ok || !bytes.Equal(got, vX[:]) {
		t.Fatalf("seed opt=(%x,%v), want X", got, ok)
	}

	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractStorage, LogicalKey: string(optKey)}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(reader, 2)
	s2.SetState(addr, slot, vC)
	s2.SetTransactionVersionedValueReader(nil, 0)
	s2.FinalizeTransaction()

	changes, err := s2.collectDomainChangesSince(m2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sawLeg, sawOpt := false, false
	for _, ch := range changes {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
			continue
		}
		if bytes.Equal(ch.Key, legKey[:]) {
			if !ch.PrevExists || !bytes.Equal(ch.Prev, vA[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vC[:]) {
				t.Fatalf("legacy change = %+v, want A->C", ch)
			}
			sawLeg = true
		}
		if bytes.Equal(ch.Key, optKey) {
			if !ch.PrevExists || !bytes.Equal(ch.Prev, vX[:]) || ch.NextExists {
				t.Fatalf("opt change = %+v, want X->absent", ch)
			}
			sawOpt = true
		}
	}
	if !sawLeg || !sawOpt {
		t.Fatalf("missing history changes after unbinding opt tombstone: sawLeg=%v sawOpt=%v", sawLeg, sawOpt)
	}
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	hist := NewPersistentHistoryReader(disk, nil, 2)
	if got, ok, err := hist.readStateKVAsOfTxNum(addr, 0, kvdomains.ContractStorage, optKey, 1, 2); err != nil || !ok || !bytes.Equal(got, vX[:]) {
		t.Fatalf("AsOf(tx1) opt(K)=(%x,%v,%v), want X", got, ok, err)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legKey[:]); !ok || !bytes.Equal(got, vA[:]) {
		t.Fatalf("unwound legacy=(%x,%v), want A", got, ok)
	}
	if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); !ok || !bytes.Equal(got, vX[:]) {
		t.Fatalf("unwound opt=(%x,%v), want X", got, ok)
	}
}

// Round-7 R6-P2-09: UnfrozenV2 versioned probing must discover live entries
// beyond 65,536 consecutive tombstones without silent truncation.
func TestRound7_R6P209_UnfrozenV2DiscoveryBeyond65536Tombstones(t *testing.T) {
	addr := testAddr(0xe3)
	s := newTestStateDB(t)
	s.CreateAccount(addr, corepb.AccountType_Normal)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	const liveSeq = uint64(65536)
	encLive, _ := appendAccountUnfrozenV2(nil, &corepb.Account_UnFreezeV2{
		Type:               corepb.ResourceCode_ENERGY,
		UnfreezeAmount:     6553600,
		UnfreezeExpireTime: 88888,
	})
	reader := make(testTransactionVersionedReader, liveSeq+1)
	for seq := uint64(0); seq < liveSeq; seq++ {
		reader[TransactionAccessKey{
			Kind:       TransactionAccessAccountKV,
			Address:    addr,
			KVDomain:   kvdomains.AccountUnfrozenV2Aux,
			LogicalKey: string(accountUnfrozenV2Key(seq)),
		}] = []testTransactionVersion{{txIndex: 1, value: TransactionWriteValue{Exists: false}}}
	}
	reader[TransactionAccessKey{
		Kind:       TransactionAccessAccountKV,
		Address:    addr,
		KVDomain:   kvdomains.AccountUnfrozenV2Aux,
		LogicalKey: string(accountUnfrozenV2Key(liveSeq)),
	}] = []testTransactionVersion{{txIndex: 2, value: TransactionWriteValue{Exists: true, Value: encLive}}}

	w, _ := New(root, s.db)
	w.SetTransactionVersionedValueReader(reader, 3)
	got := w.GetUnfrozenV2(addr)
	if len(got) != 1 || got[0].UnfreezeAmount != 6553600 {
		t.Fatalf("UnfrozenV2 past 65536 tombstones = %+v, want [6553600]", got)
	}
	// Appending a new entry must choose sequence 65537 (NOT 0!).
	w.AddUnfreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 123, 99999)
	if _, ok, err := w.GetAccountKV(addr, kvdomains.AccountUnfrozenV2Aux, accountUnfrozenV2Key(liveSeq+1)); err != nil || !ok {
		t.Fatalf("AddUnfreezeV2 did not allocate seq=%d: ok=%v err=%v", liveSeq+1, ok, err)
	}
}

// Round-7 R6-P3-01: ensureGroupedAddr must handle many distinct contracts with
// single and aliased dirty storage slots linearly with exact MuHash + unwind.
func TestRound7_R6P301_EnsureGroupedAddrManyAddressesDeterministic(t *testing.T) {
	const numContracts = 300
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot1 := tcommon.Hash{0: 0x01, 31: 0x55}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x55}
	v1 := tcommon.Hash{31: 0x11}
	v2 := tcommon.Hash{31: 0x22}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(testAddr(0x01), corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	for i := 0; i < numContracts; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[19] = byte(i >> 8)
		addr[20] = byte(i)
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		s2.SetState(addr, slot1, v1)
		if i%10 == 0 {
			s2.SetState(addr, slot2, v2)
		}
	}
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-7 R6-P3-02: Closes every remaining regression blind spot identified in
// Codex R6 review (no-post-reset & repeated-reset, eager-migration rollback,
// obj.kvDirty fallback without flushedPhysicalKV masking, journal scrub with
// prior dirty KV + local survival check, complete partial-setter matrix,
// same-DB delayed publication across overflow, real CapturedCommit fold, and
// CommitWithStatsOptions / scope.FlushLatest panic cleanup).
func TestRound7_R6P302_RemainingDiscriminationGaps(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("gap1_isolated_no_post_reset_and_repeated_resets", func(t *testing.T) {
		addr := testAddr(0xe4)
		slot := tcommon.Hash{31: 0x01}
		vL := tcommon.Hash{31: 0x11}
		vY := tcommon.Hash{31: 0x22}
		vZ := tcommon.Hash{31: 0x33}
		vW := tcommon.Hash{31: 0x44}

		// Sub-case A: SetState(Y) -> ResetAccountKV with NO post-reset write.
		{
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })
			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slot, vL)
			rowP := s1.LegacyTVMStorageRowKey(addr, slot)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetState(addr, slot, vY)
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.FinalizeTransaction()
			ch, err := s2.collectDomainChangesSince(m2, 2)
			if err != nil {
				t.Fatal(err)
			}
			for _, c := range ch {
				if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == addr && c.Domain == kvdomains.ContractStorage && bytes.Equal(c.Key, rowP[:]) {
					t.Fatalf("no-post-reset emitted superseded storage change: %+v", c)
				}
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
		}

		// Sub-case B: Repeated resets in same tx AND across txs (gen0 -> gen1 -> gen2 -> gen3).
		{
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })
			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slot, vL)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

			// Tx2: write Y (gen0), reset (gen1), write Z (gen1), flush.
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetState(addr, slot, vY)
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slot, vZ)
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
				t.Fatal(err)
			}

			// Tx3: two resets in one tx (gen1 -> gen2 -> gen3) with intermediate write + final W.
			mTx3 := s2.DomainChangeJournalMark()
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slot, vY)
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slot, vW)
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
				t.Fatal(err)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("repeated-reset MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			rowP := s2.LegacyTVMStorageRowKey(addr, slot)
			hist := NewPersistentHistoryReader(disk, nil, 2)
			if got, ok, err := hist.readStateKVAsOfTxNum(addr, 1, kvdomains.ContractStorage, rowP[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vZ[:]) {
				t.Fatalf("repeated-reset AsOf(tx2) gen1=(%x,%v,%v), want Z", got, ok, err)
			}
			if _, ok, err := hist.readStateKVAsOfTxNum(addr, 1, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || ok {
				t.Fatalf("repeated-reset AsOf(tx3) gen1 exists=%v err=%v, want absent", ok, err)
			}
			if _, ok, err := hist.readStateKVAsOfTxNum(addr, 2, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || ok {
				t.Fatalf("repeated-reset AsOf(tx3) gen2 exists=%v err=%v, want absent", ok, err)
			}
			if got, ok, err := hist.readStateKVAsOfTxNum(addr, 3, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vW[:]) {
				t.Fatalf("repeated-reset AsOf(tx3) gen3=(%x,%v,%v), want W", got, ok, err)
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("repeated-reset unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
		}
	})

	t.Run("gap2_eager_migration_snapshot_rollback", func(t *testing.T) {
		addr := testAddr(0xe5)
		slot := tcommon.Hash{31: 0x0d}
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x35}, 32), Version: 1}

		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetContract(addr, meta)
		legKey := s.LegacyTVMStorageRowKey(addr, slot)
		addrHash, _, _ := s.resolveStorageLayout(addr)
		optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
		if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], make([]byte, 32)); err != nil {
			t.Fatal(err)
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, s.db)
		tvm := &TVMStorage{Optimize: true, ProtectLegacyReads: false}
		snap := s2.Snapshot()
		val, exists, oot, err := tvm.Read(s2, addr, slot)
		if err != nil || oot || !exists || val != (tcommon.Hash{}) {
			t.Fatalf("eager-migrate Read=(%x,%v,%v,%v), want (0,true,false,nil)", val, exists, oot, err)
		}
		if _, ok, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, optKey); err != nil || !ok {
			t.Fatalf("expected eager migration to create optKey before rollback: ok=%v err=%v", ok, err)
		}
		if len(tvm.txWritten) != 1 {
			t.Fatalf("expected original TVMStorage.txWritten len=1 after eager migration, got %d", len(tvm.txWritten))
		}
		s2.RevertToSnapshot(snap)
		// After rollback: optKey absent, legacy zero present, AND original tvm.txWritten cleared!
		if len(tvm.txWritten) != 0 {
			t.Fatalf("original TVMStorage.txWritten not rolled back: len=%d", len(tvm.txWritten))
		}
		if _, ok, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, optKey); err != nil || ok {
			t.Fatalf("after eager-migration rollback optKey exists=%v err=%v, want absent", ok, err)
		}
		if _, ok, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, legKey[:]); err != nil || !ok {
			t.Fatalf("after eager-migration rollback legKey exists=%v err=%v, want present", ok, err)
		}
		// Protected read on the SAME original tvm instance sees durable legacy zero without stale txWritten.
		tvm.ProtectLegacyReads = true
		val, exists, oot, err = tvm.Read(s2, addr, slot)
		if err != nil || oot || !exists || val != (tcommon.Hash{}) {
			t.Fatalf("post-rollback protected Read=(%x,%v,%v,%v), want (0,true,false,nil)", val, exists, oot, err)
		}
	})

	t.Run("gap3_obj_kvDirty_fallback_without_flushedPhysicalKV_masking", func(t *testing.T) {
		addr := testAddr(0xe6)
		slot := tcommon.Hash{31: 0x05}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x16}, 32), Version: 1}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x27}, 32), Version: 1}
		vL := tcommon.Hash{31: 0x1a}
		vM := tcommon.Hash{31: 0x2b}
		vY := tcommon.Hash{31: 0x3c}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		legA := s1.LegacyTVMStorageRowKey(addr, slot)
		s1.SetState(addr, slot, vL)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		// Stage M into obj.kvDirty WITHOUT flushing (so flushedPhysicalKV is empty!).
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], vM[:]); err != nil {
			t.Fatal(err)
		}
		mark := s2.DomainChangeJournalMark()
		s2.SetContract(addr, metaB)
		s2.SetState(addr, slot, vY)
		s2.SetContract(addr, metaA)
		s2.FinalizeTransaction()
		ch, err := s2.collectDomainChangesSince(mark, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(s2.changeSet.flushedPhysicalKV) != 0 {
			t.Fatalf("expected empty flushedPhysicalKV, got %d", len(s2.changeSet.flushedPhysicalKV))
		}
		sawMtoY := false
		for _, c := range ch {
			if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == addr && c.Domain == kvdomains.ContractStorage && bytes.Equal(c.Key, legA[:]) {
				if !c.PrevExists || !bytes.Equal(c.Prev, vM[:]) || !c.NextExists || !bytes.Equal(c.Next, vY[:]) {
					t.Fatalf("kvDirty fallback emitted %x->%x, want M->Y", c.Prev, c.Next)
				}
				sawMtoY = true
			}
		}
		if !sawMtoY {
			t.Fatalf("missing M->Y change from obj.kvDirty fallback: %+v", ch)
		}
	})

	t.Run("gap4_journal_scrub_prior_dirty_KV_and_local_logical_survival", func(t *testing.T) {
		addr := testAddr(0xe7)
		slot := tcommon.Hash{31: 0x0e}
		vDur := tcommon.Hash{31: 0x11}
		vSpec := tcommon.Hash{31: 0x22}
		vPriorKV := tcommon.Hash{31: 0x29}
		vMid := tcommon.Hash{31: 0x33}
		vPhys := tcommon.Hash{31: 0x44}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, _ := New(tcommon.Hash{}, db)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slot, vDur)
		row := s.LegacyTVMStorageRowKey(addr, slot)
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractStorage, LogicalKey: string(row[:])}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
			},
		}
		w, _ := New(r1, db)
		w.SetTransactionVersionedValueReader(reader, 2)
		// Stage a PRIOR dirty KV entry before SetState + snap + physical overwrite.
		if err := w.SetAccountKV(addr, kvdomains.ContractStorage, row[:], vPriorKV[:]); err != nil {
			t.Fatal(err)
		}
		w.SetState(addr, slot, vMid)
		snap := w.Snapshot()
		if err := w.SetAccountKV(addr, kvdomains.ContractStorage, row[:], vPhys[:]); err != nil {
			t.Fatal(err)
		}
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap)
		// Explicitly assert the intended local logical value vMid survived!
		if got := w.GetState(addr, slot); got != vMid {
			t.Fatalf("local logical value did not survive scrub+revert: got %x, want %x", got, vMid)
		}
		r2, err := w.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, row[:]); !ok || !bytes.Equal(got, vMid[:]) {
			t.Fatalf("committed row=(%x,%v), want %x", got, ok, vMid)
		}
	})

	t.Run("gap5_complete_partial_setter_matrix_unbind_and_rebind", func(t *testing.T) {
		addr := testAddr(0xe8)
		peer := testAddr(0xe9)
		s := newTestStateDB(t)
		s.CreateAccount(addr, corepb.AccountType_Normal)
		s.AddBalance(addr, 100)
		s.CreateAccount(peer, corepb.AccountType_Normal)
		s.AddBalance(peer, 100)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}

		var bal999, bal555 [8]byte
		binary.BigEndian.PutUint64(bal999[:], 999)
		binary.BigEndian.PutUint64(bal555[:], 555)
		makeReader := func(bal []byte) testTransactionVersionedReader {
			return testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: bal}},
				},
			}
		}

		cases := []struct {
			name   string
			mutate func(w *StateDB)
			verify func(t *testing.T, w *StateDB)
		}{
			{"SetAccountType", func(w *StateDB) { w.SetAccountType(addr, corepb.AccountType_AssetIssue) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).Proto().GetType() != corepb.AccountType_AssetIssue {
					t.Fatal("AccountType lost")
				}
			}},
			{"CreateAccountWithTime", func(w *StateDB) { w.CreateAccountWithTime(addr, corepb.AccountType_Contract, 12345) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).Proto().GetCreateTime() != 12345 {
					t.Fatal("CreateTime lost")
				}
			}},
			{"SetAssetIssued", func(w *StateDB) { w.SetAssetIssued(addr, []byte("TOK"), "1000001") }, func(t *testing.T, w *StateDB) {
				pb := w.GetAccount(addr).Proto()
				if string(pb.GetAssetIssuedName()) != "TOK" || string(pb.GetAssetIssued_ID()) != "1000001" {
					t.Fatal("AssetIssued lost")
				}
			}},
			{"FreezeV1DelegatedBandwidth_owner", func(w *StateDB) { w.FreezeV1DelegatedBandwidth(addr, peer, 77) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).DelegatedFrozenBandwidth() != 77 {
					t.Fatal("DelegatedFrozenBandwidth lost")
				}
			}},
			{"FreezeV1DelegatedBandwidth_receiver", func(w *StateDB) { w.FreezeV1DelegatedBandwidth(peer, addr, 88) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).AcquiredDelegatedFrozenBandwidth() != 88 {
					t.Fatal("AcquiredDelegatedFrozenBandwidth lost")
				}
			}},
			{"AddAcquiredDelegatedFrozenV2", func(w *StateDB) { w.AddAcquiredDelegatedFrozenV2(addr, corepb.ResourceCode_BANDWIDTH, 66) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).AcquiredDelegatedFrozenV2BalanceForBandwidth() != 66 {
					t.Fatal("AcquiredDelegatedFrozenV2 lost")
				}
			}},
			{"SetAllowance", func(w *StateDB) { w.SetAllowance(addr, 11) }, func(t *testing.T, w *StateDB) {
				if w.GetAllowance(addr) != 11 {
					t.Fatal("Allowance lost")
				}
			}},
			{"SetLatestWithdrawTime", func(w *StateDB) { w.SetLatestWithdrawTime(addr, 22) }, func(t *testing.T, w *StateDB) {
				if w.GetAccount(addr).LatestWithdrawTime() != 22 {
					t.Fatal("LatestWithdrawTime lost")
				}
			}},
			{"SetNetUsage", func(w *StateDB) { w.SetNetUsage(addr, 33) }, func(t *testing.T, w *StateDB) {
				if w.GetNetUsage(addr) != 33 {
					t.Fatal("NetUsage lost")
				}
			}},
			{"SetLatestOperationTime", func(w *StateDB) { w.SetLatestOperationTime(addr, 44) }, func(t *testing.T, w *StateDB) {
				if w.GetLatestOperationTime(addr) != 44 {
					t.Fatal("LatestOperationTime lost")
				}
			}},
			{"SetLatestConsumeTime", func(w *StateDB) { w.SetLatestConsumeTime(addr, 55) }, func(t *testing.T, w *StateDB) {
				if w.GetLatestConsumeTime(addr) != 55 {
					t.Fatal("LatestConsumeTime lost")
				}
			}},
			{"SetFreeNetUsage", func(w *StateDB) { w.SetFreeNetUsage(addr, 66) }, func(t *testing.T, w *StateDB) {
				if w.GetFreeNetUsage(addr) != 66 {
					t.Fatal("FreeNetUsage lost")
				}
			}},
			{"SetLatestConsumeFreeTime", func(w *StateDB) { w.SetLatestConsumeFreeTime(addr, 77) }, func(t *testing.T, w *StateDB) {
				if w.GetLatestConsumeFreeTime(addr) != 77 {
					t.Fatal("LatestConsumeFreeTime lost")
				}
			}},
			{"SetNetWindow", func(w *StateDB) { w.SetNetWindow(addr, 99, true) }, func(t *testing.T, w *StateDB) {
				raw, opt := w.GetNetWindow(addr)
				if raw != 99 || !opt {
					t.Fatal("NetWindow lost")
				}
			}},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				w, _ := New(root, s.db)
				w.SetTransactionVersionedValueReader(makeReader(bal999[:]), 2)
				tc.mutate(w)
				w.SetTransactionVersionedValueReader(nil, 0)
				if got := w.GetBalance(addr); got != 100 {
					t.Fatalf("%s post-unbind GetBalance=%d, want durable 100", tc.name, got)
				}
				tc.verify(t, w)
				w.SetTransactionVersionedValueReader(makeReader(bal555[:]), 3)
				if got := w.GetBalance(addr); got != 555 {
					t.Fatalf("%s post-rebind GetBalance=%d, want 555", tc.name, got)
				}
				tc.verify(t, w)
			})
		}

		// Complement: locally owned Balance survives while unrelated speculative Allowance reloads.
		t.Run("AddBalance_reloads_unrelated_speculative_Allowance", func(t *testing.T) {
			var allow50, allow25 [8]byte
			binary.BigEndian.PutUint64(allow50[:], 50)
			binary.BigEndian.PutUint64(allow25[:], 25)
			rAllow1 := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldAllowance}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: allow50[:]}},
				},
			}
			rAllow2 := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldAllowance}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: allow25[:]}},
				},
			}
			w, _ := New(root, s.db)
			w.SetTransactionVersionedValueReader(rAllow1, 2)
			w.AddBalance(addr, 50)
			w.SetTransactionVersionedValueReader(nil, 0)
			if w.GetBalance(addr) != 150 || w.GetAllowance(addr) != 0 {
				t.Fatalf("post-unbind bal=%d allow=%d, want (150,0)", w.GetBalance(addr), w.GetAllowance(addr))
			}
			w.SetTransactionVersionedValueReader(rAllow2, 3)
			if w.GetBalance(addr) != 150 || w.GetAllowance(addr) != 25 {
				t.Fatalf("post-rebind bal=%d allow=%d, want (150,25)", w.GetBalance(addr), w.GetAllowance(addr))
			}
		})
	})

	t.Run("gap6_same_DB_delayed_publication_across_retired_overflow", func(t *testing.T) {
		addr := testAddr(0xea)
		slotA := tcommon.Hash{0: 0x01, 31: 0xcd}
		slotB := tcommon.Hash{0: 0x02, 31: 0xcd}

		storagePreimageCoordMu.Lock()
		savedOverflow := storagePreimageRetiredOverflowed
		savedRetired := append([]storagePreimageDiskKey(nil), storagePreimageRetiredBypassed...)
		savedCoords := make(map[storagePreimageDiskKey]*storagePreimageDiskCoordinator, len(storagePreimageCoords))
		for k, v := range storagePreimageCoords {
			savedCoords[k] = v
		}
		storagePreimageRetiredOverflowed = false
		storagePreimageRetiredBypassed = nil
		storagePreimageCoords = make(map[storagePreimageDiskKey]*storagePreimageDiskCoordinator)
		storagePreimageCoordMu.Unlock()
		t.Cleanup(func() {
			storagePreimageCoordMu.Lock()
			storagePreimageRetiredOverflowed = savedOverflow
			storagePreimageRetiredBypassed = savedRetired
			storagePreimageCoords = savedCoords
			storagePreimageCoordMu.Unlock()
		})

		firstDisk := ethrawdb.NewMemoryDatabase()
		liveDisks := make([]ethdb.Database, 0, storagePreimageMaxRetiredCoords+1)
		delayedBatch := firstDisk.NewBatch()
		var physKey tcommon.Hash

		for i := 0; i <= storagePreimageMaxRetiredCoords; i++ {
			d := firstDisk
			if i > 0 {
				d = ethrawdb.NewMemoryDatabase()
			}
			liveDisks = append(liveDisks, d)
			db := NewDatabaseWithConfig(d, DatabaseConfig{RecordStoragePreimages: true})
			if i == 0 {
				sTmp, _ := New(tcommon.Hash{}, db)
				physKey = sTmp.LegacyTVMStorageRowKey(addr, slotA)
				recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)
				// Stage delayed publication targeting firstDisk itself via deferred batch!
				if err := db.storagePreimages.flushRecords(delayedBatch, []StoragePreimageRecord{recB}, false); err != nil {
					t.Fatal(err)
				}
			} else {
				recB, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotB)
				if err := db.storagePreimages.flushRecords(d.NewBatch(), []StoragePreimageRecord{recB}, false); err != nil {
					t.Fatal(err)
				}
			}
			_ = db.Close()
		}

		storagePreimageCoordMu.Lock()
		overflowActive := storagePreimageRetiredOverflowed
		storagePreimageCoordMu.Unlock()
		if !overflowActive {
			t.Fatal("expected storagePreimageRetiredOverflowed=true before reopening lateDB")
		}

		// Reopen lateDB on firstDisk after retired overflow: flush slotA, then land delayed slotB, then flush slotA again!
		lateDB := NewDatabaseWithConfig(firstDisk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = lateDB.Close() })
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		if err := lateDB.storagePreimages.flushRecords(firstDisk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		// Delayed batch lands on firstDisk, overwriting slotA with slotB!
		if err := delayedBatch.Write(); err != nil {
			t.Fatal(err)
		}
		if gotMid, okMid, errMid := rawdb.ReadStateStoragePreimage(firstDisk, addr, 0, physKey[:]); errMid != nil || !okMid || gotMid != slotB {
			t.Fatalf("expected delayed batch to overwrite firstDisk preimage to slotB, got (%x,%v,%v)", gotMid, okMid, errMid)
		}
		// lateDB MUST NOT falsely deduplicate slotA; flushing slotA must restore slotA on firstDisk!
		if err := lateDB.storagePreimages.flushRecords(firstDisk, []StoragePreimageRecord{recA}, true); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(firstDisk, addr, 0, physKey[:]); err != nil || !ok || got != slotA {
			t.Fatalf("firstDisk preimage after delayed publication=(%x,%v,%v), want slotA", got, ok, err)
		}
	})

	t.Run("gap7_real_CapturedCommit_Fold_post_close_evicts_reopened_DB", func(t *testing.T) {
		addr := testAddr(0xeb)
		slotA := tcommon.Hash{0: 0x01, 31: 0xee}
		slotB := tcommon.Hash{0: 0x02, 31: 0xee}
		v1 := tcommon.Hash{31: 0x11}
		v2 := tcommon.Hash{31: 0x22}

		disk := ethrawdb.NewMemoryDatabase()
		// Create a real CapturedCommit on db2 (writing slotB via SetDeferFold + blockbuffer), then close db2!
		db2 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		buf := blockbuffer.New(disk)
		buf.BeginBlock(b1Hash, 1)
		s2, _ := New(tcommon.Hash{}, db2)
		s2.SetAccountKVIndexStore(buf)
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		physKey := s2.LegacyTVMStorageRowKey(addr, slotA)
		s2.SetState(addr, slotB, v2)
		s2.SetDeferFold(true)
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
			t.Fatal(err)
		}
		captured := s2.TakeCapturedFold()
		if captured == nil {
			t.Fatal("expected non-nil CapturedCommit")
		}
		_ = db2.Close()

		// Open db1 AFTER db2 closed and commit slotA -> caches slotA in db1!
		db1 := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db1.Close() })
		s1, _ := New(tcommon.Hash{}, db1)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slotA, v1)
		if _, err := s1.Commit(); err != nil {
			t.Fatal(err)
		}
		recA, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slotA)
		if toW, hits := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit for slotA before Fold, got toW=%d hits=%d", len(toW), hits)
		}

		// Fold captured commit directly onto disk -> writes slotB AND evicts db1's cache!
		if _, err := captured.Fold(disk); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
			t.Fatalf("disk preimage after CapturedCommit.Fold=(%x,%v,%v), want slotB", got, ok, err)
		}
		if toW, _ := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
			t.Fatalf("real CapturedCommit.Fold failed to evict reopened db1 cache (toWrite=%d, want 1)", len(toW))
		}
	})

	t.Run("gap8_CommitWithStatsOptions_scope_FlushLatest_panic_releases_inFlightWrites", func(t *testing.T) {
		addr := testAddr(0xec)
		slot := tcommon.Hash{31: 0x0f}
		v1 := tcommon.Hash{31: 0x11}

		baseDisk := ethrawdb.NewMemoryDatabase()
		var armed atomic.Bool
		var inFlightAtPanic atomic.Int64
		var db *Database
		wrappedDisk := &panicOnWriteDB{
			Database: baseDisk,
			armed:    &armed,
			onPanic: func() {
				db.storagePreimages.coord.mu.Lock()
				inFlightAtPanic.Store(int64(db.storagePreimages.coord.inFlightWrites))
				db.storagePreimages.coord.mu.Unlock()
			},
		}
		db = NewDatabaseWithConfig(wrappedDisk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		s, _ := New(tcommon.Hash{}, db)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		physKey := s.LegacyTVMStorageRowKey(addr, slot)
		s.SetState(addr, slot, v1)

		armed.Store(true)
		var recovered any
		func() {
			defer func() {
				recovered = recover()
			}()
			_, _, _ = s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		}()
		armed.Store(false)
		if recovered != "injected FlushLatest batch write panic" {
			t.Fatalf("unexpected panic value: got %v, want exact injected panic", recovered)
		}
		if inFlightAtPanic.Load() <= 0 {
			t.Fatalf("expected positive inFlightWrites at panic injection, got %d", inFlightAtPanic.Load())
		}
		db.storagePreimages.coord.mu.Lock()
		inFlight := db.storagePreimages.coord.inFlightWrites
		db.storagePreimages.coord.mu.Unlock()
		if inFlight != 0 {
			t.Fatalf("CommitWithStatsOptions FlushLatest panic leaked inFlightWrites=%d, want 0", inFlight)
		}

		// Subsequent healthy commit succeeds and populates dedup cache cleanly.
		sHealthy, _ := New(tcommon.Hash{}, db)
		sHealthy.CreateAccount(addr, corepb.AccountType_Contract)
		sHealthy.SetState(addr, slot, v1)
		if _, _, err := sHealthy.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1}); err != nil {
			t.Fatal(err)
		}
		rec, _ := makeStoragePreimageRecord(addr, 0, physKey[:], slot)
		if toW, hits := db.storagePreimages.prepareFlush([]StoragePreimageRecord{rec}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("post-panic healthy commit failed to admit dedup cache: toW=%d hits=%d", len(toW), hits)
		}
	})
}

type failOnKeyGetDB struct {
	ethdb.Database
	failKey []byte
	armed   *atomic.Bool
	err     error
	hits    atomic.Int64
}

func (d *failOnKeyGetDB) Get(key []byte) ([]byte, error) {
	if d.armed.Load() && bytes.Contains(key, d.failKey) {
		d.hits.Add(1)
		return nil, d.err
	}
	return d.Database.Get(key)
}

func (d *failOnKeyGetDB) Has(key []byte) (bool, error) {
	if d.armed.Load() && bytes.Contains(key, d.failKey) {
		d.hits.Add(1)
		return false, d.err
	}
	return d.Database.Has(key)
}

type spyDomainChangePublisher struct {
	calls   int
	changes []*rawdb.StateDomainChange
	err     error
}

func (p *spyDomainChangePublisher) PublishStateDomainChanges(changes []*rawdb.StateDomainChange) error {
	p.calls++
	if p.err == nil {
		p.changes = append(p.changes, changes...)
	}
	return p.err
}

// Round-8 R7-P1-01: Unflushed V0 alias physical before-image selection when
// rewriting a losing alias before clearing it, clearing two aliases in either
// order, plus unflushed A/A2/B and small-list/spilled-map discrimination.
func TestRound8_R7P101_UnflushedV0RewrittenLoserAndTwoClearedAliases(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("rewritten_losing_alias_before_optK1_clear", func(t *testing.T) {
		addr := testAddr(0xc1)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x88}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x88}
		vL := tcommon.Hash{31: 0x10}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		vRew := tcommon.Hash{31: 0x33}
		vX := tcommon.Hash{31: 0xff}

		for _, flushTx1 := range []bool{false, true} {
			name := "unflushed_Tx1"
			if flushTx1 {
				name = "flushed_Tx1"
			}
			t.Run(name, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetState(addr, slot1, vL)
				rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
				addrHash, _, _ := s1.resolveStorageLayout(addr)
				optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot1)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

				// Tx2: net-zero winner K2=L while losing alias K1=0xaa.
				mTx2 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.SetState(addr, slot2, vL)
				s2.FinalizeTransaction()
				if flushTx1 {
					if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
						t.Fatal(err)
					}
				}

				// Tx3: rewrite K1=0x33 BEFORE clearing K1 via opt(K1)!
				mTx3 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot1, vRew)
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vX[:]); err != nil {
					t.Fatal(err)
				}
				s2.FinalizeTransaction()
				ch3, err := s2.collectDomainChangesSince(mTx3, 3)
				if err != nil {
					t.Fatal(err)
				}
				for _, ch := range ch3 {
					if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
						t.Fatalf("spurious P change on rewritten losing alias: %+v", ch)
					}
				}
				if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
				if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("unwound P=(%x,%v), want L", got, ok)
				}
			})
		}
	})

	t.Run("two_cleared_aliases_reverse_and_forward_order_plus_physical_overwrite", func(t *testing.T) {
		addr := testAddr(0xc2)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x89}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x89}
		vL := tcommon.Hash{31: 0x10}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		vM := tcommon.Hash{31: 0x44}
		vX := tcommon.Hash{31: 0xee}
		vY := tcommon.Hash{31: 0xff}

		for _, mode := range []string{"clear_K2_then_K1", "clear_K1_then_K2", "physical_overwrite_P"} {
			for _, flushTx1 := range []bool{false, true} {
				tName := mode + "_unflushed"
				if flushTx1 {
					tName = mode + "_flushed"
				}
				t.Run(tName, func(t *testing.T) {
					disk := ethrawdb.NewMemoryDatabase()
					db := NewDatabase(disk)
					t.Cleanup(func() { _ = db.Close() })

					s1, _ := New(tcommon.Hash{}, db)
					s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
					m1 := s1.DomainChangeJournalMark()
					s1.CreateAccount(addr, corepb.AccountType_Contract)
					s1.SetState(addr, slot1, vL)
					rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
					addrHash, _, _ := s1.resolveStorageLayout(addr)
					optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot1)
					optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot2)
					if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
						t.Fatal(err)
					}
					r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
					if err != nil {
						t.Fatal(err)
					}

					s2, _ := New(r1, db)
					s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

					mTx2 := s2.DomainChangeJournalMark()
					s2.SetState(addr, slot1, vA)
					s2.SetState(addr, slot2, vB)
					s2.FinalizeTransaction()
					if flushTx1 {
						if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
							t.Fatal(err)
						}
					}

					mTx3 := s2.DomainChangeJournalMark()
					wantNext := vL
					switch mode {
					case "clear_K2_then_K1":
						if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
							t.Fatal(err)
						}
						if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vY[:]); err != nil {
							t.Fatal(err)
						}
					case "clear_K1_then_K2":
						if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vY[:]); err != nil {
							t.Fatal(err)
						}
						if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
							t.Fatal(err)
						}
					case "physical_overwrite_P":
						wantNext = vM
						if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowP[:], vM[:]); err != nil {
							t.Fatal(err)
						}
					}
					s2.FinalizeTransaction()
					ch3, err := s2.collectDomainChangesSince(mTx3, 3)
					if err != nil {
						t.Fatal(err)
					}
					sawP := false
					for _, ch := range ch3 {
						if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
							if !ch.PrevExists || !bytes.Equal(ch.Prev, vB[:]) || !ch.NextExists || !bytes.Equal(ch.Next, wantNext[:]) {
								t.Fatalf("Tx3 P change = %x->%x, want B->%x (losing alias A leaked!)", ch.Prev, ch.Next, wantNext)
							}
							sawP = true
						}
					}
					if !sawP {
						t.Fatalf("Tx3 missing expected P B->%x change", wantNext)
					}
					if flushTx1 {
						if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
							t.Fatal(err)
						}
						r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
						if err != nil {
							t.Fatal(err)
						}
						if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
							t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
						}
						u1, err := statedomains.UnwindMuHashCommitment(
							disk,
							statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
							statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
							r1,
						)
						if err != nil || u1 != r1 {
							t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
						}
					} else {
						// R8-P3-02: Also verify end-to-end parent unwind when the
						// unflushed block commits and unwinds from combined mark.
						if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
							t.Fatal(err)
						}
						r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
						if err != nil {
							t.Fatal(err)
						}
						if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
							t.Fatalf("unflushed MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
						}
						u1, err := statedomains.UnwindMuHashCommitment(
							disk,
							statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
							statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
							r1,
						)
						if err != nil || u1 != r1 {
							t.Fatalf("unflushed unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
						}
						if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); !ok || !bytes.Equal(got, vL[:]) {
							t.Fatalf("unflushed unwind P=(%x,%v), want L=%x", got, ok, vL)
						}
					}
				})
			}
		}
		// R8-P3-02: Unflushed net-zero prior winner (K1=A, K2=B->L) followed by
		// clearing both aliases must emit NO P change and unwind cleanly.
		for _, order := range []string{"clear_K2_then_K1", "clear_K1_then_K2"} {
			t.Run("unflushed_net_zero_winner_"+order, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
				addrHash, _, _ := s1.resolveStorageLayout(addr)
				optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot1)
				optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot2)
				s1.SetState(addr, slot1, vL)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
				mTx1 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.SetState(addr, slot2, vL)
				s2.FinalizeTransaction()
				mTx2 := s2.DomainChangeJournalMark()
				if order == "clear_K2_then_K1" {
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
						t.Fatal(err)
					}
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vY[:]); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vY[:]); err != nil {
						t.Fatal(err)
					}
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
						t.Fatal(err)
					}
				}
				s2.FinalizeTransaction()
				ch2, err := s2.collectDomainChangesSince(mTx2, 3)
				if err != nil {
					t.Fatal(err)
				}
				for _, ch := range ch2 {
					if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
						t.Fatalf("unexpected P change %x->%x on net-zero two-clear", ch.Prev, ch.Next)
					}
				}
				if err := s2.FlushDomainChangesSince(mTx1, 3); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
				if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("post-unwind P=(%x,%v), want L=%x", got, ok, vL)
				}
			})
		}
	})

	t.Run("unflushed_combined_A_A2_B_and_small_list_vs_spilled_map", func(t *testing.T) {
		addr := testAddr(0xc3)
		slot1 := tcommon.Hash{0: 0x01, 31: 0x8a}
		slot2 := tcommon.Hash{0: 0x02, 31: 0x8a}
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x18}, 32), Version: 0}
		metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x29}, 32), Version: 0}
		vL := tcommon.Hash{31: 0x10}
		vA := tcommon.Hash{31: 0xaa}
		vB := tcommon.Hash{31: 0xbb}
		vC := tcommon.Hash{31: 0xcc}
		vD := tcommon.Hash{31: 0xdd}
		vM := tcommon.Hash{31: 0xee}
		vX := tcommon.Hash{31: 0xff}

		// Combined-collection unflushed A / A2 / B!
		for _, mode := range []string{"A_Y", "A2_M", "B_optAK2"} {
			t.Run(mode, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetContract(addr, metaA)
				legA := s1.LegacyTVMStorageRowKey(addr, slot1)
				addrHashA, _, _ := s1.resolveStorageLayout(addr)
				optAK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slot2)
				s1.SetState(addr, slot1, vL)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				m := s2.DomainChangeJournalMark()
				// Unflushed Tx1 + Tx2 collected together from m!
				s2.SetContract(addr, metaB)
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.FinalizeTransaction()
				s2.SetContract(addr, metaA)
				wantA := vA
				switch mode {
				case "A_Y":
					wantA = vB
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], vB[:]); err != nil {
						t.Fatal(err)
					}
				case "A2_M":
					wantA = vM
					s2.SetState(addr, slot1, vC)
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legA[:], vM[:]); err != nil {
						t.Fatal(err)
					}
				case "B_optAK2":
					wantA = vA
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optAK2, vX[:]); err != nil {
						t.Fatal(err)
					}
				}
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(m, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("%s MuHash=%s err=%v want=%s", mode, rebuilt.Hex(), err, r2.Hex())
				}
				if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, legA[:]); !ok || !bytes.Equal(got, wantA[:]) {
					t.Fatalf("%s committed A.P=(%x,%v), want %x", mode, got, ok, wantA)
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("%s unwind=(%s,%v), want %s", mode, u1.Hex(), err, r1.Hex())
				}
			})
		}

		// Paired unflushed small-list (extraKVs=0) vs spilled-map (extraKVs=10) without flushedPhysicalKV masking!
		for _, extraKVs := range []int{0, 10} {
			name := "unflushed_small_kvList"
			if extraKVs > 0 {
				name = "unflushed_spilled_kvMap"
			}
			t.Run(name, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetState(addr, slot1, vL)
				rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
				r1, err := s1.Commit()
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				// Unflushed Tx1 sets K1=A, K2=B (flushedPhysicalKV remains empty!).
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.FinalizeTransaction()
				mark := s2.DomainChangeJournalMark()
				for i := 0; i < extraKVs; i++ {
					if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte{byte('a' + i)}, []byte{byte(i + 1)}); err != nil {
						t.Fatal(err)
					}
				}
				s2.SetState(addr, slot1, vC)
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowP[:], vM[:]); err != nil {
					t.Fatal(err)
				}
				s2.SetState(addr, slot1, vD)
				s2.FinalizeTransaction()
				ch, err := s2.collectDomainChangesSince(mark, 2)
				if err != nil {
					t.Fatal(err)
				}
				if len(s2.changeSet.flushedPhysicalKV) != 0 {
					t.Fatalf("expected empty flushedPhysicalKV, got %d", len(s2.changeSet.flushedPhysicalKV))
				}
				sawBtoD := false
				for _, c := range ch {
					if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == addr && c.Domain == kvdomains.ContractStorage && bytes.Equal(c.Key, rowP[:]) {
						if !c.PrevExists || !bytes.Equal(c.Prev, vB[:]) || !c.NextExists || !bytes.Equal(c.Next, vD[:]) {
							t.Fatalf("extraKVs=%d unflushed P change = %x->%x, want B->D", extraKVs, c.Prev, c.Next)
						}
						sawBtoD = true
					}
				}
				if !sawBtoD {
					t.Fatalf("extraKVs=%d missing unflushed P B->D change", extraKVs)
				}
			})
		}
	})
}

// Round-8 R7-P2-01: Reverting ResetAccountKV or physical-overwrite
// (storageOverlayClearChange) after unbinding a versioned opt-row tombstone
// must schedule optimized-row reconciliation BEFORE temporal history flush.
func TestRound8_R7P201_RevertedResetAndOverlayClearReconcileOptBeforeHistory(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	for _, mode := range []string{"reset_then_revert", "physical_overwrite_then_revert"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xc4)
			slot := tcommon.Hash{31: 0x0c}
			vA := tcommon.Hash{31: 0x11}
			vX := tcommon.Hash{31: 0x22}
			vC := tcommon.Hash{31: 0x33}
			vM := tcommon.Hash{31: 0x44}
			meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x45}, 32), Version: 1}

			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			legKey := s1.LegacyTVMStorageRowKey(addr, slot)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
			if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vA[:]); err != nil {
				t.Fatal(err)
			}
			if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vX[:]); err != nil {
				t.Fatal(err)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractStorage, LogicalKey: string(optKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(reader, 2)
			s2.SetState(addr, slot, vC)
			snap := s2.Snapshot()
			if mode == "reset_then_revert" {
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vM[:]); err != nil {
					t.Fatal(err)
				}
			}
			s2.SetTransactionVersionedValueReader(nil, 0)
			s2.RevertToSnapshot(snap)
			s2.FinalizeTransaction()

			changes, err := s2.collectDomainChangesSince(m2, 2)
			if err != nil {
				t.Fatal(err)
			}
			sawLeg, sawOpt := false, false
			for _, ch := range changes {
				if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
					continue
				}
				if bytes.Equal(ch.Key, legKey[:]) && ch.PrevExists && bytes.Equal(ch.Prev, vA[:]) && ch.NextExists && bytes.Equal(ch.Next, vC[:]) {
					sawLeg = true
				}
				if bytes.Equal(ch.Key, optKey) && ch.PrevExists && bytes.Equal(ch.Prev, vX[:]) && !ch.NextExists {
					sawOpt = true
				}
			}
			if !sawLeg || !sawOpt {
				t.Fatalf("%s missing reconciled history changes: sawLeg=%v sawOpt=%v", mode, sawLeg, sawOpt)
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("%s MuHash=%s err=%v want=%s", mode, rebuilt.Hex(), err, r2.Hex())
			}
			if _, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); ok {
				t.Fatalf("%s durable opt(K) not deleted", mode)
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("%s unwind=(%s,%v), want %s", mode, u1.Hex(), err, r1.Hex())
			}
			if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, optKey); !ok || !bytes.Equal(got, vX[:]) {
				t.Fatalf("%s unwound opt(K)=(%x,%v), want X", mode, got, ok)
			}
		})
	}
}

// Round-8 R7-P2-02: Generation history rebase must read durable KVGeneration
// independently of account-envelope existence and bypass the outgoing
// speculative versioned reader.
func TestRound8_R7P202_GenerationHistoryRebaseDeletedDurableAndSpeculativeShadow(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("recreate_deleted_account_with_durable_gen_1_emits_1_to_2", func(t *testing.T) {
		addr := testAddr(0xc5)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		// Block 1: create, reset to gen 1, then delete -> durable envelope ABSENT, durable KVGeneration = 1!
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s1.DeleteAccount(addr)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, ok, _ := rawdb.ReadStateAccountLatest(disk, addr); ok {
			t.Fatal("expected durable account envelope absent after delete")
		}
		if g, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); !ok || g != 1 {
			t.Fatalf("expected durable KVGeneration=1, got (%d,%v)", g, ok)
		}

		// Block 2: bind empty non-nil reader -> CreateAccount (gen 2) -> Unbind -> Flush -> Commit -> Unwind!
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 2)
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		s2.SetTransactionVersionedValueReader(nil, 0)
		ch2, err := s2.collectDomainChangesSince(m2, 2)
		if err != nil {
			t.Fatal(err)
		}
		sawGen1To2 := false
		for _, ch := range ch2 {
			if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
				if !ch.PrevExists || len(ch.Prev) != 8 || binary.BigEndian.Uint64(ch.Prev) != 1 ||
					!ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 2 {
					t.Fatalf("KVGeneration change = Prev(%x,%v)->Next(%x,%v), want 1->2", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
				sawGen1To2 = true
			}
		}
		if !sawGen1To2 {
			t.Fatalf("missing KVGeneration 1->2 change: %+v", ch2)
		}
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if g, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); !ok || g != 1 {
			t.Fatalf("unwound KVGeneration=(%d,%v), want (1,true)", g, ok)
		}
	})

	t.Run("absent_durable_gen_shadowed_by_speculative_gen_7_reset_and_delete", func(t *testing.T) {
		for _, op := range []string{"reset", "delete"} {
			t.Run(op, func(t *testing.T) {
				addr := testAddr(0xc6)
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Normal)
				s1.AddBalance(addr, 100)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}
				if _, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); ok {
					t.Fatal("expected durable KVGeneration row absent for fresh gen-0 account")
				}

				var gen7 [8]byte
				binary.BigEndian.PutUint64(gen7[:], 7)
				reader := testTransactionVersionedReader{
					{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
						{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: gen7[:]}},
					},
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				m2 := s2.DomainChangeJournalMark()
				s2.SetTransactionVersionedValueReader(reader, 2)
				if op == "reset" {
					if err := s2.ResetAccountKV(addr); err != nil {
						t.Fatal(err)
					}
				} else {
					s2.DeleteAccount(addr)
				}
				s2.SetTransactionVersionedValueReader(nil, 0)
				ch2, err := s2.collectDomainChangesSince(m2, 2)
				if err != nil {
					t.Fatal(err)
				}
				sawGen := false
				for _, ch := range ch2 {
					if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
						if ch.PrevExists {
							t.Fatalf("%s KVGeneration prevExists=true (prev=%x), want absent (speculative gen 7 leaked!)", op, ch.Prev)
						}
						sawGen = true
					}
				}
				if !sawGen {
					t.Fatalf("%s missing KVGeneration change", op)
				}
				if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("%s MuHash=%s err=%v want=%s", op, rebuilt.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("%s unwind=(%s,%v), want %s", op, u1.Hex(), err, r1.Hex())
				}
				if _, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); ok {
					t.Fatalf("%s unwound KVGeneration still exists, want absent", op)
				}
			})
		}
	})
}

// Round-8 R7-P2-03: Creating an account over a speculative tombstone and
// rolling back after unbind must restore the full durable contract (type,
// balance, code, codeHash, metadata, generation, and clean commit), while a
// non-reverted flush emits the exact durable->created history transition.
func TestRound8_R7P203_CreateOverSpeculativeTombstoneRollbackRestoresFullContract(t *testing.T) {
	addr := testAddr(0xc7)
	code1 := []byte{0x60, 0xaa, 0x60, 0xbb, 0x00}
	hash1 := tcommon.Keccak256(code1)
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableContract", TrxHash: bytes.Repeat([]byte{0x55}, 32), Version: 1}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("rollback_after_unbind_restores_full_durable_contract", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.AddBalance(addr, 500)
		s1.SetCode(addr, code1)
		s1.SetContract(addr, meta1)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		tombstoneReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		w, _ := New(r1, db)
		w.SetTransactionVersionedValueReader(tombstoneReader, 2)
		snap := w.Snapshot()
		w.CreateAccount(addr, corepb.AccountType_Normal)
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap)

		if _, dirty := w.dirtyObjects[addr]; dirty {
			t.Fatal("reverted CreateAccount left addr in dirtyObjects")
		}
		if _, dirtyMeta := w.dirtyContractMeta[addr]; dirtyMeta {
			t.Fatal("reverted CreateAccount left addr in dirtyContractMeta")
		}
		if typ, ok := w.GetAccountType(addr); !ok || typ != corepb.AccountType_Contract {
			t.Fatalf("restored type=(%v,%v), want Contract", typ, ok)
		}
		if bal := w.GetBalance(addr); bal != 500 {
			t.Fatalf("restored balance=%d, want 500", bal)
		}
		if gotH := w.GetCodeHash(addr); gotH != hash1 {
			t.Fatalf("restored codeHash=%x, want %x", gotH, hash1)
		}
		if gotC := w.GetCode(addr); !bytes.Equal(gotC, code1) {
			t.Fatalf("restored code=%x, want %x", gotC, code1)
		}
		if gotM := w.GetContract(addr); gotM == nil || gotM.Name != "DurableContract" {
			t.Fatalf("restored contractMeta=%v, want DurableContract", gotM)
		}
		if gen := w.getStateObject(addr).accountKVGeneration; gen != 0 {
			t.Fatalf("restored generation=%d, want 0", gen)
		}
		r2, err := w.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if r2 != r1 {
			t.Fatalf("commit after rolled-back CreateAccount changed root: got %s want %s", r2.Hex(), r1.Hex())
		}
	})

	t.Run("non_reverted_create_over_tombstone_emits_durable_before_image_and_unwinds", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.AddBalance(addr, 500)
		s1.SetCode(addr, code1)
		s1.SetContract(addr, meta1)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		tombstoneReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(tombstoneReader, 2)
		s2.CreateAccount(addr, corepb.AccountType_Normal)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		// R8-P3-02: Reopen immediately after forward commit BEFORE unwind to
		// verify the replacement Normal account is isolated from durable gen-0
		// metadata, code, and balance.
		fwdReopen, err := New(r2, db)
		if err != nil {
			t.Fatal(err)
		}
		if typ, ok := fwdReopen.GetAccountType(addr); !ok || typ != corepb.AccountType_Normal {
			t.Fatalf("forward reopen type=(%v,%v), want (Normal,true)", typ, ok)
		}
		if gotBal := fwdReopen.GetBalance(addr); gotBal != 0 {
			t.Fatalf("forward reopen balance=%d, want 0", gotBal)
		}
		if gotHash := fwdReopen.GetCodeHash(addr); gotHash != emptyCodeHash || len(fwdReopen.GetCode(addr)) != 0 {
			t.Fatalf("forward reopen codeHash=%x len=%d, want emptyCodeHash / 0", gotHash, len(fwdReopen.GetCode(addr)))
		}
		if gotMeta := fwdReopen.GetContract(addr); gotMeta != nil {
			t.Fatalf("forward reopen leaked durable gen-0 contract metadata: %v", gotMeta.Name)
		}
		if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 1 {
			t.Fatalf("forward reopen KVGeneration=(%d,%v,%v), want (1,true,nil)", gen, exists, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		reopened, _ := New(r1, db)
		if reopened.GetBalance(addr) != 500 || reopened.GetCodeHash(addr) != hash1 || reopened.GetContract(addr).Name != "DurableContract" {
			t.Fatal("unwind failed to restore full durable contract")
		}
	})
}

// Round-8 R7-P2-04: Restored and unbound material local KV/storage writes on an
// absent durable account must persist a canonical owning account envelope on
// direct Commit (without Copy()) so reopened public APIs observe both values
// and temporal history unwinds cleanly.
func TestRound8_R7P204_RestoredAndUnboundLocalKVStorageCommitWithPersistentOwner(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot := tcommon.Hash{31: 0x0a}
	vLocal := tcommon.Hash{31: 0x55}

	for _, tc := range []struct {
		name             string
		withDeleteRevert bool
		withDurableGen1  bool
	}{
		{"restored_after_unbind_revert_fresh", true, false},
		{"restored_after_unbind_revert_durable_gen1", true, true},
		{"unbound_direct_live_KV_storage_fresh", false, false},
		{"unbound_direct_live_KV_storage_durable_gen1", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0xc8)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(testAddr(0x01), corepb.AccountType_Normal)
			if tc.withDurableGen1 {
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				if err := s1.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				s1.DeleteAccount(addr)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
				},
			}

			w, _ := New(r1, db)
			w.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := w.DomainChangeJournalMark()
			w.SetTransactionVersionedValueReader(reader, 2)
			if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			w.SetState(addr, slot, vLocal)
			if tc.withDeleteRevert {
				snap := w.Snapshot()
				if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
					t.Fatal(err)
				}
				w.SetState(addr, slot, tcommon.Hash{})
				w.SetTransactionVersionedValueReader(nil, 0)
				if w.AccountExists(addr) {
					t.Fatal("expected tombstone-only eviction on unbind")
				}
				w.RevertToSnapshot(snap)
			} else {
				w.SetTransactionVersionedValueReader(nil, 0)
			}
			// Explicitly assert original dirtyObjects (no Copy()!).
			if _, ok := w.dirtyObjects[addr]; !ok {
				t.Fatal("addr missing from original w.dirtyObjects")
			}
			w.FinalizeTransaction()
			if err := w.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			// Direct Commit on original w (NO Copy()).
			r2, _, err := w.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}

			// Reopen fresh Database/StateDB and verify BOTH values through public APIs!
			dbReopen := NewDatabase(disk)
			t.Cleanup(func() { _ = dbReopen.Close() })
			reopened, _ := New(r2, dbReopen)
			if !reopened.AccountExists(addr) {
				t.Fatal("reopened AccountExists=false; owner envelope was not persisted!")
			}
			if val, ok, err := reopened.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
				t.Fatalf("reopened GetAccountKV=(%q,%v,%v), want (V,true,nil)", val, ok, err)
			}
			if got := reopened.GetState(addr, slot); got != vLocal {
				t.Fatalf("reopened GetState=%x, want %x", got, vLocal)
			}
			if tc.withDurableGen1 {
				if g, ok, _ := rawdb.ReadStateKVGeneration(disk, addr); !ok || g != 2 {
					t.Fatalf("reopened durable KVGeneration=(%d,%v), want (2,true)", g, ok)
				}
			}

			// Unwind back to block 1 must remove the owner envelope AND KV/storage!
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
			if _, ok, _ := rawdb.ReadStateAccountLatest(disk, addr); ok {
				t.Fatal("unwound AccountLatest still exists, want absent")
			}
		})
	}

	t.Run("durable_gen1_full_rollback_to_snap0_evicts_phantom_owner", func(t *testing.T) {
		addr := testAddr(0xc0)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s1.DeleteAccount(addr)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}

		w, _ := New(r1, db)
		w.SetTransactionVersionedValueReader(reader, 2)
		snap0 := w.Snapshot()
		if err := w.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		snap1 := w.Snapshot()
		if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
			t.Fatal(err)
		}
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap1)
		if val, ok, err := w.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("after snap1 revert GetAccountKV=(%q,%v,%v), want V", val, ok, err)
		}
		w.RevertToSnapshot(snap0)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists=true after rolling back all writes to snap0 on deleted durable gen=1 account")
		}
	})
}

// Round-8 R7-P2-05: KV-only, storage-only, and combined direct rebinds (with
// and without intervening reads) plus rollback leaving tombstone-only state
// must all evict cleanly on unbind with no phantom AccountExists==true.
func TestRound8_R7P205_KVOnlyDirectRebindNoReadAndRollbackTombstoneEviction(t *testing.T) {
	slot := tcommon.Hash{31: 0x09}
	vSpec := tcommon.Hash{31: 0x77}

	for _, mode := range []string{"kv_only", "storage_only", "combined"} {
		for _, readBetween := range []bool{false, true} {
			name := mode + "_no_read"
			if readBetween {
				name = mode + "_with_read"
			}
			t.Run(name, func(t *testing.T) {
				addr := testAddr(0xc9)
				s := newTestStateDB(t)
				root, err := s.Commit()
				if err != nil {
					t.Fatal(err)
				}
				acc := types.NewAccount(addr, corepb.AccountType_Contract)
				coreBytes, _ := acc.MarshalStorageCoreV4(addr)
				env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
				makeReader := func() testTransactionVersionedReader {
					return testTransactionVersionedReader{
						{Kind: TransactionAccessAccount, Address: addr}: {
							{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
						},
						{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "q"}: {
							{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("live")}},
						},
						{Kind: TransactionAccessStorage, Address: addr, StorageKey: slot}: {
							{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: vSpec[:]}},
						},
					}
				}

				w, _ := New(root, s.db)
				w.SetTransactionVersionedValueReader(makeReader(), 2)
				if mode == "kv_only" || mode == "combined" {
					if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "storage_only" || mode == "combined" {
					w.SetState(addr, slot, tcommon.Hash{})
				}
				w.SetTransactionVersionedValueReader(makeReader(), 3)
				if readBetween {
					if mode == "kv_only" || mode == "combined" {
						if _, ok, err := w.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil || ok {
							t.Fatalf("expected deleted KV under reader2: ok=%v err=%v", ok, err)
						}
					}
					if mode == "storage_only" || mode == "combined" {
						if got := w.GetState(addr, slot); got != (tcommon.Hash{}) {
							t.Fatalf("expected zero storage under reader2: got=%x", got)
						}
					}
				}
				w.SetTransactionVersionedValueReader(nil, 0)
				if w.AccountExists(addr) {
					t.Fatalf("%s left phantom AccountExists=true after unbind", name)
				}
			})
		}
	}

	t.Run("rollback_leaving_tombstone_only_evicts_absent_durable_account", func(t *testing.T) {
		addr := testAddr(0xca)
		s := newTestStateDB(t)
		root, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("live")}},
			},
		}
		w, _ := New(root, s.db)
		w.SetTransactionVersionedValueReader(reader, 2)
		if err := w.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("q")); err != nil {
			t.Fatal(err)
		}
		snap := w.Snapshot()
		w.AddBalance(addr, 500)
		w.SetTransactionVersionedValueReader(nil, 0)
		w.RevertToSnapshot(snap)
		if w.AccountExists(addr) {
			t.Fatal("AccountExists=true after reverting AddBalance leaving only KV tombstone on absent durable account")
		}
	})
}

// Round-8 R7-P2-07: Code-only local account history across rebind on an absent
// durable account must preserve Tx1's local H1 envelope as Tx2's before-image.
func TestRound8_R7P207_CodeOnlyLocalAccountHistoryAcrossRebind(t *testing.T) {
	addr := testAddr(0xcb)
	code1 := []byte{0x60, 0x01, 0x00}
	code2 := []byte{0x60, 0x02, 0x00}
	hash1 := tcommon.Keccak256(code1)
	hash2 := tcommon.Keccak256(code2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(testAddr(0x01), corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	accSpec := types.NewAccount(addr, corepb.AccountType_Contract)
	accSpec.SetBalance(999)
	coreSpec, _ := accSpec.MarshalStorageCoreV4(addr)
	envSpec := appendStateAccountV2Fields(nil, StateAccountVersion, coreSpec, EmptyKVRoot, 0, tcommon.Hash{})
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envSpec}},
		},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1 (txNum 2): Bind -> SetCode(C1) -> Unbind -> Flush -> emits absent -> (bal=0, H1).
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(reader, 2)
	s2.SetCode(addr, code1)
	s2.SetTransactionVersionedValueReader(nil, 0)
	if err := s2.FlushDomainChangesSince(mTx2, 2); err != nil {
		t.Fatal(err)
	}

	// Tx2 (txNum 3): Rebind -> SetCode(C2) -> Unbind -> Flush -> MUST emit (bal=0, H1) -> (bal=0, H2)!
	mTx3 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(reader, 3)
	s2.SetCode(addr, code2)
	s2.SetTransactionVersionedValueReader(nil, 0)
	ch3, err := s2.collectDomainChangesSince(mTx3, 3)
	if err != nil {
		t.Fatal(err)
	}
	sawH1ToH2 := false
	for _, ch := range ch3 {
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
			if !ch.PrevExists || !ch.NextExists {
				t.Fatalf("Tx2 AccountLatest PrevExists=%v NextExists=%v, want true->true (H1->H2)", ch.PrevExists, ch.NextExists)
			}
			prevFields, err := splitStateAccountV3(ch.Prev)
			if err != nil {
				t.Fatal(err)
			}
			nextFields, err := splitStateAccountV3(ch.Next)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(prevFields.codeHash, hash1[:]) || !bytes.Equal(nextFields.codeHash, hash2[:]) {
				t.Fatalf("Tx2 codeHash=%x->%x, want H1->H2", prevFields.codeHash, nextFields.codeHash)
			}
			sawH1ToH2 = true
		}
	}
	if !sawH1ToH2 {
		t.Fatalf("Tx2 missing AccountLatest H1->H2 change: %+v", ch3)
	}
	if err := s2.FlushDomainChangesSince(mTx3, 3); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Historical read as of Tx1 (txNum 2) must observe H1 with balance 0!
	hist := NewPersistentHistoryReader(disk, nil, 2)
	accRawAt2, okAt2, err := hist.readStateAccountLatestAsOfTxNum(addr, 2, 3)
	if err != nil || !okAt2 {
		t.Fatalf("AsOf(tx2) AccountLatest=(%v,%v), want present", okAt2, err)
	}
	fAt2, err := splitStateAccountV3(accRawAt2)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(fAt2.codeHash, hash1[:]) {
		t.Fatalf("AsOf(tx2) codeHash=%x, want H1=%x", fAt2.codeHash, hash1)
	}
	accAt2, err := types.UnmarshalAccountStorageCoreV4(fAt2.accountProto, addr)
	if err != nil || accAt2.Balance() != 0 {
		t.Fatalf("AsOf(tx2) balance=%d err=%v, want 0 (999 leaked!)", accAt2.Balance(), err)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-8 R7-P2-08: Injected durable opt(K) read errors during unbind or
// deferred reconciliation must propagate through history publication with zero
// published partial changes, unadvanced journalMark, and retained
// needStorageOptReconcile.
func TestRound8_R7P208_ReconciliationReadErrorBlocksIncompleteHistoryPublication(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, mode := range []string{"unbind_read_error", "deferred_flush_read_error"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xcc)
			slot := tcommon.Hash{31: 0x0c}
			vA := tcommon.Hash{31: 0x11}
			vX := tcommon.Hash{31: 0x22}
			vC := tcommon.Hash{31: 0x33}
			meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x47}, 32), Version: 1}

			baseDisk := ethrawdb.NewMemoryDatabase()
			var armed atomic.Bool
			injectErr := errors.New("injected durable opt(K) read error")
			faultDisk := &failOnKeyGetDB{Database: baseDisk, armed: &armed, err: injectErr}
			db := NewDatabase(faultDisk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(faultDisk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			legKey := s1.LegacyTVMStorageRowKey(addr, slot)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
			faultDisk.failKey = optKey
			if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, legKey[:], vA[:]); err != nil {
				t.Fatal(err)
			}
			if err := s1.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vX[:]); err != nil {
				t.Fatal(err)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractStorage, LogicalKey: string(optKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(faultDisk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(reader, 2)
			s2.SetState(addr, slot, vC)
			if mode == "unbind_read_error" {
				armed.Store(true)
				s2.SetTransactionVersionedValueReader(nil, 0)
				armed.Store(false)
			} else {
				snap := s2.Snapshot()
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				s2.SetTransactionVersionedValueReader(nil, 0)
				s2.RevertToSnapshot(snap)
				armed.Store(true)
			}
			spy := &spyDomainChangePublisher{}
			err = s2.publishDomainChangesSince(spy, m2, 2)
			armed.Store(false)
			if !errors.Is(err, injectErr) {
				t.Fatalf("%s expected injected opt-read error %v, got %v", mode, injectErr, err)
			}
			if !errors.Is(s2.Error(), injectErr) {
				t.Fatalf("%s expected sticky s2.Error() wrapping %v, got %v", mode, injectErr, s2.Error())
			}
			if faultDisk.hits.Load() == 0 {
				t.Fatalf("%s expected injected optKey fault hit, got 0", mode)
			}
			if spy.calls != 0 {
				t.Fatalf("%s published partial history despite reconciliation error: calls=%d", mode, spy.calls)
			}
			if s2.changeSet.journalMark != m2 {
				t.Fatalf("%s advanced journalMark from %d to %d on error", mode, m2, s2.changeSet.journalMark)
			}
			if !s2.needStorageOptReconcile {
				t.Fatalf("%s cleared needStorageOptReconcile despite error", mode)
			}
		})
	}
}

// Round-8 R7-P3-01 (tightened for R8-P3-02): Verify O(1) per-slot deletion and
// single post-loop scan counts across unrelated KV, single-slot storage,
// ContractStorage, and ContractMetadata invalidation with checked entries
// seeded on A, B, and C.
func TestRound8_R7P301_RollbackStorageCheckedInvalidationNonQuadratic(t *testing.T) {
	addrA := testAddr(0xcd)
	addrB := testAddr(0xce)
	addrC := testAddr(0xcf)
	s := newTestStateDB(t)
	s.CreateAccount(addrA, corepb.AccountType_Contract)
	s.CreateAccount(addrB, corepb.AccountType_Contract)
	s.CreateAccount(addrC, corepb.AccountType_Contract)
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	const numSlots = 400
	w, _ := New(root, s.db)
	w.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 2)
	for i := 0; i < numSlots; i++ {
		var slot tcommon.Hash
		binary.BigEndian.PutUint32(slot[28:], uint32(i+1))
		_ = w.GetState(addrA, slot)
		_ = w.GetState(addrB, slot)
		_ = w.GetState(addrC, slot)
	}
	if len(w.transactionVersionedStorageChecked) != numSlots*3 {
		t.Fatalf("expected %d storageChecked entries, got %d", numSlots*3, len(w.transactionVersionedStorageChecked))
	}

	// 1. Revert 400 unrelated AccountResourceAux KV mutations on B -> ZERO full scans & ZERO visits!
	w.versionedStorageCheckedFullScans = 0
	w.versionedStorageCheckedVisits = 0
	snap := w.Snapshot()
	for i := 0; i < numSlots; i++ {
		var key [4]byte
		binary.BigEndian.PutUint32(key[:], uint32(i))
		if err := w.SetAccountKV(addrB, kvdomains.AccountResourceAux, key[:], []byte{1}); err != nil {
			t.Fatal(err)
		}
	}
	w.RevertToSnapshot(snap)
	if w.versionedStorageCheckedFullScans != 0 || w.versionedStorageCheckedVisits != 0 {
		t.Fatalf("unrelated KV revert scanned storageChecked: scans=%d visits=%d, want 0/0", w.versionedStorageCheckedFullScans, w.versionedStorageCheckedVisits)
	}
	if len(w.transactionVersionedStorageChecked) != numSlots*3 {
		t.Fatalf("unrelated KV revert evicted storageChecked entries: got %d want %d", len(w.transactionVersionedStorageChecked), numSlots*3)
	}

	// 2. Revert 100 individual *storageChange mutations on B -> O(1) per-slot deletes, ZERO full scans!
	w.versionedStorageCheckedFullScans = 0
	w.versionedStorageCheckedVisits = 0
	snapSlots := w.Snapshot()
	for i := 0; i < 100; i++ {
		var slot tcommon.Hash
		binary.BigEndian.PutUint32(slot[28:], uint32(i+1))
		w.SetState(addrB, slot, tcommon.Hash{31: byte(i + 1)})
	}
	w.RevertToSnapshot(snapSlots)
	if w.versionedStorageCheckedFullScans != 0 || w.versionedStorageCheckedVisits != 0 {
		t.Fatalf("single-slot storage revert triggered full scan: scans=%d visits=%d, want 0/0", w.versionedStorageCheckedFullScans, w.versionedStorageCheckedVisits)
	}
	if len(w.transactionVersionedStorageChecked) != numSlots*3-100 {
		t.Fatalf("after 100 slot reverts on B: storageChecked=%d, want %d", len(w.transactionVersionedStorageChecked), numSlots*3-100)
	}

	// 3. Revert 50 ContractMetadata + ContractStorage mutations on A -> EXACTLY ONE post-loop scan (not 50!)
	// clearing ONLY A while preserving B's 300 remaining and C's 400 entries.
	w.versionedStorageCheckedFullScans = 0
	w.versionedStorageCheckedVisits = 0
	snap2 := w.Snapshot()
	for i := 0; i < 25; i++ {
		meta := &contractpb.SmartContract{ContractAddress: addrA.Bytes(), Name: fmt.Sprintf("M%d", i), TrxHash: bytes.Repeat([]byte{byte(i + 1)}, 32), Version: 1}
		w.SetContract(addrA, meta)
		legKey := w.LegacyTVMStorageRowKey(addrA, tcommon.Hash{31: byte(i + 1)})
		if err := w.SetAccountKV(addrA, kvdomains.ContractStorage, legKey[:], tcommon.Hash{31: 9}.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	w.RevertToSnapshot(snap2)
	if w.versionedStorageCheckedFullScans != 1 {
		t.Fatalf("50 metadata/storage reverts triggered %d full scans, want exactly 1", w.versionedStorageCheckedFullScans)
	}
	if w.versionedStorageCheckedVisits != uint64(numSlots*3-100) {
		t.Fatalf("single post-loop scan visited %d entries, want %d", w.versionedStorageCheckedVisits, numSlots*3-100)
	}
	if len(w.transactionVersionedStorageChecked) != numSlots*2-100 {
		t.Fatalf("after metadata/storage revert on A: storageChecked=%d, want %d (B+C only)", len(w.transactionVersionedStorageChecked), numSlots*2-100)
	}
	for k := range w.transactionVersionedStorageChecked {
		if k.address == addrA {
			t.Fatalf("expected addrA cleared from storageChecked, found %+v", k)
		}
	}

	// 4. Metadata-only invalidation (25 SetContract calls on C with ZERO
	// ContractStorage writes) -> EXACTLY ONE post-loop scan clearing ONLY C
	// while preserving B's 300 remaining entries.
	w.versionedStorageCheckedFullScans = 0
	w.versionedStorageCheckedVisits = 0
	beforeMetaOnly := len(w.transactionVersionedStorageChecked)
	snapMeta := w.Snapshot()
	for i := 0; i < 25; i++ {
		meta := &contractpb.SmartContract{ContractAddress: addrC.Bytes(), Name: fmt.Sprintf("MetaOnly%d", i), TrxHash: bytes.Repeat([]byte{byte(i + 41)}, 32), Version: 1}
		w.SetContract(addrC, meta)
	}
	w.RevertToSnapshot(snapMeta)
	if w.versionedStorageCheckedFullScans != 1 {
		t.Fatalf("25 metadata-only reverts triggered %d full scans, want exactly 1", w.versionedStorageCheckedFullScans)
	}
	if w.versionedStorageCheckedVisits != uint64(beforeMetaOnly) {
		t.Fatalf("metadata-only scan visited %d entries, want %d", w.versionedStorageCheckedVisits, beforeMetaOnly)
	}
	if len(w.transactionVersionedStorageChecked) != numSlots-100 {
		t.Fatalf("after metadata-only revert on C: storageChecked=%d, want %d (B only)", len(w.transactionVersionedStorageChecked), numSlots-100)
	}
	for k := range w.transactionVersionedStorageChecked {
		if k.address != addrB {
			t.Fatalf("expected only addrB surviving in storageChecked, found %+v", k)
		}
	}
}

// Round-9 R8-P1-01: On an ordinary non-versioned block where a durable-absent
// account has durable KVGeneration=1, Tx1 CreateAccount+SetAccountKV(Q,V) emits
// 1->2 once, and Tx2 writing unrelated R must NOT emit a second 1->2 bump.
func TestRound9_R8P101_NonVersionedRecreateThenLaterKVWritePublishesGenerationOnce(t *testing.T) {
	addr := testAddr(0xd0)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: create gen-0, reset to gen-1, write Q=old at gen-1.
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	if err := s1.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("old-gen1")); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Block 2: delete account (durable envelope absent, durable KVGeneration=1).
	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.DeleteAccount(addr)
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}

	// Block 3 (ordinary non-versioned): Tx1 recreates + writes Q=V; Tx2 writes R=W.
	s3, err := New(r2, db)
	if err != nil {
		t.Fatal(err)
	}
	s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 4)

	mTx1 := s3.DomainChangeJournalMark()
	s3.CreateAccount(addr, corepb.AccountType_Normal)
	if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	chTx1, err := s3.collectDomainChangesSince(mTx1, 3)
	if err != nil {
		t.Fatal(err)
	}
	genTx1 := 0
	for _, ch := range chTx1 {
		if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
			genTx1++
			prevGen, err := rawdb.DecodeStateKVGenerationValue(ch.Prev)
			if err != nil || !ch.PrevExists || prevGen != 1 {
				t.Fatalf("Tx1 gen prev=(%d,%v,%v), want (1,true,nil)", prevGen, ch.PrevExists, err)
			}
			nextGen, err := rawdb.DecodeStateKVGenerationValue(ch.Next)
			if err != nil || !ch.NextExists || nextGen != 2 {
				t.Fatalf("Tx1 gen next=(%d,%v,%v), want (2,true,nil)", nextGen, ch.NextExists, err)
			}
		}
	}
	if genTx1 != 1 {
		t.Fatalf("Tx1 expected 1 KVGeneration change, got %d", genTx1)
	}
	if err := s3.FlushDomainChangesSince(mTx1, 3); err != nil {
		t.Fatal(err)
	}

	mTx2 := s3.DomainChangeJournalMark()
	if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	chTx2, err := s3.collectDomainChangesSince(mTx2, 4)
	if err != nil {
		t.Fatal(err)
	}
	for _, ch := range chTx2 {
		if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
			t.Fatalf("Tx2 emitted duplicate KVGeneration change: %+v", ch)
		}
	}
	if err := s3.FlushDomainChangesSince(mTx2, 4); err != nil {
		t.Fatal(err)
	}
	r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
	}

	// Historical AsOf(tx1=3) must see gen 2 (Q=V, R=absent), NOT gen 1 (old-gen1).
	if gotQ, ok, err := rawdb.ReadStateAccountKVAsOfTxNum(disk, addr, kvdomains.AccountResourceAux, []byte("Q"), 3, 4); err != nil || !ok || !bytes.Equal(gotQ, []byte("V")) {
		t.Fatalf("AsOf(Tx1) Q=(%q,%v,%v), want (V,true,nil)", gotQ, ok, err)
	}
	if gotR, ok, err := rawdb.ReadStateAccountKVAsOfTxNum(disk, addr, kvdomains.AccountResourceAux, []byte("R"), 3, 4); err != nil || ok {
		t.Fatalf("AsOf(Tx1) R=(%q,%v,%v), want absent", gotR, ok, err)
	}
	if gotR, ok, err := rawdb.ReadStateAccountKVAsOfTxNum(disk, addr, kvdomains.AccountResourceAux, []byte("R"), 4, 4); err != nil || !ok || !bytes.Equal(gotR, []byte("W")) {
		t.Fatalf("AsOf(Tx2) R=(%q,%v,%v), want (W,true,nil)", gotR, ok, err)
	}
	u2, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		r2,
	)
	if err != nil || u2 != r2 {
		t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
	}
}

// Round-9 R8-P1-02: Unflushed V0 alias counterexamples A (later new alias K3
// displacing entry winner K2) and B (lower cleared alias K1 contaminating K2),
// tested in both small-list and spilled-map modes with parent unwind.
func TestRound9_R8P102_UnflushedV0AliasCounterexamplesAAndB(t *testing.T) {
	addr := testAddr(0xd1)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot1 := tcommon.Hash{0: 0x01, 31: 0x61}
	slot2 := tcommon.Hash{0: 0x02, 31: 0x61}
	slot3 := tcommon.Hash{0: 0x03, 31: 0x61}
	meta := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		TrxHash:         bytes.Repeat([]byte{0x41}, 32),
		Version:         0,
	}
	vL := tcommon.Hash{31: 0x10}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}
	vD := tcommon.Hash{31: 0xdd}
	vX := tcommon.Hash{31: 0xee}
	vY := tcommon.Hash{31: 0xff}

	for _, spill := range []bool{false, true} {
		spillName := "small_list"
		if spill {
			spillName = "spilled_map"
		}
		for _, mode := range []string{"counterexample_A", "counterexample_B"} {
			t.Run(mode+"_"+spillName, func(t *testing.T) {
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetContract(addr, meta)
				rowP := s1.LegacyTVMStorageRowKey(addr, slot1)
				if s1.LegacyTVMStorageRowKey(addr, slot2) != rowP || s1.LegacyTVMStorageRowKey(addr, slot3) != rowP {
					t.Fatal("expected K1, K2, K3 to share V0 physical row P")
				}
				addrHash, _, _ := s1.resolveStorageLayout(addr)
				optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot1)
				optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot2)
				s1.SetState(addr, slot1, vL)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
				mTx1 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slot1, vA)
				s2.SetState(addr, slot2, vB)
				s2.SetState(addr, slot2, vL)
				s2.FinalizeTransaction()
				// Capture Tx1 changes WITHOUT calling finishDomainChangeFlush
				// so flushedPhysicalKV stays empty for the unflushed Tx2 check,
				// while still allowing direct publication of Tx1 + Tx2 changes.
				ch1, err := s2.collectDomainChangesSince(mTx1, 2)
				if err != nil {
					t.Fatal(err)
				}
				if len(s2.changeSet.flushedPhysicalKV) != 0 {
					t.Fatalf("expected empty flushedPhysicalKV before Tx2, got %d", len(s2.changeSet.flushedPhysicalKV))
				}

				mTx2 := s2.DomainChangeJournalMark()
				if spill {
					for i := 0; i < smallDomainChangeTouchThreshold+4; i++ {
						if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("pad-%02d", i)), []byte{byte(i + 1)}); err != nil {
							t.Fatal(err)
						}
					}
				}
				switch mode {
				case "counterexample_A":
					s2.SetState(addr, slot2, vC)
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vX[:]); err != nil {
						t.Fatal(err)
					}
					s2.SetState(addr, slot3, vD)
				case "counterexample_B":
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, vX[:]); err != nil {
						t.Fatal(err)
					}
					s2.SetState(addr, slot2, vC)
					if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, vY[:]); err != nil {
						t.Fatal(err)
					}
				}
				s2.FinalizeTransaction()

				ch2, err := s2.collectDomainChangesSince(mTx2, 3)
				if err != nil {
					t.Fatal(err)
				}
				sawP := false
				for _, ch := range ch2 {
					if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
						sawP = true
						if mode == "counterexample_A" {
							if !ch.PrevExists || !bytes.Equal(ch.Prev, vL[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vD[:]) {
								t.Fatalf("counterexample A P=%x->%x, want L->D (%x->%x)", ch.Prev, ch.Next, vL, vD)
							}
						} else {
							t.Fatalf("counterexample B emitted spurious P change %x->%x on net-zero row", ch.Prev, ch.Next)
						}
					}
				}
				if mode == "counterexample_A" && !sawP {
					t.Fatal("counterexample A missing expected P L->D change")
				}

				// Publish the independently collected Tx1 and Tx2 changes directly
				// (not collapsed under mTx1) and verify per-tx AsOf, MuHash, and unwind.
				pub := defaultStateDomainChangeRunner(disk)
				if err := pub.PublishStateDomainChanges(ch1); err != nil {
					t.Fatal(err)
				}
				if err := pub.PublishStateDomainChanges(ch2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("AsOf(Tx1) P=(%x,%v,%v), want L=%x", got, ok, err, vL)
				}
				wantTx2P := vL
				if mode == "counterexample_A" {
					wantTx2P = vD
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, wantTx2P[:]) {
					t.Fatalf("AsOf(Tx2) P=(%x,%v,%v), want %x", got, ok, err, wantTx2P)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
				}
				if got, ok, _ := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowP[:]); !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("post-unwind P=(%x,%v), want L=%x", got, ok, vL)
				}
			})
		}
	}
}

// Round-9 R8-P1-03: Non-reverted CreateAccount over speculative absence must
// allocate a fresh generation past a populated durable gen-0 incarnation (with
// no separate KVGeneration row), isolating metadata/ABI/storage and preserving
// incremental MuHash + unwind parity (and partial/full rollback semantics).
func TestRound9_R8P103_NonRevertedCreateOverTombstoneIsolatesPopulatedDurableGen0(t *testing.T) {
	addr := testAddr(0xd2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotP := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	code1 := []byte{0x60, 0x00, 0x60, 0x00, 0xf3}
	meta1 := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		Name:            "Gen0Contract",
		Version:         0, // unsalted V0
	}
	abi1 := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "foo"}},
	}

	setupGen0 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetCode(addr, code1)
		s1.SetContract(addr, meta1)
		if err := s1.WriteContractABI(addr, abi1); err != nil {
			t.Fatal(err)
		}
		s1.SetState(addr, slotP, vA)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || exists {
			t.Fatalf("expected no separate gen-0 KVGeneration row, got exists=%v err=%v", exists, err)
		}
		return disk, db, r1
	}

	tombstoneReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}

	for _, mode := range []string{
		"normal_only",
		"unsalted_v0_write",
		"revert_to_snap1_keeps_gen1",
		"nested_reset_rollback",
		"nested_reset_rollback_then_write_P_B",
		"nested_delete_rollback",
		"nested_delete_rollback_then_write_P_B",
	} {
		t.Run(mode, func(t *testing.T) {
			disk, db, r1 := setupGen0(t)
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(tombstoneReader, 2)
			s2.CreateAccount(addr, corepb.AccountType_Normal)
			snap1 := -1
			switch mode {
			case "revert_to_snap1_keeps_gen1":
				snap1 = s2.Snapshot()
				s2.SetState(addr, slotP, vB)
			case "unsalted_v0_write":
				s2.SetState(addr, slotP, vB)
			case "nested_reset_rollback", "nested_reset_rollback_then_write_P_B":
				snap1 = s2.Snapshot()
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			case "nested_delete_rollback", "nested_delete_rollback_then_write_P_B":
				snap1 = s2.Snapshot()
				s2.DeleteAccount(addr)
			}
			s2.SetTransactionVersionedValueReader(nil, 0)
			if snap1 >= 0 {
				s2.RevertToSnapshot(snap1)
			}
			if mode == "nested_reset_rollback_then_write_P_B" || mode == "nested_delete_rollback_then_write_P_B" {
				s2.SetState(addr, slotP, vB)
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("%s MuHash=%s err=%v want=%s", mode, rebuilt.Hex(), err, r2.Hex())
			}

			// Reopen immediately AFTER forward commit and BEFORE unwind.
			fwd, _ := New(r2, db)
			if typ, ok := fwd.GetAccountType(addr); !ok || typ != corepb.AccountType_Normal {
				t.Fatalf("%s forward type=(%v,%v), want (Normal,true)", mode, typ, ok)
			}
			if gotMeta := fwd.GetContract(addr); gotMeta != nil {
				t.Fatalf("%s forward leaked gen-0 metadata: %v", mode, gotMeta.Name)
			}
			if gotABI := fwd.ReadContractABI(addr); gotABI != nil {
				t.Fatalf("%s forward leaked gen-0 ABI: %v", mode, gotABI)
			}
			if gotCode := fwd.GetCode(addr); len(gotCode) != 0 {
				t.Fatalf("%s forward leaked gen-0 code: %x", mode, gotCode)
			}
			wantSlot := tcommon.Hash{}
			if mode == "unsalted_v0_write" || mode == "nested_reset_rollback_then_write_P_B" || mode == "nested_delete_rollback_then_write_P_B" {
				wantSlot = vB
			}
			if gotSlot := fwd.GetState(addr, slotP); gotSlot != wantSlot {
				t.Fatalf("%s forward GetState(P)=%x, want %x", mode, gotSlot, wantSlot)
			}
			if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 1 {
				t.Fatalf("%s forward KVGeneration=(%d,%v,%v), want (1,true,nil)", mode, gen, exists, err)
			}

			// Unwind back to block 1 and verify full gen-0 contract restoration.
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("%s unwind=(%s,%v), want %s", mode, u1.Hex(), err, r1.Hex())
			}
			if _, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || exists {
				t.Fatalf("%s post-unwind KVGeneration exists=%v err=%v, want false", mode, exists, err)
			}
			back, _ := New(r1, db)
			if gotMeta := back.GetContract(addr); gotMeta == nil || gotMeta.Name != "Gen0Contract" {
				t.Fatalf("%s post-unwind metadata=%v, want Gen0Contract", mode, gotMeta)
			}
			if gotABI := back.ReadContractABI(addr); gotABI == nil || len(gotABI.Entrys) != 1 {
				t.Fatalf("%s post-unwind ABI=%v, want 1 entry", mode, gotABI)
			}
			if gotSlot := back.GetState(addr, slotP); gotSlot != vA {
				t.Fatalf("%s post-unwind GetState(P)=%x, want A=%x", mode, gotSlot, vA)
			}
		})
	}
}

// Round-9 R8-P1-04: Speculative no-op SetContract(M) on durable-absent must
// stage ContractMetadata history + synthetic owner on unbind; SetContract(nil)
// on durable-absent must NOT create a phantom owner; SetContract(nil) against
// speculative absence on a durable contract must emit ContractMetadata deletion.
func TestRound9_R8P104_MetadataOnlySyntheticOwnerAndNilSetContract(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	for _, withDurableGen1 := range []bool{false, true} {
		name := "durable_absent_fresh_gen0"
		if withDurableGen1 {
			name = "durable_absent_deleted_gen1"
		}
		t.Run("SetContract_M_speculative_noop_"+name, func(t *testing.T) {
			addr := testAddr(0xd3)
			metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "SpecMetaM", TrxHash: bytes.Repeat([]byte{0x52}, 32), Version: 1}
			metaMBytes, err := statecodec.Marshal(metaM)
			if err != nil {
				t.Fatal(err)
			}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			if withDurableGen1 {
				s1.CreateAccount(addr, corepb.AccountType_Normal)
				if err := s1.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			} else {
				s1.CreateAccount(testAddr(0xde), corepb.AccountType_Normal)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}
			parentRoot := r1
			parentHash := b1Hash
			parentBlock := uint64(1)
			parentTx := uint64(1)
			if withDurableGen1 {
				sDel, _ := New(r1, db)
				sDel.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				mDel := sDel.DomainChangeJournalMark()
				sDel.DeleteAccount(addr)
				if err := sDel.FlushDomainChangesSince(mDel, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := sDel.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				parentRoot = r2
				parentHash = b2Hash
				parentBlock = 2
				parentTx = 2
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
				},
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaMBytes}},
				},
			}

			blkNum := parentBlock + 1
			blkHash := b3Hash
			txNum := parentTx + 1
			s2, _ := New(parentRoot, db)
			s2.BeginDomainChangeJournalCapture(disk, blkNum, blkHash, txNum, txNum)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(reader, 2)
			s2.SetContract(addr, metaM)
			s2.SetTransactionVersionedValueReader(nil, 0)
			if err := s2.FlushDomainChangesSince(m2, txNum); err != nil {
				t.Fatal(err)
			}
			rFinal, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: blkNum, BlockHash: blkHash, ParentHash: parentHash, CommitmentTxNum: txNum})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != rFinal {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, rFinal.Hex())
			}
			fwd, _ := New(rFinal, db)
			if !fwd.AccountExists(addr) {
				t.Fatal("expected committed synthetic owner envelope for SetContract(M)")
			}
			if gotMeta := fwd.GetContract(addr); gotMeta == nil || gotMeta.Name != "SpecMetaM" {
				t.Fatalf("forward GetContract=%v, want SpecMetaM", gotMeta)
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: blkNum, BlockHash: blkHash, ParentHash: parentHash, TxNum: txNum},
				statedomains.CommitmentIdentity{BlockNum: parentBlock, BlockHash: parentHash, TxNum: parentTx},
				parentRoot,
			)
			if err != nil || uParent != parentRoot {
				t.Fatalf("unwind=(%s,%v), want %s", uParent.Hex(), err, parentRoot.Hex())
			}
			back, _ := New(parentRoot, db)
			if back.AccountExists(addr) || back.GetContract(addr) != nil {
				t.Fatal("unwind failed to remove metadata-only synthetic owner")
			}
		})
	}

	t.Run("SetContract_nil_against_speculative_absence_creates_no_phantom_owner", func(t *testing.T) {
		addr := testAddr(0xd4)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(testAddr(0xdf), corepb.AccountType_Normal)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetContract(addr, nil)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if s2.AccountExists(addr) {
			t.Fatal("SetContract(nil) on durable-absent retained phantom object after unbind")
		}
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if r2 != r1 {
			t.Fatalf("SetContract(nil) on durable-absent mutated root: got %s want %s", r2.Hex(), r1.Hex())
		}
	})

	t.Run("SetContract_nil_against_speculative_absence_deletes_durable_metadata", func(t *testing.T) {
		addr := testAddr(0xd5)
		meta0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableMeta", Version: 1}
		abi0 := &contractpb.SmartContract_ABI{
			Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "durableFn", Type: contractpb.SmartContract_ABI_Entry_Function}},
		}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta0)
		s1.WriteContractABI(addr, abi0)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetContract(addr, nil)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		fwd, _ := New(r2, db)
		if got := fwd.GetContract(addr); got != nil {
			t.Fatalf("expected durable metadata deleted, got %v", got.Name)
		}
		if gotABI := fwd.ReadContractABI(addr); gotABI != nil {
			t.Fatalf("expected durable ABI deleted, got %v", gotABI)
		}
		if _, exists, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || exists {
			t.Fatalf("expected raw durable ABI deleted, got exists=%v err=%v", exists, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		back, _ := New(r1, db)
		if got := back.GetContract(addr); got == nil || got.Name != "DurableMeta" {
			t.Fatalf("post-unwind metadata=%v, want DurableMeta", got)
		}
		if gotABI := back.ReadContractABI(addr); gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "durableFn" {
			t.Fatalf("post-unwind ABI=%v, want durableFn", gotABI)
		}
	})
}

// Round-9 R8-P2-01: ResetAccountKV rollback on a durable-absent synthetic owner
// with durable counter=1 must restore generation 2 (not deleted gen 1), and a
// flushed synthetic generation followed by a later ResetAccountKV across a
// versioned reader must invert the flushed gen-2 KV rows and emit exact history.
func TestRound9_R8P201_ResetRollbackAndFlushedSyntheticReset(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	setupDeletedGen1 := func(t *testing.T, addr tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("stale-gen1")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.DeleteAccount(addr)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r2
	}

	t.Run("reset_rollback_restores_gen2_isolated_from_deleted_gen1", func(t *testing.T) {
		addr := testAddr(0xd6)
		disk, db, r2 := setupDeletedGen1(t, addr)
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env2}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: rawdb.EncodeStateKVGenerationValue(2)}},
			},
		}

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
		m3 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(reader, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		snap := s3.Snapshot()
		if err := s3.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		s3.RevertToSnapshot(snap)
		if err := s3.FlushDomainChangesSince(m3, 3); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		fwd, _ := New(r3, db)
		if gen, ok, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !ok || gen != 2 {
			t.Fatalf("persisted KVGeneration=(%d,%v,%v), want (2,true,nil)", gen, ok, err)
		}
		if val, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("fwd GetAccountKV(Q)=(%q,%v,%v), want (V,true,nil)", val, ok, err)
		}
		if val, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
			t.Fatalf("fwd leaked deleted gen-1 row Q0=(%q,%v,%v)", val, ok, err)
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
	})

	t.Run("flushed_synthetic_gen2_then_tx2_reset_inverts_gen2_kv_and_unwinds", func(t *testing.T) {
		addr := testAddr(0xd7)
		disk, db, r2 := setupDeletedGen1(t, addr)
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
		env7 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 7, tcommon.Hash{})
		rGen2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env2}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: rawdb.EncodeStateKVGenerationValue(2)}},
			},
		}
		rGen7 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env7}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: rawdb.EncodeStateKVGenerationValue(7)}},
			},
		}

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 4)

		// Tx1: synthetic owner writes Q1=V1 at gen 2 and flushes.
		mTx1 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(rGen2, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q1"), []byte("V1")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		if err := s3.FlushDomainChangesSince(mTx1, 3); err != nil {
			t.Fatal(err)
		}

		// Tx2: rebind to gen 7, ResetAccountKV -> gen 8, write Q2=V2, unbind, flush.
		mTx2 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(rGen7, 2)
		if err := s3.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q2"), []byte("V2")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		if err := s3.FlushDomainChangesSince(mTx2, 4); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		if gen, ok, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !ok || gen != 8 {
			t.Fatalf("final KVGeneration=(%d,%v,%v), want (8,true,nil)", gen, ok, err)
		}
		if envRaw, ok, err := rawdb.ReadStateAccountLatest(disk, addr); err != nil || !ok {
			t.Fatalf("final AccountLatest=(%v,%v), want present", ok, err)
		} else if fields, decErr := splitStateAccountV3(envRaw); decErr != nil || fields.accountKVGeneration != 8 {
			t.Fatalf("final AccountLatest envelope gen=%d err=%v, want 8", fields.accountKVGeneration, decErr)
		}
		if gen, ok, err := rawdb.ReadStateKVGenerationAsOfTxNum(disk, addr, 3, 4); err != nil || !ok || gen != 2 {
			t.Fatalf("AsOf(Tx1) KVGeneration=(%d,%v,%v), want (2,true,nil)", gen, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 2, kvdomains.AccountResourceAux, []byte("Q1"), 3, 4); err != nil || !ok || !bytes.Equal(got, []byte("V1")) {
			t.Fatalf("AsOf(Tx1) gen2 Q1=(%q,%v,%v), want (V1,true,nil)", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 2, kvdomains.AccountResourceAux, []byte("Q1"), 4, 4); err != nil || ok {
			t.Fatalf("AsOf(Tx2) gen2 Q1=(%q,%v,%v), want absent (inversion)", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateAccountKVAsOfTxNum(disk, addr, kvdomains.AccountResourceAux, []byte("Q1"), 4, 4); err != nil || ok {
			t.Fatalf("AsOf(Tx2) Q1=(%q,%v,%v), want absent", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateAccountKVAsOfTxNum(disk, addr, kvdomains.AccountResourceAux, []byte("Q2"), 4, 4); err != nil || !ok || !bytes.Equal(got, []byte("V2")) {
			t.Fatalf("AsOf(Tx2) Q2=(%q,%v,%v), want (V2,true,nil)", got, ok, err)
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 4},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
	})
}

// Round-9 R8-P2-02: Verify all three synthetic-owner cross-tx sequences:
// (a) flushed synthetic owner -> Tx2 rebind SetCode(C) emits owner->C;
// (b) durable counter=1 + absent envelope -> Tx1 SetCode(C1) at implicit gen 2 -> Tx2 SetCode(C2) preserves prevGen=2;
// (c) flushed synthetic owner (Q=V) -> Tx2 deletes Q (both unbound and bound+evict) emits disappearance matching Commit + unwind.
func TestRound9_R8P202_SyntheticOwnerSubsequentRebindImplicitGenAndDisappearance(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	code1 := []byte{0x60, 0x01, 0x60, 0x00, 0xf3}
	code2 := []byte{0x60, 0x02, 0x60, 0x00, 0xf3}
	hash1 := tcommon.Keccak256(code1)
	hash2 := tcommon.Keccak256(code2)

	t.Run("a_flushed_synthetic_owner_then_tx2_rebind_SetCode", func(t *testing.T) {
		addr := testAddr(0xd8)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(testAddr(0xe1), corepb.AccountType_Normal)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		mTx1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		chTx1, err := s2.collectDomainChangesSince(mTx1, 2)
		if err != nil {
			t.Fatal(err)
		}
		var tx1Next []byte
		for _, ch := range chTx1 {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr && ch.NextExists {
				tx1Next = bytes.Clone(ch.Next)
			}
		}
		if len(tx1Next) == 0 {
			t.Fatal("Tx1 missing AccountLatest Next bytes")
		}
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}

		mTx2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.SetCode(addr, code1)
		s2.SetTransactionVersionedValueReader(nil, 0)
		chTx2, err := s2.collectDomainChangesSince(mTx2, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc := false
		for _, ch := range chTx2 {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
				sawAcc = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1Next) {
					t.Fatalf("Tx2 SetCode Prev=%x (exists=%v), want exact Tx1 Next=%x", ch.Prev, ch.PrevExists, tx1Next)
				}
			}
		}
		if !sawAcc {
			t.Fatal("Tx2 missing AccountLatest change")
		}
		if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("b_durable_counter1_implicit_gen2_code_history", func(t *testing.T) {
		addr := testAddr(0xd9)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		sDel, _ := New(r1, db)
		sDel.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		mDel := sDel.DomainChangeJournalMark()
		sDel.DeleteAccount(addr)
		if err := sDel.FlushDomainChangesSince(mDel, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := sDel.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 5, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 4)

		mTx1 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(reader, 2)
		s3.SetCode(addr, code1)
		s3.SetTransactionVersionedValueReader(nil, 0)
		if err := s3.FlushDomainChangesSince(mTx1, 3); err != nil {
			t.Fatal(err)
		}

		mTx2 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(reader, 2)
		s3.SetCode(addr, code2)
		s3.SetTransactionVersionedValueReader(nil, 0)
		chTx2, err := s3.collectDomainChangesSince(mTx2, 4)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc := false
		for _, ch := range chTx2 {
			if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr {
				t.Fatalf("Tx2 emitted duplicate KVGeneration change: %+v", ch)
			}
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
				sawAcc = true
				fields, err := splitStateAccountV3(ch.Prev)
				if err != nil {
					t.Fatal(err)
				}
				if fields.accountKVGeneration != 2 {
					t.Fatalf("Tx2 prev accountKVGeneration=%d, want 2", fields.accountKVGeneration)
				}
				var gotPrevHash tcommon.Hash
				copy(gotPrevHash[:], fields.codeHash)
				if gotPrevHash != hash1 {
					t.Fatalf("Tx2 prev codeHash=%x, want H1=%x", gotPrevHash, hash1)
				}
			}
		}
		if !sawAcc {
			t.Fatal("Tx2 missing AccountLatest H1->H2 change")
		}
		if err := s3.FlushDomainChangesSince(mTx2, 4); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		if rawTx1, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 3, 4); err != nil || !ok {
			t.Fatalf("AsOf(Tx1) account=(%v,%v)", ok, err)
		} else if f, err := splitStateAccountV3(rawTx1); err != nil || f.accountKVGeneration != 2 || !bytes.Equal(f.codeHash, hash1[:]) {
			t.Fatalf("AsOf(Tx1) account gen=%d hash=%x, want gen=2 hash=%x (err=%v)", f.accountKVGeneration, f.codeHash, hash1, err)
		}
		if rawTx2, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 4, 4); err != nil || !ok {
			t.Fatalf("AsOf(Tx2) account=(%v,%v)", ok, err)
		} else if f, err := splitStateAccountV3(rawTx2); err != nil || f.accountKVGeneration != 2 || !bytes.Equal(f.codeHash, hash2[:]) {
			t.Fatalf("AsOf(Tx2) account gen=%d hash=%x, want gen=2 hash=%x (err=%v)", f.accountKVGeneration, f.codeHash, hash2, err)
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 4},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
	})

	for _, deleteWhileBound := range []bool{false, true} {
		mode := "unbound_delete"
		if deleteWhileBound {
			mode = "bound_delete_evict"
		}
		t.Run("c_flushed_synthetic_owner_disappearance_"+mode, func(t *testing.T) {
			addr := testAddr(0xda)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Normal)
			if err := s1.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}
			sDel, _ := New(r1, db)
			sDel.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			mDel := sDel.DomainChangeJournalMark()
			sDel.DeleteAccount(addr)
			if err := sDel.FlushDomainChangesSince(mDel, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := sDel.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Normal)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
				},
			}

			s3, _ := New(r2, db)
			s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 4)

			// Tx1: create synthetic owner (Q=V) at gen 2 and flush.
			mTx1 := s3.DomainChangeJournalMark()
			s3.SetTransactionVersionedValueReader(reader, 2)
			if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			s3.SetTransactionVersionedValueReader(nil, 0)
			if err := s3.FlushDomainChangesSince(mTx1, 3); err != nil {
				t.Fatal(err)
			}

			// Tx2: delete last live KV Q -> owner ceases to qualify for Commit!
			mTx2 := s3.DomainChangeJournalMark()
			if deleteWhileBound {
				s3.SetTransactionVersionedValueReader(reader, 2)
			}
			if err := s3.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
				t.Fatal(err)
			}
			if deleteWhileBound {
				s3.SetTransactionVersionedValueReader(nil, 0)
			}
			if err := s3.FlushDomainChangesSince(mTx2, 4); err != nil {
				t.Fatal(err)
			}
			// R9-P2-04: Retained state must already report absence right after disappearance flush.
			if s3.AccountExists(addr) {
				t.Fatalf("retained StateDB.AccountExists=true immediately after synthetic disappearance flush")
			}
			r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 4})
			if err != nil {
				t.Fatal(err)
			}
			if r3 != r2 {
				t.Fatalf("net-zero block root=%s, want parent r2=%s", r3.Hex(), r2.Hex())
			}
			reopenAfter, _ := New(r3, db)
			if s3.AccountExists(addr) || reopenAfter.AccountExists(addr) {
				t.Fatalf("AccountExists mismatch after disappearance commit: retained=%v reopened=%v, want false/false", s3.AccountExists(addr), reopenAfter.AccountExists(addr))
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
			}
			if _, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 3, 4); err != nil || !ok {
				t.Fatalf("AsOf(Tx1) account exists=%v err=%v, want present", ok, err)
			}
			if gen, ok, err := rawdb.ReadStateKVGenerationAsOfTxNum(disk, addr, 3, 4); err != nil || !ok || gen != 2 {
				t.Fatalf("AsOf(Tx1) KVGeneration=(%d,%v,%v), want (2,true,nil)", gen, ok, err)
			}
			if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 2, kvdomains.AccountResourceAux, []byte("Q"), 3, 4); err != nil || !ok || !bytes.Equal(got, []byte("V")) {
				t.Fatalf("AsOf(Tx1) gen2 Q=(%q,%v,%v), want (V,true,nil)", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 2, kvdomains.AccountResourceAux, []byte("Q"), 4, 4); err != nil || ok {
				t.Fatalf("AsOf(Tx2) gen2 Q=(%q,%v,%v), want absent", got, ok, err)
			}
			if _, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 4, 4); err != nil || ok {
				t.Fatalf("AsOf(Tx2) account exists=%v err=%v, want absent", ok, err)
			}
			if gen, ok, err := rawdb.ReadStateKVGenerationAsOfTxNum(disk, addr, 4, 4); err != nil || !ok || gen != 1 {
				t.Fatalf("AsOf(Tx2) KVGeneration=(%d,%v,%v), want (1,true,nil)", gen, ok, err)
			}
			u2, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 4},
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				r2,
			)
			if err != nil || u2 != r2 {
				t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
			}

			// Verify Tx3 on the same retained StateDB after synthetic disappearance
			// captures absent->newAccount (never a phantom previous envelope).
			s3b, _ := New(r2, db)
			s3b.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 5)
			m1b := s3b.DomainChangeJournalMark()
			s3b.SetTransactionVersionedValueReader(reader, 2)
			if err := s3b.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			s3b.SetTransactionVersionedValueReader(nil, 0)
			if err := s3b.FlushDomainChangesSince(m1b, 3); err != nil {
				t.Fatal(err)
			}
			m2b := s3b.DomainChangeJournalMark()
			if deleteWhileBound {
				s3b.SetTransactionVersionedValueReader(reader, 2)
			}
			if err := s3b.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
				t.Fatal(err)
			}
			if deleteWhileBound {
				s3b.SetTransactionVersionedValueReader(nil, 0)
			}
			if err := s3b.FlushDomainChangesSince(m2b, 4); err != nil {
				t.Fatal(err)
			}
			m3b := s3b.DomainChangeJournalMark()
			s3b.SetCode(addr, code1)
			ch3, err := s3b.collectDomainChangesSince(m3b, 5)
			if err != nil {
				t.Fatal(err)
			}
			sawTx3Acc := false
			for _, ch := range ch3 {
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
					sawTx3Acc = true
					if ch.PrevExists || !ch.NextExists {
						t.Fatalf("Tx3 after disappearance emitted PrevExists=%v NextExists=%v, want false->true", ch.PrevExists, ch.NextExists)
					}
				}
			}
			if !sawTx3Acc {
				t.Fatal("Tx3 after disappearance missing AccountLatest change")
			}
			if err := s3b.FlushDomainChangesSince(m3b, 5); err != nil {
				t.Fatal(err)
			}
			r3b, _, err := s3b.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3b {
				t.Fatalf("Tx3 MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3b.Hex())
			}
		})
	}
}

// Round-9 R8-P2-03: A replacement reader's account tombstone must hide the
// account during speculative reads without discarding pending local KV
// deletions or zero-storage writes on a durable-existing account.
func TestRound9_R8P203_ReplacementReaderTombstonePreservesLocalKVDeleteAndZeroStorage(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot := tcommon.Hash{31: 0x09}
	v1 := tcommon.Hash{31: 0x11}

	for _, mode := range []string{"kv_delete", "zero_storage", "finalize_while_hidden", "revert_while_hidden", "create_rollback_preserves_hidden_delete"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xdb)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.AddBalance(addr, 777)
			if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			s1.SetState(addr, slot, v1)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			r1Empty := testTransactionVersionedReader{}
			r2Tombstone := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(r1Empty, 2)
			snap := s2.Snapshot()
			if mode == "zero_storage" {
				s2.SetState(addr, slot, tcommon.Hash{})
				s2.FinalizeTransaction()
			} else if mode == "finalize_while_hidden" {
				s2.SetState(addr, slot, tcommon.Hash{})
			} else {
				if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
					t.Fatal(err)
				}
			}
			// Rebind to R2 reporting account absence and probe AccountExists.
			s2.SetTransactionVersionedValueReader(r2Tombstone, 2)
			if s2.AccountExists(addr) {
				t.Fatal("expected R2 tombstone to hide account during read")
			}
			if _, ok, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
				t.Fatalf("expected R2 tombstone to hide KV, got ok=%v err=%v", ok, err)
			}
			if mode == "finalize_while_hidden" {
				// R9-P2-07: Exercise FinalizeTransaction while hidden across original, Copy, and CopyBlockExecutionBase.
				for cpName, copyFn := range map[string]func() (*StateDB, error){
					"Copy":                   s2.Copy,
					"CopyBlockExecutionBase": s2.CopyBlockExecutionBase,
				} {
					cp, err := copyFn()
					if err != nil {
						t.Fatal(err)
					}
					cp.FinalizeTransaction()
					cp.SetTransactionVersionedValueReader(nil, 0)
					if got, exists := cp.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || exists {
						t.Fatalf("%s finalized-while-hidden GetStateWithExist=(%x,%v), want (0,false)", cpName, got, exists)
					}
				}
				s2.FinalizeTransaction()
				s2.SetTransactionVersionedValueReader(nil, 0)
				if got, exists := s2.GetStateWithExist(addr, slot); got != (tcommon.Hash{}) || exists {
					t.Fatalf("original finalized-while-hidden GetStateWithExist=(%x,%v), want (0,false)", got, exists)
				}
				return
			}
			if mode == "create_rollback_preserves_hidden_delete" {
				// R9-P2-06 / R10-P3-04: Temporary CreateAccount over hidden deletion -> Unbind -> RevertToSnapshot
				// must restore the original contract account (type, balance, unaffected storage) AND preserve the local deletion.
				snapCreate := s2.Snapshot()
				s2.CreateAccount(addr, corepb.AccountType_Normal)
				s2.SetTransactionVersionedValueReader(nil, 0)
				s2.RevertToSnapshot(snapCreate)
				if !s2.AccountExists(addr) {
					t.Fatal("after CreateAccount rollback expected original account to exist")
				}
				if gotAcc := s2.GetAccount(addr); gotAcc == nil || gotAcc.Proto().GetType() != corepb.AccountType_Contract {
					t.Fatalf("after CreateAccount rollback account=%v, want Contract", gotAcc)
				}
				if gotBal := s2.GetBalance(addr); gotBal != 777 {
					t.Fatalf("after CreateAccount rollback balance=%d, want 777", gotBal)
				}
				if gotSlot := s2.GetState(addr, slot); gotSlot != v1 {
					t.Fatalf("after CreateAccount rollback unaffected slot=%x, want %x", gotSlot, v1)
				}
				if val, ok, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
					t.Fatalf("after CreateAccount rollback Q=(%q,%v,%v), want deleted (nil,false,nil)", val, ok, err)
				}
				if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				fwd, _ := New(r2, db)
				if !fwd.AccountExists(addr) {
					t.Fatal("reopened after CreateAccount rollback expected original account to exist")
				}
				if gotAcc := fwd.GetAccount(addr); gotAcc == nil || gotAcc.Proto().GetType() != corepb.AccountType_Contract {
					t.Fatalf("reopened after CreateAccount rollback account=%v, want Contract", gotAcc)
				}
				if gotBal := fwd.GetBalance(addr); gotBal != 777 {
					t.Fatalf("reopened after CreateAccount rollback balance=%d, want 777", gotBal)
				}
				if gotSlot := fwd.GetState(addr, slot); gotSlot != v1 {
					t.Fatalf("reopened after CreateAccount rollback unaffected slot=%x, want %x", gotSlot, v1)
				}
				if val, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
					t.Fatalf("reopened after CreateAccount rollback Q=(%q,%v,%v), want deleted", val, ok, err)
				}
				return
			}
			if mode == "revert_while_hidden" {
				s2.RevertToSnapshot(snap)
				s2.SetTransactionVersionedValueReader(nil, 0)
				if val, ok, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
					t.Fatalf("after revert while hidden + unbind Q=(%q,%v,%v), want (V,true,nil)", val, ok, err)
				}
				return
			}

			// Unbind -> Flush -> Commit must preserve the local deletion/zero write!
			s2.SetTransactionVersionedValueReader(nil, 0)
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			fwd, _ := New(r2, db)
			if mode == "zero_storage" {
				if got := fwd.GetState(addr, slot); got != (tcommon.Hash{}) {
					t.Fatalf("zero storage lost after R2 tombstone read: got %x want 0", got)
				}
			} else {
				if val, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
					t.Fatalf("local KV deletion lost after R2 tombstone read: got (%q,%v,%v)", val, ok, err)
				}
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-9 R8-P2-04: DeleteAccount under a speculative reader (gen 7) followed
// by unbind must reload durable gen 0 so both rollback (GetAccountKV(Q)==V) and
// non-reverted delete commit (persisting KVGeneration==0, not 7) are exact.
func TestRound9_R8P204_DeleteRollbackAfterUnbindRestoresDurableGeneration(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	addr := testAddr(0xdc)

	setupGen0 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash, TransactionVersionedValueReader) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env7 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 7, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env7}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: rawdb.EncodeStateKVGenerationValue(7)}},
			},
		}
		return disk, db, r1, reader
	}

	t.Run("delete_unbind_revert_restores_gen0_and_sees_Q", func(t *testing.T) {
		_, db, r1, reader := setupGen0(t)
		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(reader, 2)
		snap := s2.Snapshot()
		s2.DeleteAccount(addr)
		s2.SetTransactionVersionedValueReader(nil, 0)
		s2.RevertToSnapshot(snap)
		if gen, ok := s2.PeekAccountKVGeneration(addr); !ok || gen != 0 {
			t.Fatalf("post-revert generation=(%d,%v), want (0,true)", gen, ok)
		}
		if val, ok, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("post-revert GetAccountKV(Q)=(%q,%v,%v), want (V,true,nil)", val, ok, err)
		}
	})

	t.Run("non_reverted_delete_unbind_commits_gen0_not_7_and_unwinds", func(t *testing.T) {
		disk, db, r1, reader := setupGen0(t)
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		s2.DeleteAccount(addr)
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 0 {
			t.Fatalf("persisted deleted KVGeneration=(%d,%v,%v), want (0,true,nil)", gen, exists, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		back, _ := New(r1, db)
		if val, ok, err := back.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(val, []byte("V")) {
			t.Fatalf("post-unwind Q=(%q,%v,%v), want (V,true,nil)", val, ok, err)
		}
	})
}

// Round-9 R8-P2-05: KVGeneration read errors in nextAccountKVGeneration and
// ResetAccountKV must fail closed via sticky s.Error() and abort ResetAccountKV
// before mutating state or appending kvResetChange.
func TestRound9_R8P205_GenerationReadErrorsFailClosed(t *testing.T) {
	injectedErr := errors.New("injected kv-generation read error")

	t.Run("nextAccountKVGeneration_on_CreateAccount_records_sticky_error", func(t *testing.T) {
		addr := testAddr(0xdd)
		baseDisk := ethrawdb.NewMemoryDatabase()
		var armed atomic.Bool
		genKey := rawdb.StateKVGenerationCommitmentKey(addr)
		faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: genKey, armed: &armed, err: injectedErr}
		db := NewDatabase(faultDisk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		sDel, _ := New(r1, db)
		sDel.DeleteAccount(addr)
		r2, err := sDel.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(faultDisk, 3, tcommon.Hash{31: 3}, 3, 3)
		m3 := s3.DomainChangeJournalMark()
		armed.Store(true)
		s3.CreateAccount(addr, corepb.AccountType_Normal)
		armed.Store(false)
		if !errors.Is(s3.Error(), injectedErr) {
			t.Fatalf("CreateAccount sticky error=%v, want %v", s3.Error(), injectedErr)
		}
		spy := &spyDomainChangePublisher{}
		if err := s3.publishDomainChangesSince(spy, m3, 3); !errors.Is(err, injectedErr) || spy.calls != 0 {
			t.Fatalf("publishDomainChangesSince err=%v calls=%d, want %v / 0", err, spy.calls, injectedErr)
		}
		if _, err := s3.Commit(); !errors.Is(err, injectedErr) {
			t.Fatalf("Commit err=%v, want %v", err, injectedErr)
		}
	})

	t.Run("ResetAccountKV_aborts_before_mutation_or_journal_append", func(t *testing.T) {
		addr := testAddr(0xde)
		baseDisk := ethrawdb.NewMemoryDatabase()
		var armed atomic.Bool
		genKey := rawdb.StateKVGenerationCommitmentKey(addr)
		faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: genKey, armed: &armed, err: injectedErr}
		db := NewDatabase(faultDisk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		if !s2.AccountExists(addr) {
			t.Fatal("expected durable gen-1 account")
		}
		jLenBefore := s2.journal.length()
		armed.Store(true)
		err = s2.ResetAccountKV(addr)
		armed.Store(false)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("ResetAccountKV err=%v, want %v", err, injectedErr)
		}
		if !errors.Is(s2.Error(), injectedErr) {
			t.Fatalf("sticky error=%v, want %v", s2.Error(), injectedErr)
		}
		if gen, ok := s2.PeekAccountKVGeneration(addr); !ok || gen != 1 {
			t.Fatalf("ResetAccountKV mutated generation to (%d,%v) despite read error", gen, ok)
		}
		if s2.journal.length() != jLenBefore {
			t.Fatalf("ResetAccountKV appended journal entries (%d -> %d) despite read error", jLenBefore, s2.journal.length())
		}
	})
}

// Round-9 R8-P2-06: A sticky metadata-read error raised DURING history
// collection (after reset+revert invalidated cached layout metadata on an
// already-reconciled dirty slot) must fail both direct and deferred stage
// publication with zero published changes and unadvanced journalMark.
func TestRound9_R8P206_LateCollectionMetadataReadErrorBlocksPublication(t *testing.T) {
	addr := testAddr(0xe2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot := tcommon.Hash{31: 0x07}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	meta := &contractpb.SmartContract{
		ContractAddress: addr.Bytes(),
		TrxHash:         bytes.Repeat([]byte{0x63}, 32),
		Version:         1, // salted V1
	}
	injectedErr := errors.New("injected late-collection metadata read failure")
	metaPhysKey := rawdb.StateKVLatestCommitmentKey(addr, 0, kvdomains.ContractMetadata, contractMetaKVKey)

	for _, useStage := range []bool{false, true} {
		name := "direct_publish"
		if useStage {
			name = "deferred_stage"
		}
		t.Run(name, func(t *testing.T) {
			baseDisk := ethrawdb.NewMemoryDatabase()
			var armed atomic.Bool
			faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: metaPhysKey, armed: &armed, err: injectedErr}
			db := NewDatabase(faultDisk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(faultDisk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			s1.SetState(addr, slot, vA)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			var (
				stage           *DomainChangeStage
				origPendingSnap []rawdb.StateDomainChange
			)
			if useStage {
				stage, err = s2.BeginDomainChangeStage(faultDisk, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 3})
				if err != nil {
					t.Fatal(err)
				}
				// R10-P3-04: Seed a prior successful pending change before the faulted
				// CollectFinal so we verify stage.pending contents (not just length 0)
				// are preserved verbatim on error.
				seedAddr := testAddr(0xde)
				mSeed := stage.JournalMark()
				s2.CreateAccount(seedAddr, corepb.AccountType_Normal)
				s2.AddBalance(seedAddr, 42)
				if err := stage.FlushOrdinal(mSeed, 0); err != nil {
					t.Fatal(err)
				}
				if len(stage.pending) == 0 {
					t.Fatal("expected seeded pending domain changes before faulted CollectFinal")
				}
				origPendingSnap = make([]rawdb.StateDomainChange, len(stage.pending))
				for i, ch := range stage.pending {
					origPendingSnap[i] = *ch
					origPendingSnap[i].Key = bytes.Clone(ch.Key)
					origPendingSnap[i].Prev = bytes.Clone(ch.Prev)
					origPendingSnap[i].Next = bytes.Clone(ch.Next)
				}
			} else {
				s2.BeginDomainChangeJournalCapture(faultDisk, 2, b2Hash, 2, 2)
			}
			m2 := s2.DomainChangeJournalMark()
			// Healthy SetState (reconciled), then reset+revert invalidates cached layout metadata.
			s2.SetState(addr, slot, vB)
			snap := s2.Snapshot()
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.RevertToSnapshot(snap)
			// Clear execution runtime cache so collection must read ContractMetadata from disk.
			delete(s2.contractRuntimeCache, addr)

			armed.Store(true)
			var pubErr error
			spy := &spyDomainChangePublisher{}
			if useStage {
				origPending := len(stage.pending)
				detached, _, release, okCollect, collectErr := stage.CollectFinal()
				pubErr = collectErr
				if len(stage.pending) != origPending {
					t.Fatalf("%s mutated pending len from %d to %d on error", name, origPending, len(stage.pending))
				}
				for i, want := range origPendingSnap {
					got := stage.pending[i]
					if got == nil ||
						got.BlockNum != want.BlockNum || got.BlockHash != want.BlockHash ||
						got.TxNum != want.TxNum || got.Seq != want.Seq ||
						got.FlatDomain != want.FlatDomain || got.Owner != want.Owner ||
						got.Generation != want.Generation || got.Domain != want.Domain ||
						got.PrevExists != want.PrevExists || got.NextExists != want.NextExists ||
						!bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Prev, want.Prev) || !bytes.Equal(got.Next, want.Next) {
						t.Fatalf("%s pending[%d] mutated on error: got=%+v want=%+v", name, i, got, want)
					}
				}
				if len(detached) != 0 {
					t.Fatalf("%s returned %d detached changes on error, want 0", name, len(detached))
				}
				if release != nil {
					t.Fatalf("%s returned non-nil release callback on error", name)
				}
				if okCollect {
					t.Fatalf("%s returned okCollect=true on error", name)
				}
			} else {
				pubErr = s2.publishDomainChangesSince(spy, m2, 2)
				if spy.calls != 0 {
					t.Fatalf("%s published despite late collection error: calls=%d", name, spy.calls)
				}
			}
			armed.Store(false)
			if !errors.Is(pubErr, injectedErr) {
				t.Fatalf("%s expected error wrapping %v, got %v", name, injectedErr, pubErr)
			}
			if !errors.Is(s2.Error(), injectedErr) {
				t.Fatalf("%s sticky s2.Error()=%v, want %v", name, s2.Error(), injectedErr)
			}
			if s2.changeSet.journalMark != m2 {
				t.Fatalf("%s advanced journalMark from %d to %d", name, m2, s2.changeSet.journalMark)
			}
		})
	}
}

// Round-9 R8-P2-07: Independently marked unflushed layout switch (Tx1 switches
// to B and writes K=Y without flushing; fresh Tx2 mark switches back to A) must
// emit B.P: Y->absent in Tx2 across all three variants (A, A2, B).
func TestRound9_R8P207_FreshMarkUnflushedLayoutSwitchEmitsVacatedRow(t *testing.T) {
	addr := testAddr(0xe3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{0: 0x01, 31: 0x77}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 0}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x34}, 32), Version: 0}
	vL := tcommon.Hash{31: 0x10}
	vY := tcommon.Hash{31: 0x22}
	vM := tcommon.Hash{31: 0x33}
	vX := tcommon.Hash{31: 0x44}

	for _, variant := range []string{"A_physWriteAP", "A2_optAK", "B_layoutOnly"} {
		t.Run(variant, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, metaA)
			rowAP := s1.LegacyTVMStorageRowKey(addr, slotK)
			addrHashA, _, _ := s1.resolveStorageLayout(addr)
			optAK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashA, slotK)
			s1.SetState(addr, slotK, vL)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
			mTx1 := s2.DomainChangeJournalMark()
			// Unflushed Tx1: switch to layout B, write K=Y.
			s2.SetContract(addr, metaB)
			rowBP := s2.LegacyTVMStorageRowKey(addr, slotK)
			if rowBP == rowAP {
				t.Fatal("expected distinct physical rows A.P and B.P")
			}
			s2.SetState(addr, slotK, vY)
			s2.FinalizeTransaction()

			// Fresh Tx2 mark (Tx1 NOT flushed!): switch back to A.
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetContract(addr, metaA)
			switch variant {
			case "A_physWriteAP":
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowAP[:], vM[:]); err != nil {
					t.Fatal(err)
				}
			case "A2_optAK":
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optAK, vX[:]); err != nil {
					t.Fatal(err)
				}
			case "B_layoutOnly":
				// K survives in dirtyStorage and relocates from B.P to A.P.
			}
			s2.FinalizeTransaction()

			ch2, err := s2.collectDomainChangesSince(mTx2, 3)
			if err != nil {
				t.Fatal(err)
			}
			sawBP := false
			sawAP := false
			sawOptAK := false
			for _, ch := range ch2 {
				if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
					continue
				}
				if bytes.Equal(ch.Key, optAK) {
					sawOptAK = true
					if variant == "A2_optAK" {
						if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vX[:]) {
							t.Fatalf("%s Tx2 opt(A,K)=(%x,%v)->(%x,%v), want absent->X", variant, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
					}
				}
				if bytes.Equal(ch.Key, rowBP[:]) {
					sawBP = true
					if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || ch.NextExists {
						t.Fatalf("%s Tx2 B.P=(%x,%v)->(%x,%v), want Y->absent", variant, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
					}
				}
				if bytes.Equal(ch.Key, rowAP[:]) {
					sawAP = true
					switch variant {
					case "A_physWriteAP":
						if !ch.PrevExists || !bytes.Equal(ch.Prev, vL[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vM[:]) {
							t.Fatalf("%s Tx2 A.P=%x->%x, want L->M", variant, ch.Prev, ch.Next)
						}
					case "A2_optAK":
						t.Fatalf("%s Tx2 emitted unexpected A.P change %x->%x", variant, ch.Prev, ch.Next)
					case "B_layoutOnly":
						if !ch.PrevExists || !bytes.Equal(ch.Prev, vL[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vY[:]) {
							t.Fatalf("%s Tx2 A.P=%x->%x, want L->Y", variant, ch.Prev, ch.Next)
						}
					}
				}
			}
			if !sawBP {
				t.Fatalf("%s Tx2 omitted vacated row B.P: Y->absent", variant)
			}
			if variant == "A2_optAK" && !sawOptAK {
				t.Fatalf("%s Tx2 omitted expected opt(A,K): absent->X transition", variant)
			}
			if variant != "A2_optAK" && !sawAP {
				t.Fatalf("%s Tx2 omitted expected A.P transition", variant)
			}

			// Verify full combined flush + commit + MuHash rebuild + unwind.
			if err := s2.FlushDomainChangesSince(mTx1, 3); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("%s MuHash=%s err=%v want=%s", variant, rebuilt.Hex(), err, r2.Hex())
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("%s unwind=(%s,%v), want %s", variant, u1.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-9 R8-P3-01: Smoke & correctness regression for linear-time overlay
// clears (M clears against N surviving dirty slots) and durable-absent
// synthetic ownership + rollback with many KV tombstones and one live slot.
func TestRound9_R8P301_NonQuadraticOverlayClearSyntheticAndRollback(t *testing.T) {
	t.Run("many_distinct_overlay_clears_against_many_surviving_slots", func(t *testing.T) {
		addr := testAddr(0xe4)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x77}, 32), Version: 1}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		mTx1 := s2.DomainChangeJournalMark()
		const nSurviving = 250
		const mClears = 150
		for i := 0; i < nSurviving+mClears; i++ {
			var sl tcommon.Hash
			binary.BigEndian.PutUint32(sl[28:], uint32(i+1))
			s2.SetState(addr, sl, tcommon.Hash{31: byte(i%200 + 1)})
		}
		s2.FinalizeTransaction()
		mTx2 := s2.DomainChangeJournalMark()
		s2.optConflictSlotVisits = 0
		for i := 0; i < mClears; i++ {
			var sl tcommon.Hash
			binary.BigEndian.PutUint32(sl[28:], uint32(nSurviving+i+1))
			opt := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, sl)
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, opt, tcommon.Hash{31: 0xee}.Bytes()); err != nil {
				t.Fatal(err)
			}
		}
		// R9-P3-01(c) / R10-P3-04: Lazy reverse index does one O(N) build + M O(1)
		// lookups (exact N+M visits, vs the old quadratic 48,825 slot visits), and
		// removes every cleared slot from both dirtyStorage and optByHash.
		minExpectedVisits := uint64(nSurviving + mClears)
		maxExpectedVisits := uint64((nSurviving + mClears) + mClears)
		if s2.optConflictSlotVisits < minExpectedVisits || s2.optConflictSlotVisits > maxExpectedVisits {
			t.Fatalf("optimized conflict lookup visits=%d outside [%d,%d] (N=%d, M=%d)",
				s2.optConflictSlotVisits, minExpectedVisits, maxExpectedVisits, nSurviving+mClears, mClears)
		}
		obj := s2.stateObjects[addr]
		if obj == nil {
			t.Fatal("expected non-nil stateObject after opt override clears")
		}
		if obj.dirtyStoragePhysIdx == nil || len(obj.dirtyStoragePhysIdx.optByHash) != nSurviving {
			t.Fatalf("expected reverse optByHash index with %d surviving slots, got %+v", nSurviving, obj.dirtyStoragePhysIdx)
		}
		if len(obj.dirtyStorage) != nSurviving {
			t.Fatalf("expected %d surviving dirtyStorage slots after %d clears, got %d", nSurviving, mClears, len(obj.dirtyStorage))
		}
		var sampleCleared tcommon.Hash
		binary.BigEndian.PutUint32(sampleCleared[28:], uint32(nSurviving+1))
		if got := s2.GetState(addr, sampleCleared); got != (tcommon.Hash{}) {
			t.Fatalf("cleared legacy logical slot read=%x, want zero after opt override clear", got)
		}
		sampleOpt := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, sampleCleared)
		if gotOpt, okOpt, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, sampleOpt); err != nil || !okOpt || !bytes.Equal(gotOpt, tcommon.Hash{31: 0xee}.Bytes()) {
			t.Fatalf("cleared slot opt row=(%x,%v,%v), want 0xee", gotOpt, okOpt, err)
		}
		var sampleSurviving tcommon.Hash
		binary.BigEndian.PutUint32(sampleSurviving[28:], 1)
		if got := s2.GetState(addr, sampleSurviving); got != (tcommon.Hash{31: 1}) {
			t.Fatalf("surviving slot read=%x, want 0x01", got)
		}
		ch2, err := s2.collectDomainChangesSince(mTx2, 3)
		if err != nil {
			t.Fatal(err)
		}
		// Expect mClears opt-row inserts + mClears legacy-row reversions to absent.
		if len(ch2) != mClears*2 {
			t.Fatalf("expected %d changes in Tx2, got %d", mClears*2, len(ch2))
		}
		if err := s2.FlushDomainChangesSince(mTx1, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("durable_absent_many_tombstones_collect_and_rollback", func(t *testing.T) {
		addr := testAddr(0xe5)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(testAddr(0xe6), corepb.AccountType_Normal)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		const nKeys = 200
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
		}
		for i := 0; i < nKeys; i++ {
			k := fmt.Sprintf("k-%03d", i)
			reader[TransactionAccessKey{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: k}] = []testTransactionVersion{
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("spec")}},
			}
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, tcommon.Hash{31: 2}, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		snap0 := s2.Snapshot()
		liveSlot := tcommon.Hash{31: 0x01}
		s2.SetState(addr, liveSlot, tcommon.Hash{31: 0x99})
		for i := 0; i < nKeys; i++ {
			if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("k-%03d", i))); err != nil {
				t.Fatal(err)
			}
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		// R10-P3-04: Verify the flushed synthetic owner index fixture actually exists
		// before verifying zero-work empty/unrelated flushes and cleanup on revert.
		if len(s2.changeSet.flushedSyntheticOwners) != 1 {
			t.Fatalf("expected 1 flushed synthetic owner, got %d", len(s2.changeSet.flushedSyntheticOwners))
		}
		if _, exists := s2.changeSet.flushedSyntheticOwners[addr]; !exists {
			t.Fatalf("expected %x in flushedSyntheticOwners", addr)
		}
		// R9-P3-01(b): 100 empty flushes + 50 unrelated-account flushes must
		// perform ZERO synthetic-owner disappearance checks.
		s2.changeSet.synthDisappearChecks = 0
		for i := 0; i < 100; i++ {
			emptyMark := s2.DomainChangeJournalMark()
			if err := s2.FlushDomainChangesSince(emptyMark, uint64(3+i)); err != nil {
				t.Fatal(err)
			}
		}
		unrelated := testAddr(0xe6)
		for i := 0; i < 50; i++ {
			mUnrel := s2.DomainChangeJournalMark()
			s2.AddBalance(unrelated, 1)
			if err := s2.FlushDomainChangesSince(mUnrel, uint64(103+i)); err != nil {
				t.Fatal(err)
			}
		}
		if s2.changeSet.synthDisappearChecks != 0 {
			t.Fatalf("empty/unrelated flushes performed %d synthetic disappearance checks, want 0", s2.changeSet.synthDisappearChecks)
		}
		// Full rollback to snap0 must evict the wrapper cleanly in O(N) time and
		// the next flush must emit the synthetic owner disappearance and clear the index.
		s2.RevertToSnapshot(snap0)
		if s2.AccountExists(addr) {
			t.Fatal("expected durable-absent wrapper evicted after full rollback to snap0")
		}
		mDisappear := s2.DomainChangeJournalMark()
		disappearCh, err := s2.collectDomainChangesSince(mDisappear, 200)
		if err != nil {
			t.Fatal(err)
		}
		s2.finishDomainChangeFlush()
		if s2.changeSet.synthDisappearChecks != 1 {
			t.Fatalf("post-rollback disappearance flush performed %d checks, want 1", s2.changeSet.synthDisappearChecks)
		}
		if len(s2.changeSet.flushedSyntheticOwners) != 0 {
			t.Fatalf("expected flushedSyntheticOwners cleaned up after disappearance, got %d", len(s2.changeSet.flushedSyntheticOwners))
		}
		sawDisappear := false
		for _, ch := range disappearCh {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr && ch.PrevExists && !ch.NextExists {
				sawDisappear = true
			}
		}
		if !sawDisappear {
			t.Fatalf("expected AccountLatest disappearance change for rolled-back synthetic owner, got %+v", disappearCh)
		}
	})
}

// Round-10 R9-P1-01: Non-versioned DeleteAccount and SelfDestruct must emit
// inverse restorations for previously flushed physical storage/KV rows discarded
// by Commit, while preserving the ContractRuntimeState exception (and still
// inverting a flushed ContractRuntimeState row if it was later deleted before
// account deletion).
func TestRound10_R9P101_NonVersionedDeleteAccountAndSelfDestructInvertFlushedKV(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{31: 0x19}
	vL := tcommon.Hash{31: 0xaa}
	vY := tcommon.Hash{31: 0xbb}

	t.Run("storage_then_DeleteAccount", func(t *testing.T) {
		addr := testAddr(0xf0)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetState(addr, slotK, vL)
		rowP := s1.LegacyTVMStorageRowKey(addr, slotK)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Block 2: Tx1 SetState(K, Y) + finalize + flush; Tx2 DeleteAccount + finalize + flush.
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		mTx1 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, vY)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}

		mTx2 := s2.DomainChangeJournalMark()
		s2.DeleteAccount(addr)
		s2.FinalizeTransaction()
		ch2, err := s2.collectDomainChangesSince(mTx2, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawInverseP := false
		for _, ch := range ch2 {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
				sawInverseP = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vL[:]) {
					t.Fatalf("Tx2 P inverse=(%x,%v)->(%x,%v), want Y->L", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
		if !sawInverseP {
			t.Fatal("Tx2 DeleteAccount omitted expected flushed storage inverse P: Y->L")
		}
		if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		// Historical Tx1 query MUST return Y (not L!).
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
			t.Fatalf("AsOf(Tx1) P=(%x,%v,%v), want Y=%x", got, ok, err, vY)
		}
		// Historical Tx2 query MUST return L (discarded write reverted on delete).
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
			t.Fatalf("AsOf(Tx2) P=(%x,%v,%v), want L=%x", got, ok, err, vL)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("kv_and_runtime_state_then_SelfDestruct_preserves_runtime_state", func(t *testing.T) {
		addr := testAddr(0xf1)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V0")); err != nil {
			t.Fatal(err)
		}
		if err := s1.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("S0")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx1: mutate Q -> V1 and ContractRuntimeState -> S1, flush.
		mTx1 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V1")); err != nil {
			t.Fatal(err)
		}
		if err := s2.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("S1")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}

		// Tx2: SelfDestruct -> FinalizeTransaction (calls DeleteAccount).
		mTx2 := s2.DomainChangeJournalMark()
		s2.SelfDestruct(addr)
		s2.FinalizeTransaction()
		// Failed publish must keep flushed tracking intact for retry.
		failPubErr := errors.New("injected tx2 publish failure")
		if err := s2.publishDomainChangesSince(&spyDomainChangePublisher{err: failPubErr}, mTx2, 3); !errors.Is(err, failPubErr) {
			t.Fatalf("expected injected publish failure, got %v", err)
		}
		// Retry succeeds cleanly; inspect Tx2 changes directly so we verify
		// Tx2 emits NO erroneous ContractRuntimeState inverse (R10-P3-04).
		tx2Spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(tx2Spy, mTx2, 3); err != nil {
			t.Fatal(err)
		}
		sawTx2QInverse := false
		for _, ch := range tx2Spy.changes {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractRuntimeState {
				t.Fatalf("Tx2 emitted erroneous ContractRuntimeState change on SelfDestruct: (%x,%v)->(%x,%v)",
					ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
				sawTx2QInverse = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, []byte("V1")) || !ch.NextExists || !bytes.Equal(ch.Next, []byte("V0")) {
					t.Fatalf("Tx2 Q inverse=(%q,%v)->(%q,%v), want V1->V0", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
		if !sawTx2QInverse {
			t.Fatal("Tx2 missing expected Q inverse V1->V0")
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(tx2Spy.changes); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		// Q: Tx1=V1, Tx2=V0 (inverted because Commit discards Q on delete).
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 2, 3); err != nil || !ok || !bytes.Equal(got, []byte("V1")) {
			t.Fatalf("AsOf(Tx1) Q=(%q,%v,%v), want V1", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 3, 3); err != nil || !ok || !bytes.Equal(got, []byte("V0")) {
			t.Fatalf("AsOf(Tx2) Q=(%q,%v,%v), want V0", got, ok, err)
		}
		// ContractRuntimeState survives SELFDESTRUCT/DeleteAccount: both Tx1 and Tx2 observe S1!
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey, 3, 3); err != nil || !ok || !bytes.Equal(got, []byte("S1")) {
			t.Fatalf("AsOf(Tx2) ContractRuntimeState=(%q,%v,%v), want S1", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil || !ok || !bytes.Equal(got, []byte("S1")) {
			t.Fatalf("latest ContractRuntimeState=(%q,%v,%v), want S1", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("deleted_runtime_state_still_inverts_on_DeleteAccount", func(t *testing.T) {
		addr := testAddr(0xf2)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("S0")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		mTx1 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey, []byte("S1")); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}
		mTx2 := s2.DomainChangeJournalMark()
		if err := s2.DeleteAccountKV(addr, kvdomains.ContractRuntimeState, contractStateKVKey); err != nil {
			t.Fatal(err)
		}
		s2.DeleteAccount(addr)
		if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey, 2, 3); err != nil || !ok || !bytes.Equal(got, []byte("S1")) {
			t.Fatalf("AsOf(Tx1) ContractRuntimeState=(%q,%v,%v), want S1", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractRuntimeState, contractStateKVKey, 3, 3); err != nil || !ok || !bytes.Equal(got, []byte("S0")) {
			t.Fatalf("AsOf(Tx2) ContractRuntimeState=(%q,%v,%v), want S0", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})
}

// Round-10 R9-P1-02: ResetAccountKV and SetCode on an unpublished synthetic
// owner (durable envelope absent, durable KVGeneration=1) must emit absent->next
// for AccountLatest and 1->next (not 2->next) for KVGeneration.
func TestRound10_R9P102_UnpublishedSyntheticOwnerResetAndSetCodeEmitExactPrev(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	codeC := []byte{0x60, 0x05, 0x60, 0x00, 0xf3}

	setupDeletedGen1 := func(t *testing.T, addr tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.DeleteAccount(addr)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r2
	}

	makeLiveGen2Reader := func(addr tcommon.Address) testTransactionVersionedReader {
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
		var gen2Buf [8]byte
		binary.BigEndian.PutUint64(gen2Buf[:], 2)
		return testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: gen2Buf[:]}},
			},
		}
	}

	t.Run("ResetAccountKV_unpublished_synthetic_owner", func(t *testing.T) {
		addr := testAddr(0xf3)
		disk, db, r2 := setupDeletedGen1(t, addr)
		reader := makeLiveGen2Reader(addr)

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
		m3 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(reader, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		// Still unpublished (no flush yet!): ResetAccountKV + SetAccountKV(R, W).
		if err := s3.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		ch3, err := s3.collectDomainChangesSince(m3, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc, sawGen := false, false
		for _, ch := range ch3 {
			if ch.Owner != addr {
				continue
			}
			switch ch.FlatDomain {
			case rawdb.StateFlatDomainAccountLatest:
				sawAcc = true
				if ch.PrevExists || len(ch.Prev) != 0 {
					t.Fatalf("AccountLatest Prev=(%x,%v), want absent", ch.Prev, ch.PrevExists)
				}
				if !ch.NextExists {
					t.Fatal("AccountLatest NextExists=false, want true")
				}
				fields, decErr := splitStateAccountV3(ch.Next)
				if decErr != nil || fields.accountKVGeneration != 3 {
					t.Fatalf("AccountLatest Next gen=%d err=%v, want 3", fields.accountKVGeneration, decErr)
				}
			case rawdb.StateFlatDomainKVGeneration:
				sawGen = true
				if !ch.PrevExists || len(ch.Prev) != 8 || binary.BigEndian.Uint64(ch.Prev) != 1 {
					t.Fatalf("KVGeneration Prev=(%x,%v), want (1,true)", ch.Prev, ch.PrevExists)
				}
				if !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 3 {
					t.Fatalf("KVGeneration Next=(%x,%v), want (3,true)", ch.Next, ch.NextExists)
				}
			}
		}
		if !sawAcc || !sawGen {
			t.Fatalf("missing expected changes: sawAcc=%v sawGen=%v", sawAcc, sawGen)
		}
		if err := s3.FlushDomainChangesSince(m3, 3); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		fwd, _ := New(r3, db)
		if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil || !ok || !bytes.Equal(got, []byte("W")) {
			t.Fatalf("forward R=(%q,%v,%v), want W", got, ok, err)
		}
		if _, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
			t.Fatalf("forward Q=(%v,%v), want absent", ok, err)
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
		if _, exists, _ := rawdb.ReadStateAccountLatest(disk, addr); exists {
			t.Fatal("unwind manufactured durable-absent account")
		}
		if gen, exists, _ := rawdb.ReadStateKVGeneration(disk, addr); !exists || gen != 1 {
			t.Fatalf("post-unwind KVGeneration=(%d,%v), want (1,true)", gen, exists)
		}
	})

	t.Run("SetCode_unpublished_synthetic_owner", func(t *testing.T) {
		addr := testAddr(0xf4)
		disk, db, r2 := setupDeletedGen1(t, addr)
		reader := makeLiveGen2Reader(addr)

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
		m3 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(reader, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		// Still unpublished: SetCode must emit AccountLatest absent->gen2+code and KVGeneration 1->2.
		s3.SetCode(addr, codeC)
		ch3, err := s3.collectDomainChangesSince(m3, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc, sawGen := false, false
		for _, ch := range ch3 {
			if ch.Owner != addr {
				continue
			}
			switch ch.FlatDomain {
			case rawdb.StateFlatDomainAccountLatest:
				sawAcc = true
				if ch.PrevExists || len(ch.Prev) != 0 {
					t.Fatalf("SetCode AccountLatest Prev=(%x,%v), want absent", ch.Prev, ch.PrevExists)
				}
				fields, decErr := splitStateAccountV3(ch.Next)
				if decErr != nil || fields.accountKVGeneration != 2 || tcommon.BytesToHash(fields.codeHash) != tcommon.Keccak256(codeC) {
					t.Fatalf("SetCode AccountLatest Next gen=%d codeHash=%x err=%v", fields.accountKVGeneration, fields.codeHash, decErr)
				}
			case rawdb.StateFlatDomainKVGeneration:
				sawGen = true
				if !ch.PrevExists || binary.BigEndian.Uint64(ch.Prev) != 1 || !ch.NextExists || binary.BigEndian.Uint64(ch.Next) != 2 {
					t.Fatalf("SetCode KVGeneration=(%x,%v)->(%x,%v), want 1->2", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
		if !sawAcc || !sawGen {
			t.Fatalf("SetCode missing expected changes: sawAcc=%v sawGen=%v", sawAcc, sawGen)
		}
		if err := s3.FlushDomainChangesSince(m3, 3); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
	})
}

// Round-10 R9-P1-04: Rolling back ResetAccountKV after unbind restores typed
// SetContract(M) intent; collection MUST schedule metadata reconciliation so
// physical ContractMetadata history is emitted and unwind leaves no orphan row.
func TestRound10_R9P104_ResetRollbackRestoresTypedSetContractAndReconcilesPhysicalHistory(t *testing.T) {
	addr := testAddr(0xf5)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "SpecMetaM", Version: 1}
	metaMBytes, err := statecodec.Marshal(metaM)
	if err != nil {
		t.Fatal(err)
	}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(testAddr(0xfa), corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
		},
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaMBytes}},
		},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(reader, 2)
	s2.SetContract(addr, metaM) // speculative no-op: typed intent only, no kvDirty row
	snap := s2.Snapshot()
	if err := s2.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	s2.RevertToSnapshot(snap)

	ch2, err := s2.collectDomainChangesSince(m2, 2)
	if err != nil {
		t.Fatal(err)
	}
	sawMetaInsert := false
	for _, ch := range ch2 {
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
			sawMetaInsert = true
			if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, metaMBytes) {
				t.Fatalf("ContractMetadata change=(%x,%v)->(%x,%v), want absent->M", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
	}
	if !sawMetaInsert {
		t.Fatal("missing physical ContractMetadata absent->M insertion after reset rollback")
	}
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	fwd, _ := New(r2, db)
	if got := fwd.GetContract(addr); got == nil || got.Name != "SpecMetaM" {
		t.Fatalf("forward metadata=%v, want SpecMetaM", got)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	if _, exists, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractMetadata, contractMetaKVKey); err != nil || exists {
		t.Fatalf("unwind raw ContractMetadata=(exists=%v, err=%v), want (false, nil)", exists, err)
	}
	if rebuiltAfter, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltAfter != r1 {
		t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuiltAfter.Hex(), err, r1.Hex())
	}
}

// Round-10 R9-P2-01: When a versioned reader supplies a lower generation (0)
// than durable live generation (1), explicit ResetAccountKV + Unbind MUST
// allocate a fresh namespace strictly newer than durable gen 1 (gen 2) so
// durable gen-1 rows remain isolated and MuHash + unwind match.
func TestRound10_R9P201_LowerSpeculativeGenExplicitResetAllocatesFreshNamespace(t *testing.T) {
	addr := testAddr(0xf6)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotP := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: live durable generation 1 with Q0=keep and P=A.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("keep")); err != nil {
		t.Fatal(err)
	}
	s1.SetState(addr, slotP, vA)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Reader supplies lower generation 0.
	acc0 := types.NewAccount(addr, corepb.AccountType_Contract)
	core0, _ := acc0.MarshalStorageCoreV4(addr)
	env0 := appendStateAccountV2Fields(nil, StateAccountVersion, core0, EmptyKVRoot, 0, tcommon.Hash{})
	var gen0Buf [8]byte
	readerGen0 := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env0}},
		},
		{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: gen0Buf[:]}},
		},
	}

	// Subcase 1: forward commit must advance to gen 2, isolating Q0 and P=A.
	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(readerGen0, 2)
	if err := s2.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, slotP, vB)
	s2.SetTransactionVersionedValueReader(nil, 0)
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if gen, ok, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !ok || gen != 2 {
		t.Fatalf("forward KVGeneration=(%d,%v,%v), want (2,true,nil)", gen, ok, err)
	}
	fwd, _ := New(r2, db)
	if _, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
		t.Fatalf("forward leaked gen-1 Q0: ok=%v err=%v", ok, err)
	}
	if got := fwd.GetState(addr, slotP); got != vB {
		t.Fatalf("forward GetState(P)=%x, want B=%x", got, vB)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	back, _ := New(r1, db)
	if got, ok, err := back.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || !ok || !bytes.Equal(got, []byte("keep")) {
		t.Fatalf("post-unwind Q0=(%q,%v,%v), want keep", got, ok, err)
	}
	if got := back.GetState(addr, slotP); got != vA {
		t.Fatalf("post-unwind GetState(P)=%x, want A=%x", got, vA)
	}
}

// Round-10 R9-P2-03: Reverting reconciliation staged during Unbind must restore
// the surviving pre-snapshot local SetContract(M) intent rather than overwriting
// it with durable metadata D.
func TestRound10_R9P203_RevertingReconciliationPreservesLocalSetContractM(t *testing.T) {
	addr := testAddr(0xf7)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	metaD := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD", Version: 1}
	metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "LocalM", Version: 1}
	metaM2 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "LocalM2", Version: 1}
	metaMBytes, err := statecodec.Marshal(metaM)
	if err != nil {
		t.Fatal(err)
	}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, metaD)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	readerM := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaMBytes}},
		},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(readerM, 2)
	s2.SetContract(addr, metaM) // identical to speculative M -> no kvDirty row yet
	snapS := s2.Snapshot()
	s2.SetTransactionVersionedValueReader(nil, 0) // reconciles D -> M
	s2.RevertToSnapshot(snapS)                    // reverts ONLY reconciliation!

	if got := s2.GetContract(addr); got == nil || got.Name != "LocalM" {
		t.Fatalf("after reverting reconciliation GetContract=%v, want LocalM (not durable DurableD)", got)
	}
	// A subsequent SetContract(M2) + revert must ALSO restore LocalM (not DurableD).
	snap2 := s2.Snapshot()
	s2.SetContract(addr, metaM2)
	s2.RevertToSnapshot(snap2)
	if got := s2.GetContract(addr); got == nil || got.Name != "LocalM" {
		t.Fatalf("after reverting SetContract(M2) GetContract=%v, want LocalM", got)
	}

	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	fwd, _ := New(r2, db)
	if got := fwd.GetContract(addr); got == nil || got.Name != "LocalM" {
		t.Fatalf("reopened metadata=%v, want LocalM", got)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	back, _ := New(r1, db)
	if got := back.GetContract(addr); got == nil || got.Name != "DurableD" {
		t.Fatalf("post-unwind metadata=%v, want DurableD", got)
	}
}

// Round-10 R9-P2-04: Direct Commit without temporal capture must also evict a
// non-qualifying durable-absent synthetic wrapper so retained AccountExists
// matches reopened AccountExists (false).
func TestRound10_R9P204_DirectCommitSyntheticDisappearanceEvictsRetainedWrapper(t *testing.T) {
	addr := testAddr(0xf8)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(testAddr(0xf9), corepb.AccountType_Normal)
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Normal)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
		},
	}

	s2, _ := New(r1, db)
	s2.SetTransactionVersionedValueReader(reader, 2)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	r2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if r2 != r1 {
		t.Fatalf("net-zero direct commit root=%s, want parent %s", r2.Hex(), r1.Hex())
	}
	reopened, _ := New(r2, db)
	if s2.AccountExists(addr) || reopened.AccountExists(addr) {
		t.Fatalf("AccountExists after direct commit: retained=%v reopened=%v, want false/false", s2.AccountExists(addr), reopened.AccountExists(addr))
	}
}

// Round-10 R9-P2-05: Rebinding an empty versioned reader in Tx2 after Tx1
// flushed an explicit created replacement at generation 1 must preserve
// generation 1 in Tx2's AccountLatest Prev envelope (not durable gen 0).
func TestRound10_R9P205_RebindAfterExplicitReplacementPreservesPublishedGenInTx2Prev(t *testing.T) {
	addr := testAddr(0xfa)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	codeC := []byte{0x60, 0x07, 0x60, 0x00, 0xf3}
	meta0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "OldGen0", Version: 0}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta0)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	tombstone := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1: tombstone -> CreateAccount(Normal) -> unbind -> flush gen 1.
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(tombstone, 2)
	s2.CreateAccount(addr, corepb.AccountType_Normal)
	s2.SetTransactionVersionedValueReader(nil, 0)
	ch1, err := s2.collectDomainChangesSince(mTx1, 2)
	if err != nil {
		t.Fatal(err)
	}
	var tx1Next []byte
	for _, ch := range ch1 {
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr && ch.NextExists {
			tx1Next = bytes.Clone(ch.Next)
		}
	}
	if len(tx1Next) == 0 {
		t.Fatal("Tx1 missing AccountLatest Next")
	}
	if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}

	// Tx2: bind empty reader -> SetCode(C) -> unbind -> collect & flush.
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	s2.SetCode(addr, codeC)
	s2.SetTransactionVersionedValueReader(nil, 0)
	ch2, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}
	sawTx2Acc := false
	for _, ch := range ch2 {
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
			sawTx2Acc = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1Next) {
				t.Fatalf("Tx2 AccountLatest Prev=%x (exists=%v), want exact Tx1 Next=%x", ch.Prev, ch.PrevExists, tx1Next)
			}
			fields, decErr := splitStateAccountV3(ch.Prev)
			if decErr != nil || fields.accountKVGeneration != 1 {
				t.Fatalf("Tx2 AccountLatest Prev gen=%d err=%v, want 1", fields.accountKVGeneration, decErr)
			}
		}
	}
	if !sawTx2Acc {
		t.Fatal("Tx2 missing AccountLatest change")
	}
	if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Historical AsOf(Tx1) AccountLatest MUST decode generation 1!
	if rawTx1, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !ok {
		t.Fatalf("AsOf(Tx1) AccountLatest=(%v,%v), want present", ok, err)
	} else if fields, decErr := splitStateAccountV3(rawTx1); decErr != nil || fields.accountKVGeneration != 1 {
		t.Fatalf("AsOf(Tx1) AccountLatest gen=%d err=%v, want 1", fields.accountKVGeneration, decErr)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-10 R9-P2-06: Commit while unresolved versioned-hidden overlays exist
// must fail closed without clearing dirty indexes or silently dropping hidden
// mutations; unbinding resolves them and lets Commit succeed cleanly.
func TestRound10_R9P206_BoundCommitWithHiddenOverlayFailsClosed(t *testing.T) {
	addr := testAddr(0xfb)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 1)
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	tombstone := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}
	s2.SetTransactionVersionedValueReader(tombstone, 2)
	if s2.AccountExists(addr) {
		t.Fatal("expected tombstone reader to hide account")
	}
	if _, err := s2.Commit(); err == nil {
		t.Fatal("expected Commit to fail closed while transactionVersionedHidden is non-empty")
	}
	// Unbind restores hidden overlay and allows clean Commit that deletes Q.
	s2.SetTransactionVersionedValueReader(nil, 0)
	r2, err := s2.Commit()
	if err != nil {
		t.Fatalf("commit after unbind failed: %v", err)
	}
	fwd, _ := New(r2, db)
	if _, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
		t.Fatalf("after unbind+commit Q=(%v,%v), want deleted", ok, err)
	}
}

// Round-10 R9-P2-08: When Tx1 writes K=Y under layout A and switches to layout B
// without flushing, a fresh Tx2 mark clearing K via optB(K)=X must derive Tx2's
// entry row from the active layout B (emitting B.P: Y->absent and leaving A.P
// untouched rather than using stale first-write origin row A.P).
func TestRound10_R9P208_EarlierUnflushedLayoutRelocationUsesActiveEntryLayoutForTx2(t *testing.T) {
	addr := testAddr(0xfc)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{0: 0x01, 31: 0x77}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 0}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x34}, 32), Version: 0}
	vL := tcommon.Hash{31: 0x10}
	vY := tcommon.Hash{31: 0x22}
	vX := tcommon.Hash{31: 0x44}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, metaA)
	rowAP := s1.LegacyTVMStorageRowKey(addr, slotK)
	s1.SetState(addr, slotK, vL)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Unflushed Tx1: SetState(K, Y) under layout A, then switch to layout B.
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slotK, vY)
	s2.SetContract(addr, metaB)
	rowBP := s2.LegacyTVMStorageRowKey(addr, slotK)
	addrHashB, _, _ := s2.resolveStorageLayout(addr)
	optBK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashB, slotK)
	s2.FinalizeTransaction()
	ch1, err := s2.collectDomainChangesSince(mTx1, 2)
	if err != nil {
		t.Fatal(err)
	}
	// R10-P3-04: Assert Tx1's relocation transitions directly (ContractMetadata A->B,
	// B.P absent->Y, and no spurious A.P change since A.P stays L at Tx1 exit).
	metaABytes, _ := statecodec.Marshal(metaA)
	metaBBytes, _ := statecodec.Marshal(metaB)
	sawTx1Meta, sawTx1BP := false, false
	for _, ch := range ch1 {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr {
			continue
		}
		if ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
			sawTx1Meta = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, metaABytes) || !ch.NextExists || !bytes.Equal(ch.Next, metaBBytes) {
				t.Fatalf("Tx1 ContractMetadata=(%x,%v)->(%x,%v), want metaA->metaB", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
		if ch.Domain == kvdomains.ContractStorage {
			if bytes.Equal(ch.Key, rowAP[:]) {
				t.Fatalf("Tx1 emitted spurious net-zero A.P change (%x,%v)->(%x,%v)", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			if bytes.Equal(ch.Key, rowBP[:]) {
				sawTx1BP = true
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vY[:]) {
					t.Fatalf("Tx1 B.P=(%x,%v)->(%x,%v), want absent->Y", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
	}
	if !sawTx1Meta || !sawTx1BP {
		t.Fatalf("Tx1 missing expected relocation changes: sawMeta=%v sawBP=%v", sawTx1Meta, sawTx1BP)
	}

	// Fresh Tx2 mark (Tx1 unflushed): write optB(K) = X -> clears K under layout B.
	mTx2 := s2.DomainChangeJournalMark()
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optBK, vX[:]); err != nil {
		t.Fatal(err)
	}
	s2.FinalizeTransaction()
	ch2, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}

	sawBP, sawOptBK := false, false
	for _, ch := range ch2 {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
			continue
		}
		if bytes.Equal(ch.Key, rowAP[:]) {
			t.Fatalf("Tx2 emitted spurious stale A.P change (%x,%v)->(%x,%v)", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
		}
		if bytes.Equal(ch.Key, rowBP[:]) {
			sawBP = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || ch.NextExists {
				t.Fatalf("Tx2 B.P=(%x,%v)->(%x,%v), want Y->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
		if bytes.Equal(ch.Key, optBK) {
			sawOptBK = true
			if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vX[:]) {
				t.Fatalf("Tx2 optB(K)=(%x,%v)->(%x,%v), want absent->X", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
	}
	if !sawBP || !sawOptBK {
		t.Fatalf("Tx2 missing expected changes: sawBP=%v sawOptBK=%v", sawBP, sawOptBK)
	}

	pub := defaultStateDomainChangeRunner(disk)
	if err := pub.PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishStateDomainChanges(ch2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-10 R9-P2-09: scrubJournalForVersionedUnbind must NOT set
// needDurablePrev=true on a prevDirty *storageChange whose before-image came
// from an authoritative earlier local dirty write Y (not a speculative read).
func TestRound10_R9P209_JournalScrubPreservesPrevDirtyLogicalBeforeImage(t *testing.T) {
	addr := testAddr(0xfd)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{31: 0x31}
	vL := tcommon.Hash{31: 0x10}
	vY := tcommon.Hash{31: 0x22}
	vZ := tcommon.Hash{31: 0x33}
	vX := tcommon.Hash{31: 0x44}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	rowP := s1.LegacyTVMStorageRowKey(addr, slotK)
	addrHash, _, _ := s1.resolveStorageLayout(addr)
	optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
	s1.SetState(addr, slotK, vL)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1 (unflushed): SetState(K, Y) + finalize.
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slotK, vY)
	s2.FinalizeTransaction()
	ch1, err := s2.collectDomainChangesSince(mTx1, 2)
	if err != nil {
		t.Fatal(err)
	}

	// Fresh Tx2 mark: bind empty reader -> SetState(K, Z) -> SetAccountKV(opt(K), X) -> unbind.
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	s2.SetState(addr, slotK, vZ)
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK, vX[:]); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	ch2, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}

	sawP, sawOpt := false, false
	for _, ch := range ch2 {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
			continue
		}
		if bytes.Equal(ch.Key, rowP[:]) {
			sawP = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vL[:]) {
				t.Fatalf("Tx2 P=(%x,%v)->(%x,%v), want Y->L", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
		if bytes.Equal(ch.Key, optK) {
			sawOpt = true
			if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vX[:]) {
				t.Fatalf("Tx2 opt(K)=(%x,%v)->(%x,%v), want absent->X", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
	}
	if !sawP || !sawOpt {
		t.Fatalf("Tx2 missing expected changes: sawP=%v sawOpt=%v", sawP, sawOpt)
	}

	pub := defaultStateDomainChangeRunner(disk)
	if err := pub.PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishStateDomainChanges(ch2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 2, 3); err != nil || !ok || !bytes.Equal(got, vY[:]) {
		t.Fatalf("AsOf(Tx1) P=(%x,%v,%v), want Y=%x", got, ok, err, vY)
	}
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 3, 3); err != nil || !ok || !bytes.Equal(got, vL[:]) {
		t.Fatalf("AsOf(Tx2) P=(%x,%v,%v), want L=%x", got, ok, err, vL)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
}

// Round-10 R9-P2-10: Replacement generation rebasing on unbind must also rebase
// buffered storage-preimage records (both legacy 32B and optimized 48B) so the
// previous durable generation-0 reverse mapping is never overwritten.
func TestRound10_R9P210_ReplacementGenRebasingRebasesBufferedStoragePreimages(t *testing.T) {
	addr := testAddr(0xfe)
	// Two unsalted V0 aliases sharing low 16 bytes -> same physical legacy row P.
	slotK1 := tcommon.Hash{0: 0x01, 31: 0x55}
	slotK2 := tcommon.Hash{0: 0x02, 31: 0x55}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: durable gen-0 reverse mapping P -> K1.
	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetState(addr, slotK1, vA)
	rowP := s1.LegacyTVMStorageRowKey(addr, slotK1)
	if rowP != s1.LegacyTVMStorageRowKey(addr, slotK2) {
		t.Fatal("expected V0 collision between slotK1 and slotK2")
	}
	addrHash, _, _ := s1.resolveStorageLayout(addr)
	optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK2)
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, rowP[:]); err != nil || !ok || got != slotK1 {
		t.Fatalf("initial gen-0 preimage=(%x,%v,%v), want K1=%x", got, ok, err, slotK1)
	}

	// Block 2: bind tombstone -> create replacement -> write K2 (buffers gen-0 legacy & opt preimages) -> unbind (rebases 0->1) -> Commit.
	tombstone := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}
	s2, _ := New(r1, db)
	s2.SetTransactionVersionedValueReader(tombstone, 2)
	s2.CreateAccount(addr, corepb.AccountType_Contract)
	s2.SetState(addr, slotK2, vB)
	s2.RecordContractStoragePreimage(addr, optK2, slotK2)
	s2.SetTransactionVersionedValueReader(nil, 0)
	if _, err := s2.Commit(); err != nil {
		t.Fatal(err)
	}

	// Durable gen-0 reverse mapping P -> K1 MUST remain untouched!
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, rowP[:]); err != nil || !ok || got != slotK1 {
		t.Fatalf("gen-0 preimage corrupted=(%x,%v,%v), want K1=%x", got, ok, err, slotK1)
	}
	// Gen-1 reverse mappings for both legacy P and optimized optK2 MUST map to K2,
	// and neither stale gen-0 nor double-shifted gen-2 opt records may exist (R10-P3-04).
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, rowP[:]); err != nil || !ok || got != slotK2 {
		t.Fatalf("gen-1 legacy preimage=(%x,%v,%v), want K2=%x", got, ok, err, slotK2)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK2); err != nil || !ok || got != slotK2 {
		t.Fatalf("gen-1 opt preimage=(%x,%v,%v), want K2=%x", got, ok, err, slotK2)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK2); err != nil || ok {
		t.Fatalf("stale gen-0 opt preimage=(%x,%v,%v), want absent", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, optK2); err != nil || ok {
		t.Fatalf("double-shifted gen-2 opt preimage=(%x,%v,%v), want absent", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, rowP[:]); err != nil || ok {
		t.Fatalf("double-shifted gen-2 legacy preimage=(%x,%v,%v), want absent", got, ok, err)
	}
}

// Round-10 R9-P2-11: A generation-read failure during creation must abort
// before journaling or installing a gen-0 object, and error-returning setters
// like SetAccountKV must propagate the error instead of returning nil.
func TestRound10_R9P211_GenerationReadFailureBlocksCreateAndSetAccountKVReturnsError(t *testing.T) {
	injectedErr := errors.New("injected kv-generation read failure")

	for _, mode := range []string{"SetAccountKV", "CreateAccount"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xff)
			genKey := rawdb.StateKVGenerationCommitmentKey(addr)
			baseDisk := ethrawdb.NewMemoryDatabase()
			var armed atomic.Bool
			faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: genKey, armed: &armed, err: injectedErr}
			db := NewDatabase(faultDisk)
			t.Cleanup(func() { _ = db.Close() })

			// Seed durable absent envelope + durable generation counter 1.
			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}
			s2, _ := New(r1, db)
			s2.DeleteAccount(addr)
			r2, err := s2.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s3, _ := New(r2, db)
			jLenBefore := s3.journal.length()
			armed.Store(true)
			if mode == "SetAccountKV" {
				err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V"))
				if !errors.Is(err, injectedErr) {
					t.Fatalf("SetAccountKV returned %v, want error wrapping %v", err, injectedErr)
				}
			} else {
				if acc := s3.CreateAccount(addr, corepb.AccountType_Normal); acc != nil {
					t.Fatalf("CreateAccount returned non-nil account %v despite generation read failure", acc)
				}
			}
			armed.Store(false)

			if !errors.Is(s3.Error(), injectedErr) {
				t.Fatalf("sticky s3.Error()=%v, want %v", s3.Error(), injectedErr)
			}
			if s3.stateObjects[addr] != nil {
				t.Fatalf("generation read failure still installed stateObject at gen=%d", s3.stateObjects[addr].accountKVGeneration)
			}
			if s3.journal.length() != jLenBefore {
				t.Fatalf("generation read failure still appended %d journal entries", s3.journal.length()-jLenBefore)
			}
		})
	}
}

// Round-10 R9-P3-01: Verify deterministic O(K_addr) secondary-index bounds for
// synthetic-owner eviction, empty flushes, and ResetAccountKV cleanup across
// many published synthetic owners and many global flushed KV rows.
func TestRound10_R9P301_IndexedFlushedKVEvictionAndResetScaling(t *testing.T) {
	const (
		nOwners      = 80
		rowsPerOwner = 10
		evictOwners  = 40
		resetOwners  = 10
	)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(testAddr(0x01), corepb.AccountType_Normal)
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	owners := make([]tcommon.Address, nOwners)
	reader := testTransactionVersionedReader{}
	for i := 0; i < nOwners; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[19] = 0x77
		addr[20] = byte(i + 1)
		owners[i] = addr
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		reader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env}},
		}
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, tcommon.Hash{31: 2}, 2, 1000)
	txNum := uint64(2)

	// Publish nOwners synthetic owners, each with rowsPerOwner KV rows (= 800 global flushed rows).
	for i := 0; i < nOwners; i++ {
		m := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		for k := 0; k < rowsPerOwner; k++ {
			if err := s2.SetAccountKV(owners[i], kvdomains.AccountResourceAux, []byte(fmt.Sprintf("k-%02d", k)), []byte("val")); err != nil {
				t.Fatal(err)
			}
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m, txNum); err != nil {
			t.Fatal(err)
		}
		txNum++
	}

	// 1. 100 empty flushes must do ZERO synthetic-owner disappearance checks.
	s2.changeSet.synthDisappearChecks = 0
	for i := 0; i < 100; i++ {
		m := s2.DomainChangeJournalMark()
		if err := s2.FlushDomainChangesSince(m, txNum); err != nil {
			t.Fatal(err)
		}
		txNum++
	}
	if s2.changeSet.synthDisappearChecks != 0 {
		t.Fatalf("100 empty flushes did %d synthetic disappearance checks, want 0", s2.changeSet.synthDisappearChecks)
	}

	// 2. Evict evictOwners synthetic owners while bound -> unbind -> flush:
	// secondary index visits must scale with evictOwners*rowsPerOwner (<= 2*400),
	// NOT quadratic evictOwners*(nOwners*rowsPerOwner) (= 32,000), and must emit
	// exact KV + synthetic-owner disappearances and shrink index cardinalities.
	s2.changeSet.flushedKVLookupVisits = 0
	s2.changeSet.synthDisappearChecks = 0
	evictKVInverses := 0
	evictAccDisappears := 0
	for i := 0; i < evictOwners; i++ {
		m := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(reader, 2)
		for k := 0; k < rowsPerOwner; k++ {
			if err := s2.DeleteAccountKV(owners[i], kvdomains.AccountResourceAux, []byte(fmt.Sprintf("k-%02d", k))); err != nil {
				t.Fatal(err)
			}
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, m, txNum); err != nil {
			t.Fatal(err)
		}
		for _, ch := range spy.changes {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == owners[i] && ch.PrevExists && !ch.NextExists {
				evictKVInverses++
			}
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == owners[i] && ch.PrevExists && !ch.NextExists {
				evictAccDisappears++
			}
		}
		txNum++
	}
	if evictKVInverses != evictOwners*rowsPerOwner {
		t.Fatalf("evicting %d owners emitted %d KV inverses, want %d", evictOwners, evictKVInverses, evictOwners*rowsPerOwner)
	}
	if evictAccDisappears != evictOwners {
		t.Fatalf("evicting %d owners emitted %d AccountLatest disappearances, want %d", evictOwners, evictAccDisappears, evictOwners)
	}
	maxEvictVisits := uint64(evictOwners * rowsPerOwner * 2)
	if s2.changeSet.flushedKVLookupVisits < uint64(evictOwners*rowsPerOwner) || s2.changeSet.flushedKVLookupVisits > maxEvictVisits {
		t.Fatalf("evicting %d synthetic owners visited %d flushedKV entries, outside [%d,%d]",
			evictOwners, s2.changeSet.flushedKVLookupVisits, evictOwners*rowsPerOwner, maxEvictVisits)
	}
	if s2.changeSet.synthDisappearChecks != evictOwners {
		t.Fatalf("evicting %d synthetic owners checked %d owners, want exactly %d",
			evictOwners, s2.changeSet.synthDisappearChecks, evictOwners)
	}
	wantRemainingAfterEvict := nOwners - evictOwners
	if len(s2.changeSet.flushedSyntheticOwners) != wantRemainingAfterEvict ||
		len(s2.changeSet.flushedKVByAddrGen) != wantRemainingAfterEvict ||
		len(s2.changeSet.flushedPhysicalKV) != wantRemainingAfterEvict*rowsPerOwner {
		t.Fatalf("post-evict cardinalities synth=%d byAddrGen=%d physKV=%d, want %d/%d/%d",
			len(s2.changeSet.flushedSyntheticOwners), len(s2.changeSet.flushedKVByAddrGen), len(s2.changeSet.flushedPhysicalKV),
			wantRemainingAfterEvict, wantRemainingAfterEvict, wantRemainingAfterEvict*rowsPerOwner)
	}

	// 3. ResetAccountKV on resetOwners remaining owners: secondary index visits
	// must scale strictly with resetOwners*rowsPerOwner (<= 2*100), emitting
	// every KV inverse and shrinking flushedPhysicalKV / flushedKVByAddrGen.
	s2.changeSet.flushedKVLookupVisits = 0
	resetKVInverses := 0
	for i := evictOwners; i < evictOwners+resetOwners; i++ {
		m := s2.DomainChangeJournalMark()
		if err := s2.ResetAccountKV(owners[i]); err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, m, txNum); err != nil {
			t.Fatal(err)
		}
		for _, ch := range spy.changes {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == owners[i] && ch.PrevExists && !ch.NextExists {
				resetKVInverses++
			}
		}
		txNum++
	}
	if resetKVInverses != resetOwners*rowsPerOwner {
		t.Fatalf("resetting %d owners emitted %d KV inverses, want %d", resetOwners, resetKVInverses, resetOwners*rowsPerOwner)
	}
	maxResetVisits := uint64(resetOwners * rowsPerOwner * 2)
	if s2.changeSet.flushedKVLookupVisits < uint64(resetOwners*rowsPerOwner) || s2.changeSet.flushedKVLookupVisits > maxResetVisits {
		t.Fatalf("resetting %d owners visited %d flushedKV entries, outside [%d,%d]",
			resetOwners, s2.changeSet.flushedKVLookupVisits, resetOwners*rowsPerOwner, maxResetVisits)
	}
	wantRemainingAfterReset := wantRemainingAfterEvict - resetOwners
	if len(s2.changeSet.flushedKVByAddrGen) != wantRemainingAfterReset ||
		len(s2.changeSet.flushedPhysicalKV) != wantRemainingAfterReset*rowsPerOwner {
		t.Fatalf("post-reset cardinalities byAddrGen=%d physKV=%d, want %d/%d",
			len(s2.changeSet.flushedKVByAddrGen), len(s2.changeSet.flushedPhysicalKV),
			wantRemainingAfterReset, wantRemainingAfterReset*rowsPerOwner)
	}
}

// Round-11 R10-P1-01: Ordinary metadata rollback with no versioned reader must
// use the immutable per-object typed checkpoint (contractMetaEncoded) instead
// of a global reconciliation flag or mutated GetContract pointer, and must
// preserve explicit SetContract(nil) intent cleanly.
func TestRound11_R10P101_OrdinaryMetadataRollbackImmutableCheckpoint(t *testing.T) {
	t.Run("noop_setcontract_reconcile_flag_and_mutated_pointer_rollback", func(t *testing.T) {
		addr := testAddr(0xb1)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		metaD := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD"}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaD)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// No versioned reader at all!
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		// Step 2: Identical-bytes SetContract(D) leaves kvDirty absent while setting contractMetaDirty=true.
		s2.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD"})
		if _, dirty := s2.stateObjects[addr].kvDirty[contractMetaCompositeKey]; dirty {
			t.Fatal("expected identical-bytes SetContract(D) to leave physical kvDirty absent")
		}
		// Step 3: Snapshot A -> unrelated balance change -> revert A sets global needContractMetaReconcile.
		snapA := s2.Snapshot()
		s2.AddBalance(addr, 10)
		s2.RevertToSnapshot(snapA)
		if !s2.needContractMetaReconcile {
			t.Fatal("expected revert A to set needContractMetaReconcile")
		}
		// Step 4: Snapshot B -> mutate GetContract pointer in place to X -> SetContract(m) -> revert B.
		snapB := s2.Snapshot()
		m := s2.GetContract(addr)
		if m == nil || m.Name != "DurableD" {
			t.Fatalf("before mutation GetContract=%v, want DurableD", m)
		}
		m.Name = "RevertedEditX"
		s2.SetContract(addr, m)
		if got := s2.GetContract(addr); got == nil || got.Name != "RevertedEditX" {
			t.Fatalf("before revert B GetContract=%v, want RevertedEditX", got)
		}
		s2.RevertToSnapshot(snapB)
		if got := s2.GetContract(addr); got == nil || got.Name != "DurableD" {
			t.Fatalf("after revert B GetContract=%v, want DurableD (reverted edit leaked)", got)
		}
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if r2 != r1 {
			t.Fatalf("net-noop block changed commitment root from %s to %s", r1.Hex(), r2.Hex())
		}
		fwd, _ := New(r2, db)
		if got := fwd.GetContract(addr); got == nil || got.Name != "DurableD" {
			t.Fatalf("reopened GetContract=%v, want DurableD", got)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("explicit_nil_intent_rollback_and_abi_deletion", func(t *testing.T) {
		addr := testAddr(0xb2)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		metaD := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD"}
		abiD := &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "fn"}}}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaD)
		if err := s1.WriteContractABI(addr, abiD); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// SetContract(nil) -> Snapshot -> SetContract(X) -> Revert -> Commit must delete both metadata & ABI.
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.SetContract(addr, nil)
		snap := s2.Snapshot()
		s2.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "TempX"})
		s2.RevertToSnapshot(snap)
		if got := s2.GetContract(addr); got != nil {
			t.Fatalf("after revert to explicit nil GetContract=%v, want nil", got)
		}
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		fwd, _ := New(r2, db)
		if got := fwd.GetContract(addr); got != nil {
			t.Fatalf("reopened GetContract=%v, want nil", got)
		}
		if gotABI := fwd.ReadContractABI(addr); gotABI != nil {
			t.Fatalf("reopened ReadContractABI=%v, want nil", gotABI)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
		}
	})
}

// Round-11 R10-P1-02: A second DeleteAccount + CreateAccount under a tombstone
// reader must not defeat rebasing of the first replacement incarnation.
// Reverting to the snapshot before DeleteAccount must restore generation 1
// (dirty=true), keeping durable gen-0 metadata, ABI, and storage isolated.
func TestRound11_R10P102_SecondRecreationRebasesFirstAndSecondIncarnations(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slot := tcommon.Hash{31: 0x07}
	v0 := tcommon.Hash{31: 0xaa}

	for _, revertToFirst := range []bool{true, false} {
		name := "revert_to_first_replacement"
		if !revertToFirst {
			name = "commit_second_replacement"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xb3)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			// Block 1: Durable generation 0 with metadata, ABI, and storage, and NO generation counter.
			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "Gen0Contract"})
			if err := s1.WriteContractABI(addr, &contractpb.SmartContract_ABI{Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "gen0fn"}}}); err != nil {
				t.Fatal(err)
			}
			s1.SetState(addr, slot, v0)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}
			if _, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || exists {
				t.Fatalf("expected no durable generation counter before block 2, exists=%v err=%v", exists, err)
			}

			// Block 2: Bind tombstone -> CreateAccount (gen 0) -> Snapshot S -> DeleteAccount -> CreateAccount (gen 1) -> Unbind.
			tombstone := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(tombstone, 2)
			s2.CreateAccount(addr, corepb.AccountType_Normal)
			snapS := s2.Snapshot()
			s2.DeleteAccount(addr)
			s2.CreateAccount(addr, corepb.AccountType_Normal)
			s2.SetTransactionVersionedValueReader(nil, 0)

			wantGen := uint64(2)
			if revertToFirst {
				wantGen = 1
				s2.RevertToSnapshot(snapS)
			}
			if got := s2.stateObjects[addr].accountKVGeneration; got != wantGen {
				t.Fatalf("surviving replacement generation=%d, want %d", got, wantGen)
			}
			if !s2.stateObjects[addr].accountKVGenerationDirty {
				t.Fatal("expected surviving replacement accountKVGenerationDirty=true")
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			if genRow, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || genRow != wantGen {
				t.Fatalf("durable KVGeneration=(%d,%v,%v), want (%d,true,nil)", genRow, exists, err, wantGen)
			}

			// Reopen must NOT expose any durable gen-0 metadata, ABI, or storage.
			fwd, _ := New(r2, db)
			if !fwd.AccountExists(addr) {
				t.Fatal("reopened replacement account missing")
			}
			if gotMeta := fwd.GetContract(addr); gotMeta != nil {
				t.Fatalf("reopened leaked durable gen-0 metadata: %v", gotMeta)
			}
			if gotABI := fwd.ReadContractABI(addr); gotABI != nil {
				t.Fatalf("reopened leaked durable gen-0 ABI: %v", gotABI)
			}
			if gotSlot := fwd.GetState(addr, slot); gotSlot != (tcommon.Hash{}) {
				t.Fatalf("reopened leaked durable gen-0 storage: %x", gotSlot)
			}

			// Unwind back to Block 1 must restore durable gen-0 contract cleanly.
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
				t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
			}
			back, _ := New(r1, db)
			if gotMeta := back.GetContract(addr); gotMeta == nil || gotMeta.Name != "Gen0Contract" {
				t.Fatalf("post-unwind metadata=%v, want Gen0Contract", gotMeta)
			}
			if gotABI := back.ReadContractABI(addr); gotABI == nil || len(gotABI.Entrys) != 1 || gotABI.Entrys[0].Name != "gen0fn" {
				t.Fatalf("post-unwind ABI=%v, want gen0fn", gotABI)
			}
			if gotSlot := back.GetState(addr, slot); gotSlot != v0 {
				t.Fatalf("post-unwind storage=%x, want %x", gotSlot, v0)
			}
		})
	}
}

// Round-11 R10-P1-03: Direct rebinding (R1 -> R2 with no intervening account
// read -> Unbind) on a retained durable-absent wrapper with material KV writes
// must recompute the effective durable generation (durableGen + 1 = 1) on final
// detach instead of publishing into deleted generation 0.
func TestRound11_R10P103_DirectRebindRecomputesDurableAbsentGenerationOnFinalDetach(t *testing.T) {
	addr := testAddr(0xb4)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Create account with Q=V in generation 0.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Block 2: DeleteAccount -> durable account absent, durable generation counter 0, old gen 0 still holds Q=V.
	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.DeleteAccount(addr)
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}
	if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 0 {
		t.Fatalf("expected durable counter 0 after delete, got (%d,%v,%v)", gen, exists, err)
	}

	// Block 3: Bind R1 reporting live gen-1 account -> SetAccountKV(R, W) -> Rebind directly to R2
	// with NO intervening account read -> Unbind -> Flush -> Commit -> Reopen.
	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
	r1Live := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
		},
	}
	r2Empty := testTransactionVersionedReader{}

	s3, _ := New(r2, db)
	s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
	m3 := s3.DomainChangeJournalMark()
	s3.SetTransactionVersionedValueReader(r1Live, 2)
	if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	// Direct rebind to R2 with NO intervening account read, then final detach.
	s3.SetTransactionVersionedValueReader(r2Empty, 3)
	s3.SetTransactionVersionedValueReader(nil, 0)

	if obj := s3.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
		t.Fatalf("after direct rebind+detach obj=%v gen=%v, want generation 1", obj, func() uint64 {
			if obj == nil {
				return 999
			}
			return obj.accountKVGeneration
		}())
	}
	if err := s3.FlushDomainChangesSince(m3, 3); err != nil {
		t.Fatal(err)
	}
	r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
	}
	if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 1 {
		t.Fatalf("durable KVGeneration=(%d,%v,%v), want (1,true,nil)", gen, exists, err)
	}

	fwd, _ := New(r3, db)
	if !fwd.AccountExists(addr) {
		t.Fatal("reopened synthetic owner missing")
	}
	if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil || !ok || !bytes.Equal(got, []byte("W")) {
		t.Fatalf("reopened R=(%q,%v,%v), want W", got, ok, err)
	}
	if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
		t.Fatalf("reopened leaked deleted gen-0 Q=(%q,%v,%v), want absent", got, ok, err)
	}

	u2, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, TxNum: 2},
		r2,
	)
	if err != nil || u2 != r2 {
		t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r2.Hex())
	}
	back, _ := New(r2, db)
	if back.AccountExists(addr) {
		t.Fatal("post-unwind expected durable absent account")
	}
	if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 0 {
		t.Fatalf("post-unwind KVGeneration=(%d,%v,%v), want (0,true,nil)", gen, exists, err)
	}
}

// Round-11 R10-P1-04: When Tx1 deletes durable Q=V and flushes (V -> absent),
// and Tx2 hides the deletion-only wrapper behind a tombstone reader, creates a
// surviving replacement (rebased to gen 1 on unbind), flushes, and commits, Tx2
// MUST emit the gen-0 inverse restoration (absent -> V) so AsOf(Tx1) observes
// deletion and unwind restores Block 1 cleanly.
func TestRound11_R10P104_SuccessfulHiddenReplacementEmitsFlushedDeletionInverse(t *testing.T) {
	addr := testAddr(0xb5)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Durable generation 0 contains Q=V, no generation counter.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1: DeleteAccountKV(Q) -> Flush (V -> absent).
	mTx1 := s2.DomainChangeJournalMark()
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}

	// Tx2: Bind tombstone -> AccountExists hides deletion-only wrapper -> CreateAccount(Normal) -> Unbind.
	mTx2 := s2.DomainChangeJournalMark()
	tombstone := testTransactionVersionedReader{
		{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: false}},
		},
	}
	s2.SetTransactionVersionedValueReader(tombstone, 3)
	if s2.AccountExists(addr) {
		t.Fatal("expected tombstone reader to hide account")
	}
	if s2.transactionVersionedHidden[addr] == nil {
		t.Fatal("expected deletion-only wrapper stored in transactionVersionedHidden")
	}
	s2.CreateAccount(addr, corepb.AccountType_Normal)
	s2.SetTransactionVersionedValueReader(nil, 0)
	if got := s2.stateObjects[addr].accountKVGeneration; got != 1 {
		t.Fatalf("expected replacement rebased to generation 1, got %d", got)
	}

	tx2Spy := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(tx2Spy, mTx2, 3); err != nil {
		t.Fatal(err)
	}
	sawGen0QInverse := false
	for _, ch := range tx2Spy.changes {
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Generation == 0 &&
			ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
			sawGen0QInverse = true
			if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, []byte("V")) {
				t.Fatalf("Tx2 gen-0 Q inverse=(%q,%v)->(%q,%v), want absent->V", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
	}
	if !sawGen0QInverse {
		t.Fatalf("Tx2 missing gen-0 Q inverse restoration (absent->V); changes=%+v", tx2Spy.changes)
	}
	if len(s2.changeSet.flushedPhysicalKV) != 0 || len(s2.changeSet.flushedKVByAddrGen) != 0 {
		t.Fatalf("expected flushed gen-0 tracking cleared after displacement publish, got phys=%d byAG=%d",
			len(s2.changeSet.flushedPhysicalKV), len(s2.changeSet.flushedKVByAddrGen))
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(tx2Spy.changes); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Historical AsOf(Tx1) MUST observe Tx1's successfully published deletion (absent), NOT V!
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 2, 3); err != nil || ok {
		t.Fatalf("AsOf(Tx1) gen-0 Q=(%q,%v,%v), want absent", got, ok, err)
	}
	// Latest physical gen-0 disk row stays V (untouched by gen-1 replacement).
	if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(got, []byte("V")) {
		t.Fatalf("latest gen-0 Q=(%q,%v,%v), want V", got, ok, err)
	}
	// Unwind back to Block 1 restores durable gen-0 Q=V and parent commitment.
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
		t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
	}
}

// Round-11 R10-P2-01: Copying a StateDB (Copy or CopyBlockExecutionBase) that
// has an unflushed speculative ResetAccountKV (or CreateAccount) before detach
// must retain generation provenance and rebase the copy strictly past durable
// generation 1 (allocating gen 2) on detach, commit, and reopen.
func TestRound11_R10P201_CopiedPendingResetAndCreateRebaseOnDetach(t *testing.T) {
	slotP := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	for _, copyKind := range []string{"Copy", "CopyBlockExecutionBase"} {
		t.Run(copyKind, func(t *testing.T) {
			addr := testAddr(0xb6)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			// Durable generation 1 contains Q0 and P=A.
			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("gen1-old")); err != nil {
				t.Fatal(err)
			}
			s1.SetState(addr, slotP, vA)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			// Speculative reader reports lower generation 0.
			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
			reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}},
				},
			}

			s2, _ := New(r1, db)
			s2.SetTransactionVersionedValueReader(reader, 2)
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.SetState(addr, slotP, vB)

			var cp *StateDB
			if copyKind == "Copy" {
				cp, err = s2.Copy()
			} else {
				cp, err = s2.CopyBlockExecutionBase()
			}
			if err != nil {
				t.Fatal(err)
			}
			// Detach, commit, and reopen the copy.
			cp.SetTransactionVersionedValueReader(nil, 0)
			if got := cp.stateObjects[addr].accountKVGeneration; got != 2 {
				t.Fatalf("%s after detach generation=%d, want 2", copyKind, got)
			}
			r2, err := cp.Commit()
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("%s MuHash=%s err=%v want=%s", copyKind, rebuilt.Hex(), err, r2.Hex())
			}
			fwd, _ := New(r2, db)
			if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
				t.Fatalf("%s reopened leaked durable gen-1 Q0=(%q,%v,%v)", copyKind, got, ok, err)
			}
			if got := fwd.GetState(addr, slotP); got != vB {
				t.Fatalf("%s reopened P=%x, want %x", copyKind, got, vB)
			}
			if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 2 {
				t.Fatalf("%s durable KVGeneration=(%d,%v,%v), want (2,true,nil)", copyKind, gen, exists, err)
			}
		})
	}
}

// Round-11 R10-P2-02: Generic DeleteAccountKV / SetAccountKV on ContractMetadata
// after restored local typed SetContract intent (with kvDirty absent) must use
// the immutable typed checkpoint so rollback restores LocalM instead of durable D,
// and writing durable D via SetAccountKV must not no-op while LocalM is pending.
func TestRound11_R10P202_GenericMetadataRollbackPreservesRestoredLocalIntent(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	for _, op := range []string{"DeleteAccountKV", "SetAccountKV_M2", "SetAccountKV_DurableD"} {
		t.Run(op, func(t *testing.T) {
			addr := testAddr(0xb7)
			metaD := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD"}
			metaM := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "LocalM"}
			metaM2 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "GenericM2"}
			metaDBytes, _ := statecodec.Marshal(metaD)
			metaMBytes, _ := statecodec.Marshal(metaM)
			metaM2Bytes, _ := statecodec.Marshal(metaM2)

			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, metaD)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			// Reproduce the restored local metadata M with physical kvDirty absent.
			specReader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.ContractMetadata, LogicalKey: string(contractMetaKVKey)}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaMBytes}},
				},
			}
			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(specReader, 2)
			s2.SetContract(addr, metaM) // no-op against specReader -> kvDirty absent, contractMetaDirty=true
			s2.SetTransactionVersionedValueReader(nil, 0)
			// Reconcile staged kvDirty; now reset+revert so local M is restored with kvDirty absent.
			snapReset := s2.Snapshot()
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.RevertToSnapshot(snapReset)
			// Force kvDirty absent check via clean delete of kvDirty if reconcile already staged, or use fresh SetContract(M) before reconcile:
			// Verify directly via a second fixture where kvDirty IS absent (specReader no-op, revert before flush).
			if _, dirty := s2.stateObjects[addr].kvDirty[contractMetaCompositeKey]; dirty {
				// Re-establish kvDirty absent while contractMetaDirty=true & contractMetaEncoded=M:
				s2 = reopenStateDB(t, r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				m2 = s2.DomainChangeJournalMark()
				s2.SetTransactionVersionedValueReader(specReader, 2)
				s2.SetContract(addr, metaM)
				snapR := s2.Snapshot()
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				// Rebind to another reader so reconcile leaves needContractMetaReconcile=true & kvDirty absent on revert.
				s2.SetTransactionVersionedValueReader(nil, 0)
				s2.RevertToSnapshot(snapR)
			}
			if _, dirty := s2.stateObjects[addr].kvDirty[contractMetaCompositeKey]; dirty {
				t.Fatal("test setup precondition failed: expected kvDirty[meta] absent while contractMetaDirty=true")
			}
			if got := s2.GetContract(addr); got == nil || got.Name != "LocalM" {
				t.Fatalf("pre-snapshot GetContract=%v, want LocalM", got)
			}

			snapOp := s2.Snapshot()
			switch op {
			case "DeleteAccountKV":
				if err := s2.DeleteAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey); err != nil {
					t.Fatal(err)
				}
				if got := s2.GetContract(addr); got != nil {
					t.Fatalf("after generic DeleteAccountKV GetContract=%v, want nil", got)
				}
			case "SetAccountKV_M2":
				if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaM2Bytes); err != nil {
					t.Fatal(err)
				}
				if got := s2.GetContract(addr); got == nil || got.Name != "GenericM2" {
					t.Fatalf("after generic SetAccountKV(M2) GetContract=%v, want GenericM2", got)
				}
			case "SetAccountKV_DurableD":
				if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, contractMetaKVKey, metaDBytes); err != nil {
					t.Fatal(err)
				}
				if got := s2.GetContract(addr); got == nil || got.Name != "DurableD" {
					t.Fatalf("after generic SetAccountKV(DurableD) GetContract=%v, want DurableD", got)
				}
			}

			// Revert MUST restore LocalM (not durable D)!
			s2.RevertToSnapshot(snapOp)
			if got := s2.GetContract(addr); got == nil || got.Name != "LocalM" {
				t.Fatalf("after %s rollback GetContract=%v, want LocalM", op, got)
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			fwd, _ := New(r2, db)
			if got := fwd.GetContract(addr); got == nil || got.Name != "LocalM" {
				t.Fatalf("reopened GetContract=%v, want LocalM", got)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
			back, _ := New(r1, db)
			if got := back.GetContract(addr); got == nil || got.Name != "DurableD" {
				t.Fatalf("post-unwind GetContract=%v, want DurableD", got)
			}
		})
	}
}

// Round-11 R10-P2-03: Calling AddAllowanceFinalReward before the first flush on
// an unpublished detached synthetic owner (durable absent + counter 1 -> gen 2)
// must emit AccountLatest with PrevExists=false (not a manufactured gen-2 prev
// envelope) plus KVGeneration 1->2 so unwind restores durable absence cleanly.
func TestRound11_R10P203_FinalRewardOnUnpublishedSyntheticOwnerUsesAbsentPrevLatest(t *testing.T) {
	addr := testAddr(0xb8)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Create account, bump to gen 1, write Q=old.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("old-gen1")); err != nil {
		t.Fatal(err)
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Block 2: DeleteAccount -> durable account absent, durable counter 1, old gen 1 holds Q=old-gen1.
	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	m2 := s2.DomainChangeJournalMark()
	s2.DeleteAccount(addr)
	if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}

	// Block 3: Bind R1 reporting live gen-2 account -> SetAccountKV(R, W) -> Unbind ->
	// AddAllowanceFinalReward(addr, 1) BEFORE first flush!
	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 2, tcommon.Hash{})
	reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen2}},
		},
	}

	s3, _ := New(r2, db)
	s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
	m3 := s3.DomainChangeJournalMark()
	s3.SetTransactionVersionedValueReader(reader, 2)
	if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s3.SetTransactionVersionedValueReader(nil, 0)
	s3.AddAllowanceFinalReward(addr, 1)

	spy := &spyDomainChangePublisher{}
	if err := s3.publishDomainChangesSince(spy, m3, 3); err != nil {
		t.Fatal(err)
	}
	sawAcc, sawGen, sawKV := false, false, false
	for _, ch := range spy.changes {
		if ch.Owner != addr {
			continue
		}
		switch ch.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			sawAcc = true
			if ch.PrevExists || len(ch.Prev) != 0 || !ch.NextExists || len(ch.Next) == 0 {
				t.Fatalf("AccountLatest=(prevExists=%v len=%d)->(nextExists=%v len=%d), want absent->present",
					ch.PrevExists, len(ch.Prev), ch.NextExists, len(ch.Next))
			}
			wantAcc := types.NewAccount(addr, corepb.AccountType_Normal)
			wantAcc.SetAllowance(1)
			wantCore, err := wantAcc.MarshalStorageCoreV4(addr)
			if err != nil {
				t.Fatal(err)
			}
			wantEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wantCore, EmptyKVRoot, 2, tcommon.Hash{})
			if !bytes.Equal(ch.Next, wantEnv) {
				t.Fatalf("AccountLatest next bytes=%x, want exact envelope %x", ch.Next, wantEnv)
			}
		case rawdb.StateFlatDomainKVGeneration:
			sawGen = true
			if !ch.PrevExists || binary.BigEndian.Uint64(ch.Prev) != 1 || !ch.NextExists || binary.BigEndian.Uint64(ch.Next) != 2 {
				t.Fatalf("KVGeneration=(%x,%v)->(%x,%v), want 1->2", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		case rawdb.StateFlatDomainKVLatest:
			if ch.Generation == 2 && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("R")) {
				sawKV = true
				if ch.PrevExists || len(ch.Prev) != 0 || !ch.NextExists || !bytes.Equal(ch.Next, []byte("W")) {
					t.Fatalf("KVLatest(R)=(%q,%v)->(%q,%v), want absent->W", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
	}
	if !sawAcc || !sawGen || !sawKV {
		t.Fatalf("missing expected changes: sawAcc=%v sawGen=%v sawKV=%v", sawAcc, sawGen, sawKV)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
		t.Fatal(err)
	}

	r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
	}
	fwd, _ := New(r3, db)
	if got := fwd.GetAllowance(addr); got != 1 {
		t.Fatalf("reopened allowance=%d, want 1", got)
	}
	if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil || !ok || !bytes.Equal(got, []byte("W")) {
		t.Fatalf("reopened R=(%q,%v,%v), want W", got, ok, err)
	}
	if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
		t.Fatalf("reopened leaked old gen-1 Q=(%q,%v,%v)", got, ok, err)
	}
	u2, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, TxNum: 2},
		r2,
	)
	if err != nil || u2 != r2 {
		t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r2.Hex())
	}
	back, _ := New(r2, db)
	if back.AccountExists(addr) {
		t.Fatal("post-unwind expected absent account")
	}
}

// Round-11 R10-P2-04: Active versioned readers and unresolved hidden overlays
// (including displaced replacements before unbind) MUST be rejected at BOTH
// history collection/flush AND Commit while preserving stage.pending and
// journalMark so subsequent unbind + flush + commit succeed cleanly.
func TestRound11_R10P204_UnresolvedVersionedOverlaysRejectedAtFlushAndCommit(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("hidden_deletion_rejects_flush_and_commit_without_advancing_mark", func(t *testing.T) {
		addr := testAddr(0xb9)
		seedAddr := testAddr(0xba)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		// Seed prior pending change in Tx1.
		mTx1 := stage.JournalMark()
		s2.CreateAccount(seedAddr, corepb.AccountType_Normal)
		s2.AddBalance(seedAddr, 55)
		if err := stage.FlushOrdinal(mTx1, 0); err != nil {
			t.Fatal(err)
		}
		origPendingLen := len(stage.pending)
		if origPendingLen == 0 {
			t.Fatal("expected non-empty seeded stage.pending before faulted flushes")
		}
		origPendingSnap := make([]rawdb.StateDomainChange, origPendingLen)
		for i, ch := range stage.pending {
			origPendingSnap[i] = *ch
			origPendingSnap[i].Key = bytes.Clone(ch.Key)
			origPendingSnap[i].Prev = bytes.Clone(ch.Prev)
			origPendingSnap[i].Next = bytes.Clone(ch.Next)
		}
		assertPendingIntact := func(label string) {
			t.Helper()
			if len(stage.pending) != len(origPendingSnap) {
				t.Fatalf("%s mutated pending len from %d to %d", label, len(origPendingSnap), len(stage.pending))
			}
			for i, want := range origPendingSnap {
				got := stage.pending[i]
				if got == nil ||
					got.BlockNum != want.BlockNum || got.BlockHash != want.BlockHash ||
					got.TxNum != want.TxNum || got.Seq != want.Seq ||
					got.FlatDomain != want.FlatDomain || got.Owner != want.Owner ||
					got.Generation != want.Generation || got.Domain != want.Domain ||
					got.PrevExists != want.PrevExists || got.NextExists != want.NextExists ||
					!bytes.Equal(got.Key, want.Key) || !bytes.Equal(got.Prev, want.Prev) || !bytes.Equal(got.Next, want.Next) {
					t.Fatalf("%s mutated pending[%d]: got=%+v want=%+v", label, i, got, want)
				}
			}
		}
		origMark := s2.changeSet.journalMark

		// Tx2: Delete durable Q, hide wrapper behind tombstone reader.
		if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		tombstone := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2.SetTransactionVersionedValueReader(tombstone, 2)
		if s2.AccountExists(addr) {
			t.Fatal("expected tombstone reader to hide account")
		}
		// FlushOrdinal / CollectFinal / FlushPendingDomainChanges / Commit MUST all fail closed!
		if err := stage.FlushOrdinal(origMark, 1); err == nil {
			t.Fatal("expected stage.FlushOrdinal rejected while versioned reader/hidden overlay active")
		}
		assertPendingIntact("stage.FlushOrdinal")
		if s2.changeSet.journalMark != origMark {
			t.Fatalf("failed FlushOrdinal mutated journalMark(%d->%d)", origMark, s2.changeSet.journalMark)
		}
		if _, _, _, okCollect, err := stage.CollectFinal(); err == nil || okCollect {
			t.Fatalf("expected stage.CollectFinal rejected while bound/hidden, got ok=%v err=%v", okCollect, err)
		}
		assertPendingIntact("stage.CollectFinal")
		if s2.changeSet.journalMark != origMark {
			t.Fatalf("failed CollectFinal mutated journalMark(%d->%d)", origMark, s2.changeSet.journalMark)
		}
		if err := s2.FlushPendingDomainChanges(3); err == nil {
			t.Fatal("expected FlushPendingDomainChanges rejected while versioned reader/hidden overlay active")
		}
		assertPendingIntact("FlushPendingDomainChanges")
		if s2.changeSet.journalMark != origMark {
			t.Fatalf("failed FlushPendingDomainChanges mutated journalMark(%d->%d)", origMark, s2.changeSet.journalMark)
		}
		if _, err := s2.Commit(); err == nil {
			t.Fatal("expected Commit rejected while bound/hidden")
		}
		assertPendingIntact("Commit")

		// After unbind, flush and Commit succeed and emit Q: V -> absent!
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		fwd, _ := New(r2, db)
		if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
			t.Fatalf("reopened Q=(%q,%v,%v), want deleted", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})

	t.Run("displaced_replacement_while_bound_rejects_flush_and_commit", func(t *testing.T) {
		addr := testAddr(0xbb)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		tombstone := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2.SetTransactionVersionedValueReader(tombstone, 2)
		_ = s2.AccountExists(addr) // hides addr
		s2.CreateAccount(addr, corepb.AccountType_Normal)
		if len(s2.transactionVersionedHidden) != 0 {
			t.Fatalf("expected displacement to empty transactionVersionedHidden, got %d", len(s2.transactionVersionedHidden))
		}
		// Still bound -> both Flush and Commit MUST fail closed before durable rebasing!
		if err := s2.FlushDomainChangesSince(m2, 2); err == nil {
			t.Fatal("expected FlushDomainChangesSince rejected while bound with displaced replacement")
		}
		if s2.changeSet.journalMark != m2 {
			t.Fatalf("failed flush advanced journalMark from %d to %d", m2, s2.changeSet.journalMark)
		}
		if _, err := s2.Commit(); err == nil {
			t.Fatal("expected Commit rejected while bound with displaced replacement")
		}

		// After unbind, replacement rebases to gen 1 and flush + Commit succeed.
		s2.SetTransactionVersionedValueReader(nil, 0)
		if s2.stateObjects[addr].accountKVGeneration != 1 {
			t.Fatalf("expected rebased gen 1, got %d", s2.stateObjects[addr].accountKVGeneration)
		}
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})
}

// Round-11 R10-P2-05: If a hidden wrapper with a present-zero storage slot is
// displaced by CreateAccount and FinalizeTransaction runs while it is displaced,
// unbinding and reverting back to the displaced wrapper must report (0, false),
// while reverting without an intervening FinalizeTransaction preserves (0, true).
func TestRound11_R10P205_DisplacedPresentZeroStorageFinalizesOnRevertAcrossTxEpoch(t *testing.T) {
	slotK := tcommon.Hash{31: 0x0c}
	v1 := tcommon.Hash{31: 0x55}

	for _, finalizeWhileDisplaced := range []bool{true, false} {
		name := "finalize_while_displaced"
		if !finalizeWhileDisplaced {
			name = "same_tx_no_finalize"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xbc)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slotK, v1)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.SetState(addr, slotK, tcommon.Hash{})
			if got, exists := s2.GetStateWithExist(addr, slotK); got != (tcommon.Hash{}) || !exists {
				t.Fatalf("same-tx SetState(0) GetStateWithExist=(%x,%v), want (0,true)", got, exists)
			}
			tombstone := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}
			s2.SetTransactionVersionedValueReader(tombstone, 2)
			if s2.AccountExists(addr) {
				t.Fatal("expected tombstone reader to hide account")
			}
			snapS := s2.Snapshot()
			s2.CreateAccount(addr, corepb.AccountType_Normal)
			if finalizeWhileDisplaced {
				s2.FinalizeTransaction()
			}
			s2.SetTransactionVersionedValueReader(nil, 0)
			s2.RevertToSnapshot(snapS)

			got, exists := s2.GetStateWithExist(addr, slotK)
			if finalizeWhileDisplaced {
				if got != (tcommon.Hash{}) || exists {
					t.Fatalf("after finalize while displaced + revert GetStateWithExist=(%x,%v), want (0,false)", got, exists)
				}
			} else {
				if got != (tcommon.Hash{}) || !exists {
					t.Fatalf("same-tx without finalize + revert GetStateWithExist=(%x,%v), want (0,true)", got, exists)
				}
				s2.FinalizeTransaction()
				if got2, exists2 := s2.GetStateWithExist(addr, slotK); got2 != (tcommon.Hash{}) || exists2 {
					t.Fatalf("after post-revert FinalizeTransaction GetStateWithExist=(%x,%v), want (0,false)", got2, exists2)
				}
			}
		})
	}
}

// Round-11 R10-P2-06: Buffered storage preimages recorded on a copy of a
// speculative gen-0 replacement (Copy / CopyBlockExecutionBase) OR recorded as
// a multi-record batch via RecordStoragePreimages must be rebased to gen 1
// EXACTLY ONCE (never double-shifted to gen 2, never skipped at gen 0).
func TestRound11_R10P206_StoragePreimageBatchAndCopyRebasedExactlyOnce(t *testing.T) {
	slotK1 := tcommon.Hash{0: 0x01, 31: 0x33}
	slotK2 := tcommon.Hash{0: 0x02, 31: 0x33}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}

	seedBase := func(t *testing.T, addr tcommon.Address) (ethdb.Database, *Database, tcommon.Hash, tcommon.Hash, []byte) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		rowP := s1.LegacyTVMStorageRowKey(addr, slotK1)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK2)
		s1.SetState(addr, slotK1, vA)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, rowP[:]); err != nil || !ok || got != slotK1 {
			t.Fatalf("seed gen-0 preimage=(%x,%v,%v), want K1", got, ok, err)
		}
		return disk, db, r1, rowP, optK2
	}

	for _, copyKind := range []string{"Copy", "CopyBlockExecutionBase"} {
		t.Run("copy_records_opt_preimage_before_detach_"+copyKind, func(t *testing.T) {
			addr := testAddr(0xbd)
			disk, db, r1, rowP, optK2 := seedBase(t, addr)
			tombstone := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}
			s2, _ := New(r1, db)
			s2.SetTransactionVersionedValueReader(tombstone, 2)
			s2.CreateAccount(addr, corepb.AccountType_Contract)

			var (
				cp  *StateDB
				err error
			)
			if copyKind == "Copy" {
				cp, err = s2.Copy()
			} else {
				cp, err = s2.CopyBlockExecutionBase()
			}
			if err != nil {
				t.Fatal(err)
			}
			// Record optimized preimage on the copy BEFORE detach!
			cp.SetState(addr, slotK2, vB)
			cp.RecordContractStoragePreimage(addr, optK2, slotK2)
			cp.SetTransactionVersionedValueReader(nil, 0)
			if _, err := cp.Commit(); err != nil {
				t.Fatal(err)
			}

			// Gen-0 durable P->K1 intact, no stale gen-0 optK2, exact gen-1 P->K2 & optK2->K2,
			// and NO double-shifted gen-2 records!
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, rowP[:]); err != nil || !ok || got != slotK1 {
				t.Fatalf("gen-0 legacy preimage=(%x,%v,%v), want K1", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK2); err != nil || ok {
				t.Fatalf("stale gen-0 opt preimage=(%x,%v,%v), want absent", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, rowP[:]); err != nil || !ok || got != slotK2 {
				t.Fatalf("gen-1 legacy preimage=(%x,%v,%v), want K2", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK2); err != nil || !ok || got != slotK2 {
				t.Fatalf("gen-1 opt preimage=(%x,%v,%v), want K2", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, optK2); err != nil || ok {
				t.Fatalf("double-shifted gen-2 opt preimage=(%x,%v,%v), want absent", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, rowP[:]); err != nil || ok {
				t.Fatalf("double-shifted gen-2 legacy preimage=(%x,%v,%v), want absent", got, ok, err)
			}
		})
	}

	t.Run("batch_RecordStoragePreimages_shifts_every_record_once", func(t *testing.T) {
		addr := testAddr(0xbe)
		disk, db, r1, rowP, optK2 := seedBase(t, addr)
		tombstone := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(tombstone, 2)
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		legacyRec, ok1 := makeStoragePreimageRecord(addr, 0, rowP[:], slotK2)
		optRec, ok2 := makeStoragePreimageRecord(addr, 0, optK2, slotK2)
		if !ok1 || !ok2 {
			t.Fatalf("failed constructing batch preimage records: ok1=%v ok2=%v", ok1, ok2)
		}
		// One batch journal marker covers BOTH legacyRec and optRec!
		s2.RecordStoragePreimages([]StoragePreimageRecord{legacyRec, optRec})
		s2.SetTransactionVersionedValueReader(nil, 0)
		if _, err := s2.Commit(); err != nil {
			t.Fatal(err)
		}

		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, rowP[:]); err != nil || !ok || got != slotK1 {
			t.Fatalf("gen-0 legacy preimage=(%x,%v,%v), want K1", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK2); err != nil || ok {
			t.Fatalf("stale gen-0 opt preimage=(%x,%v,%v), want absent", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, rowP[:]); err != nil || !ok || got != slotK2 {
			t.Fatalf("gen-1 legacy preimage=(%x,%v,%v), want K2", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK2); err != nil || !ok || got != slotK2 {
			t.Fatalf("gen-1 opt preimage=(%x,%v,%v), want K2", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, optK2); err != nil || ok {
			t.Fatalf("double-shifted gen-2 opt preimage=(%x,%v,%v), want absent", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, rowP[:]); err != nil || ok {
			t.Fatalf("double-shifted gen-2 legacy preimage=(%x,%v,%v), want absent", got, ok, err)
		}
	})
}

// Round-11 R10-P2-07: When Tx0 flushes logical K=Y under layout A, Tx1 changes
// metadata to layout B and independently collects its relocation without calling
// finishDomainChangeFlush, and Tx2 writes optB(K)=X clearing K, Tx2 must NOT
// let Tx0's stale flushed A.P mapping override Tx1's newer layout B:
//   - A.P: none in Tx2 (Tx1 already emitted Y->L)
//   - B.P: Y->absent in Tx2 (Tx1 emitted absent->Y)
//   - optB(K): absent->X in Tx2
func TestRound11_R10P207_PreviousFlushedMappingDoesNotOverrideNewerUnflushedLayout(t *testing.T) {
	addr := testAddr(0xbf)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{0: 0x01, 31: 0x88}
	metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 0}
	metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x34}, 32), Version: 0}
	metaABytes, _ := statecodec.Marshal(metaA)
	metaBBytes, _ := statecodec.Marshal(metaB)
	vL := tcommon.Hash{31: 0x10}
	vY := tcommon.Hash{31: 0x22}
	vX := tcommon.Hash{31: 0x44}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Durable A.P = L, B.P absent.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, metaA)
	rowAP := s1.LegacyTVMStorageRowKey(addr, slotK)
	s1.SetState(addr, slotK, vL)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)

	// Tx0 (FLUSHED): SetState(K, Y) under layout A -> populates flushedStorageSlots[K] = A.P.
	mTx0 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slotK, vY)
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx0, 2); err != nil {
		t.Fatal(err)
	}

	// Tx1 (INDEPENDENTLY COLLECTED without finishDomainChangeFlush): SetContract(B).
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetContract(addr, metaB)
	rowBP := s2.LegacyTVMStorageRowKey(addr, slotK)
	addrHashB, _, _ := s2.resolveStorageLayout(addr)
	optBK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashB, slotK)
	s2.FinalizeTransaction()
	ch1, err := s2.collectDomainChangesSince(mTx1, 3)
	if err != nil {
		t.Fatal(err)
	}
	sawTx1Meta, sawTx1AP, sawTx1BP := false, false, false
	for _, ch := range ch1 {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr {
			continue
		}
		if ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
			sawTx1Meta = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, metaABytes) || !ch.NextExists || !bytes.Equal(ch.Next, metaBBytes) {
				t.Fatalf("Tx1 meta=(%x,%v)->(%x,%v), want A->B", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
		if ch.Domain == kvdomains.ContractStorage {
			if bytes.Equal(ch.Key, rowAP[:]) {
				sawTx1AP = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vL[:]) {
					t.Fatalf("Tx1 A.P=(%x,%v)->(%x,%v), want Y->L", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
			if bytes.Equal(ch.Key, rowBP[:]) {
				sawTx1BP = true
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vY[:]) {
					t.Fatalf("Tx1 B.P=(%x,%v)->(%x,%v), want absent->Y", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
	}
	if !sawTx1Meta || !sawTx1AP || !sawTx1BP {
		t.Fatalf("Tx1 missing transitions: sawMeta=%v sawAP=%v sawBP=%v", sawTx1Meta, sawTx1AP, sawTx1BP)
	}

	// Tx2 (fresh mark while Tx1 was NOT finished): write optB(K) = X clearing K.
	mTx2 := s2.DomainChangeJournalMark()
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optBK, vX[:]); err != nil {
		t.Fatal(err)
	}
	s2.FinalizeTransaction()
	ch2, err := s2.collectDomainChangesSince(mTx2, 4)
	if err != nil {
		t.Fatal(err)
	}
	sawTx2BP, sawTx2OptBK := false, false
	for _, ch := range ch2 {
		if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr || ch.Domain != kvdomains.ContractStorage {
			continue
		}
		if bytes.Equal(ch.Key, rowAP[:]) {
			t.Fatalf("Tx2 emitted spurious stale A.P change (%x,%v)->(%x,%v)", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
		}
		if bytes.Equal(ch.Key, rowBP[:]) {
			sawTx2BP = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || ch.NextExists {
				t.Fatalf("Tx2 B.P=(%x,%v)->(%x,%v), want Y->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
		if bytes.Equal(ch.Key, optBK) {
			sawTx2OptBK = true
			if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, vX[:]) {
				t.Fatalf("Tx2 optB(K)=(%x,%v)->(%x,%v), want absent->X", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		}
	}
	if !sawTx2BP || !sawTx2OptBK {
		t.Fatalf("Tx2 missing expected changes: sawBP=%v sawOptBK=%v", sawTx2BP, sawTx2OptBK)
	}

	pub := defaultStateDomainChangeRunner(disk)
	if err := pub.PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishStateDomainChanges(ch2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Historical AsOf verification at every tx boundary in Block 2!
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowAP[:], 2, 4); err != nil || !ok || !bytes.Equal(got, vY[:]) {
		t.Fatalf("AsOf(Tx0) A.P=(%x,%v,%v), want Y", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowAP[:], 3, 4); err != nil || !ok || !bytes.Equal(got, vL[:]) {
		t.Fatalf("AsOf(Tx1) A.P=(%x,%v,%v), want L", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowBP[:], 3, 4); err != nil || !ok || !bytes.Equal(got, vY[:]) {
		t.Fatalf("AsOf(Tx1) B.P=(%x,%v,%v), want Y", got, ok, err)
	}
	if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowBP[:], 4, 4); err != nil || ok {
		t.Fatalf("AsOf(Tx2) B.P=(%x,%v,%v), want absent", got, ok, err)
	}
	u1, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || u1 != r1 {
		t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
		t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
	}
}

// Round-11 R10-P2-08: Applying a fresh generation-0 TransactionWriteSet account
// creation to a deleted account that has an existing durable (or flushed)
// KVGeneration counter (including counter 0) MUST be rejected during preflight
// so reincarnations fall back to serial execution instead of overwriting
// allocated generation 1 with 0 and exposing old generation-0 rows.
func TestRound11_R10P208_FreshWriteSetCreateRejectedWhenKVGenerationCounterExists(t *testing.T) {
	addr := testAddr(0xc0)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Seed account at gen 0 with Q=old-gen0, then delete it -> durable KVGeneration = 0 remains.
	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("old-gen0")); err != nil {
		t.Fatal(err)
	}
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s2, _ := New(r1, db)
	s2.DeleteAccount(addr)
	r2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if gen, exists, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !exists || gen != 0 {
		t.Fatalf("expected durable counter 0 after delete, got (%d,%v,%v)", gen, exists, err)
	}

	// Build a valid fresh gen-0 account creation write set for addr.
	freshAcc := types.NewAccount(addr, corepb.AccountType_Normal)
	freshCore, err := freshAcc.MarshalStorageCoreV4(addr)
	if err != nil {
		t.Fatal(err)
	}
	freshEnv := appendStateAccountV2Fields(nil, StateAccountVersion, freshCore, EmptyKVRoot, 0, tcommon.Hash{})
	writes := TransactionWriteSet{
		{Kind: TransactionAccessAccount, Address: addr}: {Exists: true, Value: freshEnv},
	}

	// Positive control: a truly brand-new absent address with no durable,
	// flushed, synthetic, or versioned counter MUST succeed under fresh gen-0 write-set apply.
	brandNewAddr := testAddr(0xcd)
	brandNewAcc := types.NewAccount(brandNewAddr, corepb.AccountType_Normal)
	brandNewAcc.SetBalance(77)
	brandNewCore, err := brandNewAcc.MarshalStorageCoreV4(brandNewAddr)
	if err != nil {
		t.Fatal(err)
	}
	brandNewEnv := appendStateAccountV2Fields(nil, StateAccountVersion, brandNewCore, EmptyKVRoot, 0, tcommon.Hash{})
	brandNewWrites := TransactionWriteSet{
		{Kind: TransactionAccessAccount, Address: brandNewAddr}: {Exists: true, Value: brandNewEnv},
	}
	sCtrl, _ := New(r2, db)
	if err := sCtrl.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err != nil {
		t.Fatalf("positive control fresh creation rejected: %v", err)
	}
	if err := sCtrl.ApplyTransactionWriteSet(brandNewWrites, nil, nil); err != nil {
		t.Fatalf("positive control fresh creation apply failed: %v", err)
	}
	if !sCtrl.AccountExists(brandNewAddr) || sCtrl.GetBalance(brandNewAddr) != 77 || sCtrl.stateObjects[brandNewAddr].accountKVGeneration != 0 {
		t.Fatalf("positive control applied account mismatch: exists=%v bal=%d obj=%+v",
			sCtrl.AccountExists(brandNewAddr), sCtrl.GetBalance(brandNewAddr), sCtrl.stateObjects[brandNewAddr])
	}

	// Rejection 1: Ordinary durable counter 0.
	s3, _ := New(r2, db)
	if err := s3.ValidateTransactionWriteSetApply(writes, nil, nil); err == nil {
		t.Fatal("expected ValidateTransactionWriteSetApply to reject fresh gen-0 create over existing durable counter 0")
	}
	if err := s3.ApplyTransactionWriteSet(writes, nil, nil); err == nil {
		t.Fatal("expected ApplyTransactionWriteSet to reject fresh gen-0 create over existing durable counter 0")
	}
	if s3.AccountExists(addr) {
		t.Fatal("rejected write-set apply must not leave account installed")
	}

	// Rejection 2 (R11-P2-05): Versioned reader returning explicit absent
	// TransactionAccessAccountKVGeneration MUST NOT mask the durable counter 0!
	t.Run("versioned_absent_counter_cannot_mask_durable_counter", func(t *testing.T) {
		sMasked, _ := New(r2, db)
		maskingReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		sMasked.SetTransactionVersionedValueReader(maskingReader, 2)
		if err := sMasked.ValidateTransactionWriteSetApply(writes, nil, nil); err == nil {
			t.Fatal("expected rejection when versioned absent counter attempts to mask durable counter 0")
		}
		if err := sMasked.ApplyTransactionWriteSet(writes, nil, nil); err == nil {
			t.Fatal("expected ApplyTransactionWriteSet rejection under masking versioned reader")
		}
	})

	// Rejection 3 (R11-P2-05): Versioned malformed generation row on absent durable address.
	t.Run("versioned_malformed_counter_rejected", func(t *testing.T) {
		sMalformed, _ := New(r2, db)
		malformedReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKVGeneration, Address: brandNewAddr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte{1, 2, 3}}},
			},
		}
		sMalformed.SetTransactionVersionedValueReader(malformedReader, 2)
		if err := sMalformed.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected rejection for malformed versioned kv generation row")
		}
	})

	// Rejection 4 (R11-P2-05): Durable generation read error cannot be masked by versioned reader.
	t.Run("durable_gen_read_error_not_masked_by_versioned_reader", func(t *testing.T) {
		injectedErr := errors.New("injected durable kv-gen read failure")
		var armed atomic.Bool
		faultDisk := &failOnKeyGetDB{
			Database: disk,
			failKey:  rawdb.StateKVGenerationCommitmentKey(brandNewAddr),
			armed:    &armed,
			err:      injectedErr,
		}
		faultDB := NewDatabase(faultDisk)
		t.Cleanup(func() { _ = faultDB.Close() })
		sFault, _ := New(r2, faultDB)
		maskingReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKVGeneration, Address: brandNewAddr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		sFault.SetTransactionVersionedValueReader(maskingReader, 2)
		armed.Store(true)
		err := sFault.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil)
		armed.Store(false)
		if !errors.Is(err, injectedErr) {
			t.Fatalf("expected durable gen error wrapping %v, got %v", injectedErr, err)
		}
	})

	// Rejection 5: Flushed counter 0 on brand-new address.
	t.Run("flushed_counter_0_rejected", func(t *testing.T) {
		sFlushed, _ := New(r2, db)
		sFlushed.changeSet.flushedKVGenerations = map[tcommon.Address]flushedKVGenState{
			brandNewAddr: {curExists: true, curGen: 0},
		}
		if err := sFlushed.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected rejection when flushedKVGenerations has counter 0")
		}
	})

	// Rejection 6: Flushed synthetic owner at gen 0 on brand-new address.
	t.Run("flushed_synthetic_owner_gen0_rejected", func(t *testing.T) {
		sSynth, _ := New(r2, db)
		sSynth.changeSet.flushedSyntheticOwners = map[tcommon.Address]flushedSyntheticOwnerState{
			brandNewAddr: {gen: 0},
		}
		if err := sSynth.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected rejection when flushedSyntheticOwners occupies gen 0")
		}
	})

	// Rejection 7: Hidden overlay in transactionVersionedHidden.
	t.Run("hidden_overlay_rejected", func(t *testing.T) {
		sHidden, _ := New(r2, db)
		sHidden.transactionVersionedHidden = map[tcommon.Address]*stateObject{
			brandNewAddr: sHidden.newEmptyStateObject(brandNewAddr),
		}
		if err := sHidden.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected rejection when transactionVersionedHidden contains address")
		}
	})

	// Positive control 2: Valid bound fresh creation under an active versioned
	// reader with no durable/flushed/versioned history MUST succeed.
	t.Run("valid_bound_fresh_creation_succeeds", func(t *testing.T) {
		sBound, _ := New(r2, db)
		sBound.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 2)
		if err := sBound.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err != nil {
			t.Fatalf("valid bound fresh creation rejected: %v", err)
		}
		if err := sBound.ApplyTransactionWriteSet(brandNewWrites, nil, nil); err != nil {
			t.Fatalf("valid bound fresh creation apply failed: %v", err)
		}
		if !sBound.AccountExists(brandNewAddr) || sBound.GetBalance(brandNewAddr) != 77 || sBound.stateObjects[brandNewAddr].accountKVGeneration != 0 {
			t.Fatalf("valid bound fresh creation mismatch: exists=%v bal=%d obj=%+v",
				sBound.AccountExists(brandNewAddr), sBound.GetBalance(brandNewAddr), sBound.stateObjects[brandNewAddr])
		}
	})

	// Rejection 8: Well-formed present 8-byte versioned counter 0 on absent durable address.
	t.Run("versioned_wellformed_present_counter_0_rejected", func(t *testing.T) {
		sPres, _ := New(r2, db)
		var zeroGen [8]byte
		presentReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKVGeneration, Address: brandNewAddr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: zeroGen[:]}},
			},
		}
		sPres.SetTransactionVersionedValueReader(presentReader, 2)
		if err := sPres.ValidateTransactionWriteSetApply(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected rejection when versioned reader reports well-formed present counter 0")
		}
		if err := sPres.ApplyTransactionWriteSet(brandNewWrites, nil, nil); err == nil {
			t.Fatal("expected ApplyTransactionWriteSet rejection for present versioned counter 0")
		}
	})

	// Rejection 9: Live durable account (without KVGeneration row) masked by versioned tombstone.
	t.Run("live_durable_account_masked_by_tombstone_rejected", func(t *testing.T) {
		liveAddr := testAddr(0xce)
		liveDisk := ethrawdb.NewMemoryDatabase()
		liveDB := NewDatabase(liveDisk)
		t.Cleanup(func() { _ = liveDB.Close() })
		sSeed, err := New(tcommon.Hash{}, liveDB)
		if err != nil {
			t.Fatal(err)
		}
		sSeed.CreateAccount(liveAddr, corepb.AccountType_Normal)
		sSeed.AddBalance(liveAddr, 123)
		rLive, err := sSeed.Commit()
		if err != nil {
			t.Fatal(err)
		}
		liveFreshAcc := types.NewAccount(liveAddr, corepb.AccountType_Normal)
		liveFreshAcc.SetBalance(456)
		liveFreshCore, err := liveFreshAcc.MarshalStorageCoreV4(liveAddr)
		if err != nil {
			t.Fatal(err)
		}
		liveFreshEnv := appendStateAccountV2Fields(nil, StateAccountVersion, liveFreshCore, EmptyKVRoot, 0, tcommon.Hash{})
		liveFreshWrites := TransactionWriteSet{
			{Kind: TransactionAccessAccount, Address: liveAddr}: {Exists: true, Value: liveFreshEnv},
		}
		sMaskedLive, err := New(rLive, liveDB)
		if err != nil {
			t.Fatal(err)
		}
		tombReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: liveAddr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: liveAddr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		sMaskedLive.SetTransactionVersionedValueReader(tombReader, 2)
		if err := sMaskedLive.ValidateTransactionWriteSetApply(liveFreshWrites, nil, nil); err == nil {
			t.Fatal("expected rejection when live durable account is masked by versioned tombstone")
		}
		if err := sMaskedLive.ApplyTransactionWriteSet(liveFreshWrites, nil, nil); err == nil {
			t.Fatal("expected ApplyTransactionWriteSet rejection for tombstone-masked live durable account")
		}
	})

	// Serial fallback CreateAccount allocates gen 1 cleanly, isolating old gen-0 Q.
	s3.CreateAccount(addr, corepb.AccountType_Normal)
	if s3.stateObjects[addr].accountKVGeneration != 1 {
		t.Fatalf("serial fallback generation=%d, want 1", s3.stateObjects[addr].accountKVGeneration)
	}
	r3, err := s3.Commit()
	if err != nil {
		t.Fatal(err)
	}
	fwd, _ := New(r3, db)
	if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
		t.Fatalf("serial fallback leaked old gen-0 Q=(%q,%v,%v)", got, ok, err)
	}
}

// Round-11 R10-P2-09: Exported GetOrCreateAccount must not return nil after a
// generation-read fault (protecting external callers like core/genesis.go that
// call obj.Account() directly), while returning a detached placeholder without
// installing it into stateObjects/dirtyObjects/journal and failing closed on Commit.
func TestRound11_R10P209_GetOrCreateAccountFailClosedDetachedPlaceholder(t *testing.T) {
	addr := testAddr(0xc1)
	injectedErr := errors.New("injected kv-generation read failure for GetOrCreateAccount")
	genKey := rawdb.StateKVGenerationCommitmentKey(addr)

	baseDisk := ethrawdb.NewMemoryDatabase()
	var armed atomic.Bool
	faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: genKey, armed: &armed, err: injectedErr}
	db := NewDatabase(faultDisk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s2, _ := New(r1, db)
	s2.DeleteAccount(addr)
	r2, err := s2.Commit()
	if err != nil {
		t.Fatal(err)
	}

	s3, _ := New(r2, db)
	jLenBefore := s3.journal.length()
	armed.Store(true)
	obj := s3.GetOrCreateAccount(addr)
	armed.Store(false)

	if obj == nil || obj.Account() == nil {
		t.Fatalf("expected non-nil detached placeholder from GetOrCreateAccount, got obj=%v", obj)
	}
	// Mutating placeholder.Account() must not panic or pollute StateDB.
	obj.Account().SetBalance(999)
	if !errors.Is(s3.Error(), injectedErr) {
		t.Fatalf("sticky s3.Error()=%v, want %v", s3.Error(), injectedErr)
	}
	if s3.stateObjects[addr] != nil {
		t.Fatalf("placeholder was installed into stateObjects: %+v", s3.stateObjects[addr])
	}
	if _, dirty := s3.dirtyObjects[addr]; dirty {
		t.Fatal("placeholder was installed into dirtyObjects")
	}
	if s3.journal.length() != jLenBefore {
		t.Fatalf("failed GetOrCreateAccount appended %d journal entries", s3.journal.length()-jLenBefore)
	}
	if _, err := s3.Commit(); !errors.Is(err, injectedErr) {
		t.Fatalf("Commit error=%v, want error wrapping %v", err, injectedErr)
	}
}

// Round-11 R10-P2-10: Physical ContractStorage SetAccountKV and DeleteAccountKV
// must propagate layout-resolution failures from reconcileConflictingDirtyStorageForPhysicalKey
// and return an error BEFORE journaling or mutating obj.kvDirty.
func TestRound11_R10P210_PhysicalStorageMutationPropagatesLayoutResolutionError(t *testing.T) {
	injectedErr := errors.New("injected metadata read failure during physical storage conflict check")
	slot := tcommon.Hash{31: 0x05}
	vA := tcommon.Hash{31: 0xaa}
	vB := tcommon.Hash{31: 0xbb}
	vC := tcommon.Hash{31: 0xcc}

	for _, op := range []string{"SetAccountKV", "DeleteAccountKV"} {
		t.Run(op, func(t *testing.T) {
			addr := testAddr(0xc2)
			meta := &contractpb.SmartContract{
				ContractAddress: addr.Bytes(),
				TrxHash:         bytes.Repeat([]byte{0x63}, 32),
				Version:         1,
			}
			metaPhysKey := rawdb.StateKVLatestCommitmentKey(addr, 0, kvdomains.ContractMetadata, contractMetaKVKey)
			baseDisk := ethrawdb.NewMemoryDatabase()
			var armed atomic.Bool
			faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: metaPhysKey, armed: &armed, err: injectedErr}
			db := NewDatabase(faultDisk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			rowP := s1.LegacyTVMStorageRowKey(addr, slot)
			s1.SetState(addr, slot, vA)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.SetState(addr, slot, vB)
			// Seed an existing wrapped KV entry and overwrite it so BOTH obj.kvDirty
			// AND a kvChange journal entry carry non-empty wrapped payloads before fault.
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("wrapKey"), []byte("wrapVal1")); err != nil {
				t.Fatal(err)
			}
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("wrapKey"), []byte("wrapVal2")); err != nil {
				t.Fatal(err)
			}
			snap := s2.Snapshot()
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.RevertToSnapshot(snap)
			delete(s2.contractRuntimeCache, addr)

			obj := s2.stateObjects[addr]
			sawNonEmptyWrapped := false
			for _, e := range obj.kvDirty {
				if len(e.wrapped) > 0 {
					sawNonEmptyWrapped = true
					break
				}
			}
			if !sawNonEmptyWrapped {
				t.Fatal("expected non-empty kvDirty wrapped bytes before faulted call")
			}
			jLenBefore := s2.journal.length()
			cloneJournalEntry := func(entry journalChange) journalChange {
				switch e := entry.(type) {
				case *storageChange:
					if e == nil {
						return nil
					}
					cp := *e
					cp.prevRaw = bytes.Clone(e.prevRaw)
					return &cp
				case storageOverlayClearChange:
					if e.prevOrigin.physical != nil {
						cpPhys := *e.prevOrigin.physical
						cpPhys.value = bytes.Clone(e.prevOrigin.physical.value)
						e.prevOrigin.physical = &cpPhys
					}
					return e
				case kvChange:
					e.prevEntry.val = bytes.Clone(e.prevEntry.val)
					e.prevEntry.wrapped = bytes.Clone(e.prevEntry.wrapped)
					e.prevEntry.prev = bytes.Clone(e.prevEntry.prev)
					return e
				case *kvChange:
					if e == nil {
						return nil
					}
					cp := *e
					cp.prevEntry.val = bytes.Clone(e.prevEntry.val)
					cp.prevEntry.wrapped = bytes.Clone(e.prevEntry.wrapped)
					cp.prevEntry.prev = bytes.Clone(e.prevEntry.prev)
					return &cp
				case accountChange:
					e.prev = bytes.Clone(e.prev)
					e.prevLatest = bytes.Clone(e.prevLatest)
					return e
				case *accountChange:
					if e == nil {
						return nil
					}
					cp := *e
					cp.prev = bytes.Clone(e.prev)
					cp.prevLatest = bytes.Clone(e.prevLatest)
					return &cp
				default:
					return entry
				}
			}
			journalBefore := make([]journalChange, jLenBefore)
			for idx := 0; idx < jLenBefore; idx++ {
				journalBefore[idx] = cloneJournalEntry(s2.journal.entries[idx])
			}
			dirtyStorageBefore := make(map[tcommon.Hash]storageOrigin, len(obj.dirtyStorage))
			for sl, orig := range obj.dirtyStorage {
				if orig.physical != nil {
					cp := *orig.physical
					cp.value = bytes.Clone(orig.physical.value)
					orig.physical = &cp
				}
				dirtyStorageBefore[sl] = orig
			}
			storageBefore := make(map[tcommon.Hash]storageSlot, len(obj.storage))
			for sl, val := range obj.storage {
				storageBefore[sl] = val
			}
			kvDirtyBefore := make(map[string]kvEntry, len(obj.kvDirty))
			for k, e := range obj.kvDirty {
				e.val = bytes.Clone(e.val)
				e.wrapped = bytes.Clone(e.wrapped)
				e.prev = bytes.Clone(e.prev)
				kvDirtyBefore[k] = e
			}
			armed.Store(true)
			var opErr error
			if op == "SetAccountKV" {
				opErr = s2.SetAccountKV(addr, kvdomains.ContractStorage, rowP[:], vC[:])
			} else {
				opErr = s2.DeleteAccountKV(addr, kvdomains.ContractStorage, rowP[:])
			}
			armed.Store(false)

			if !errors.Is(opErr, injectedErr) {
				t.Fatalf("%s error=%v, want error wrapping %v", op, opErr, injectedErr)
			}
			if !errors.Is(s2.Error(), injectedErr) {
				t.Fatalf("sticky s2.Error()=%v, want %v", s2.Error(), injectedErr)
			}
			if len(obj.dirtyStorage) != len(dirtyStorageBefore) {
				t.Fatalf("%s mutated dirtyStorage len (%d -> %d)", op, len(dirtyStorageBefore), len(obj.dirtyStorage))
			}
			for sl, want := range dirtyStorageBefore {
				got, ok := obj.dirtyStorage[sl]
				physEqual := (got.physical == nil) == (want.physical == nil)
				if physEqual && got.physical != nil {
					physEqual = got.physical.exists == want.physical.exists && bytes.Equal(got.physical.value, want.physical.value)
				}
				if !ok || got.value != want.value || got.loaded != want.loaded || got.exists != want.exists || got.hasRowKey != want.hasRowKey ||
					got.rowKey != want.rowKey || got.reconciledOpt != want.reconciledOpt ||
					got.reconciledAddrHash != want.reconciledAddrHash || !physEqual {
					t.Fatalf("%s mutated dirtyStorage[%x]: got=%+v want=%+v", op, sl, got, want)
				}
			}
			if len(obj.storage) != len(storageBefore) {
				t.Fatalf("%s mutated storage len (%d -> %d)", op, len(storageBefore), len(obj.storage))
			}
			for sl, want := range storageBefore {
				if got, ok := obj.storage[sl]; !ok || got != want {
					t.Fatalf("%s mutated storage[%x]: got=%+v want=%+v", op, sl, got, want)
				}
			}
			if len(obj.kvDirty) != len(kvDirtyBefore) {
				t.Fatalf("%s mutated kvDirty len (%d -> %d) despite layout error", op, len(kvDirtyBefore), len(obj.kvDirty))
			}
			for k, want := range kvDirtyBefore {
				got, ok := obj.kvDirty[k]
				if !ok || got.deleted != want.deleted || !bytes.Equal(got.wrapped, want.wrapped) || got.prevExists != want.prevExists || got.prevLoaded != want.prevLoaded ||
					!bytes.Equal(got.val, want.val) || !bytes.Equal(got.prev, want.prev) {
					t.Fatalf("%s mutated kvDirty[%x]: got=%+v want=%+v", op, k, got, want)
				}
			}
			if s2.journal.length() != jLenBefore {
				t.Fatalf("%s appended %d journal entries despite layout error", op, s2.journal.length()-jLenBefore)
			}
			for idx := 0; idx < jLenBefore; idx++ {
				if !reflect.DeepEqual(s2.journal.entries[idx], journalBefore[idx]) {
					t.Fatalf("%s mutated journal entry[%d] despite layout error:\ngot:  %#v\nwant: %#v", op, idx, s2.journal.entries[idx], journalBefore[idx])
				}
			}
		})
	}
}

// Round-11 R10-P3-01 / R10-P3-02 / R10-P3-03: Deterministic O(N) instrumentation
// verifying elimination of all remaining quadratic paths:
//  1. flushedStorageSlotsByAddrGen unique set membership (no duplicate growth on alternating write/clear)
//  2. V0 alias restoration O(1) per-slot membership in dirtyStoragePhysIdx + ResetAccountKV nil clear
//  3. Batch account deletion O(1) deletedGenClears deduplication
//  4. Single-pass post-mark journal boundary indexing on versioned unbind across N created/reset owners
func TestRound11_R10P301_P302_P303_NonQuadraticSecondarySlotsV0AliasesBatchDeleteAndUnbindScans(t *testing.T) {
	t.Run("R10_P3_01_alternating_flushed_slot_write_and_opt_clear_no_duplicates", func(t *testing.T) {
		addr := testAddr(0xc3)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		slot := tcommon.Hash{31: 0x09}
		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x41}, 32), Version: 1}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slot)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		const cycles = 120
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2+cycles*2+5))
		txNum := uint64(2)
		ag := flushedAddrGenKey{addr: addr, gen: 0}
		s2.changeSet.flushedSlotSecondaryVisits = 0

		for i := 0; i < cycles; i++ {
			mW := s2.DomainChangeJournalMark()
			s2.SetState(addr, slot, tcommon.Hash{31: byte(i%200 + 1)})
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mW, txNum); err != nil {
				t.Fatal(err)
			}
			txNum++
			if n := len(s2.changeSet.flushedStorageSlotsByAddrGen[ag]); n != 1 {
				t.Fatalf("cycle %d after write: flushedStorageSlotsByAddrGen len=%d, want 1", i, n)
			}

			mC := s2.DomainChangeJournalMark()
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optKey, tcommon.Hash{31: byte((i+50)%200 + 1)}.Bytes()); err != nil {
				t.Fatal(err)
			}
			s2.FinalizeTransaction()
			if err := s2.FlushDomainChangesSince(mC, txNum); err != nil {
				t.Fatal(err)
			}
			txNum++
			if n := len(s2.changeSet.flushedStorageSlotsByAddrGen[ag]); n != 0 {
				t.Fatalf("cycle %d after opt clear: flushedStorageSlotsByAddrGen len=%d, want 0", i, n)
			}
		}
		// Linear bound: at most 1 secondary visit per clear cycle (vs N*(N+1)/2 = 7,260 before fix!).
		if s2.changeSet.flushedSlotSecondaryVisits != cycles {
			t.Fatalf("flushedSlotSecondaryVisits=%d, want exact linear %d", s2.changeSet.flushedSlotSecondaryVisits, cycles)
		}
		if len(s2.changeSet.flushedStorageSlots) != 0 || len(s2.changeSet.flushedStorageSlotsByAddrGen) != 0 {
			t.Fatalf("post-clear slot indexes not empty: primary=%d secondary=%d",
				len(s2.changeSet.flushedStorageSlots), len(s2.changeSet.flushedStorageSlotsByAddrGen))
		}
	})

	t.Run("R10_P3_02_v0_alias_bulk_revert_and_reset_clears_phys_index", func(t *testing.T) {
		addr := testAddr(0xc4)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		// V0 contract (Version 0, hashSlot == false): slots sharing low 16 bytes alias to one physical row.
		s1.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0})
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		const nAliases = 150
		s2, _ := New(r1, db)
		aliases := make([]tcommon.Hash, nAliases)
		for i := 0; i < nAliases; i++ {
			var sl tcommon.Hash
			binary.BigEndian.PutUint16(sl[0:2], uint16(i+1))
			sl[31] = 0x7a // identical low 16 bytes -> identical V0 legacy physical row!
			aliases[i] = sl
			s2.SetState(addr, sl, tcommon.Hash{31: byte(i%200 + 1)})
		}
		rowKey := s2.LegacyTVMStorageRowKey(addr, aliases[0])
		snap := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowKey[:], tcommon.Hash{31: 0xee}.Bytes()); err != nil {
			t.Fatal(err)
		}
		if len(s2.stateObjects[addr].dirtyStorage) != 0 {
			t.Fatalf("expected physical row write to clear all %d V0 aliases, %d remain", nAliases, len(s2.stateObjects[addr].dirtyStorage))
		}
		idx := s2.stateObjects[addr].dirtyStoragePhysIdx
		if idx == nil {
			t.Fatal("expected dirtyStoragePhysIdx built during physical legacy write")
		}
		idx.legacyInsertOps = 0
		s2.RevertToSnapshot(snap)
		if len(s2.stateObjects[addr].dirtyStorage) != nAliases {
			t.Fatalf("expected all %d V0 aliases restored on revert, got %d", nAliases, len(s2.stateObjects[addr].dirtyStorage))
		}
		if idx.legacyInsertOps != nAliases {
			t.Fatalf("legacyInsertOps=%d, want exact O(N) %d", idx.legacyInsertOps, nAliases)
		}
		if len(idx.legacyByRow[rowKey]) != nAliases {
			t.Fatalf("restored legacyByRow bucket len=%d, want %d", len(idx.legacyByRow[rowKey]), nAliases)
		}

		// ResetAccountKV MUST clear dirtyStoragePhysIdx so stale candidates cannot accumulate.
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if s2.stateObjects[addr].dirtyStoragePhysIdx != nil {
			t.Fatal("expected ResetAccountKV to clear dirtyStoragePhysIdx to nil")
		}
	})

	t.Run("R10_P3_03a_batch_deletion_dedup_is_O_N", func(t *testing.T) {
		const nOwners = 120
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		owners := make([]tcommon.Address, nOwners)
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		for i := 0; i < nOwners; i++ {
			var addr tcommon.Address
			addr[0] = 0x41
			addr[18] = 0xc5
			addr[20] = byte(i + 1)
			owners[i] = addr
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V0")); err != nil {
				t.Fatal(err)
			}
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		// Tx1: Mutate Q on all N owners and flush.
		mTx1 := s2.DomainChangeJournalMark()
		for _, addr := range owners {
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V1")); err != nil {
				t.Fatal(err)
			}
		}
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}

		// Tx2: Delete ALL N owners in one batch flush.
		mTx2 := s2.DomainChangeJournalMark()
		for _, addr := range owners {
			s2.DeleteAccount(addr)
		}
		s2.changeSet.deletedGenDedupChecks = 0
		s2.changeSet.flushedKVLookupVisits = 0
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, mTx2, 3); err != nil {
			t.Fatal(err)
		}
		seenOwners := make(map[tcommon.Address]struct{}, nOwners)
		for _, ch := range spy.changes {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest {
				continue
			}
			if ch.Generation != 0 || ch.Domain != kvdomains.AccountResourceAux || !bytes.Equal(ch.Key, []byte("Q")) ||
				!ch.PrevExists || !bytes.Equal(ch.Prev, []byte("V1")) || !ch.NextExists || !bytes.Equal(ch.Next, []byte("V0")) {
				t.Fatalf("unexpected KVLatest change in batch delete: %+v", ch)
			}
			if _, dup := seenOwners[ch.Owner]; dup {
				t.Fatalf("duplicate Q inverse emitted for owner %s", ch.Owner.Hex())
			}
			seenOwners[ch.Owner] = struct{}{}
		}
		if len(seenOwners) != nOwners {
			t.Fatalf("batch delete emitted exact unique Q inverses for %d owners, want %d", len(seenOwners), nOwners)
		}
		for _, addr := range owners {
			if _, ok := seenOwners[addr]; !ok {
				t.Fatalf("batch delete missing Q inverse for owner %s", addr.Hex())
			}
		}
		// At most 2 O(1) dedup checks per deleted owner (accountKeys + generationKeys), NOT O(N^2)!
		if s2.changeSet.deletedGenDedupChecks < nOwners || s2.changeSet.deletedGenDedupChecks > nOwners*2 {
			t.Fatalf("deletedGenDedupChecks=%d outside [%d,%d]", s2.changeSet.deletedGenDedupChecks, nOwners, nOwners*2)
		}
		if len(s2.changeSet.flushedPhysicalKV) != 0 || len(s2.changeSet.flushedKVByAddrGen) != 0 {
			t.Fatalf("post-batch-delete indexes not cleared: phys=%d byAG=%d",
				len(s2.changeSet.flushedPhysicalKV), len(s2.changeSet.flushedKVByAddrGen))
		}
	})

	t.Run("R10_P3_03b_unbind_reconciles_N_created_and_reset_owners_in_single_journal_scan", func(t *testing.T) {
		const nOwners = 120
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		owners := make([]tcommon.Address, nOwners)
		s1, _ := New(tcommon.Hash{}, db)
		for i := 0; i < nOwners; i++ {
			var addr tcommon.Address
			addr[0] = 0x41
			addr[18] = 0xc6
			addr[20] = byte(i + 1)
			owners[i] = addr
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			// Seed every owner at durable generation 2 so odd-indexed reset owners
			// observing speculative gen 0 (resetting to gen 1) MUST genuinely rebase
			// from 1 -> 3 past durable generation 2!
			for g := 0; g < 2; g++ {
				if err := s1.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			}
			if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("gen2-durable")); err != nil {
				t.Fatal(err)
			}
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// Even owners: tombstones + absent generation override (CreateAccount allocates speculative gen 0, MUST rebase -> 3).
		// Odd owners: live envelope at speculative gen 0 (ResetAccountKV allocates gen 1, MUST rebase -> 3).
		reader := testTransactionVersionedReader{}
		for i, addr := range owners {
			if i%2 == 0 {
				reader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				}
				reader[TransactionAccessKey{Kind: TransactionAccessAccountKVGeneration, Address: addr}] = []testTransactionVersion{
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				}
			} else {
				acc := types.NewAccount(addr, corepb.AccountType_Contract)
				coreBytes, _ := acc.MarshalStorageCoreV4(addr)
				envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
				reader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}},
				}
			}
		}
		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(reader, 2)
		for i, addr := range owners {
			if i%2 == 0 {
				s2.CreateAccount(addr, corepb.AccountType_Normal)
				if got := s2.stateObjects[addr].accountKVGeneration; got != 0 {
					t.Fatalf("even owner[%d] pre-detach gen=%d, want speculative 0", i, got)
				}
			} else {
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				if got := s2.stateObjects[addr].accountKVGeneration; got != 1 {
					t.Fatalf("odd owner[%d] pre-detach gen=%d, want speculative 1", i, got)
				}
			}
		}
		s2.versionedUnbindJournalScans = 0
		s2.SetTransactionVersionedValueReader(nil, 0)
		if s2.versionedUnbindJournalScans != 1 {
			t.Fatalf("versionedUnbindJournalScans=%d, want exact single scan 1 for %d owners", s2.versionedUnbindJournalScans, nOwners)
		}
		for i, addr := range owners {
			obj := s2.stateObjects[addr]
			if obj == nil || obj.accountKVGeneration != 3 {
				t.Fatalf("owner[%d] generation=%v, want exact rebased generation 3", i, obj)
			}
			if got, ok, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
				t.Fatalf("owner[%d] leaked durable gen-2 Q=(%q,%v,%v)", i, got, ok, err)
			}
		}
	})
}

// ============================================================================
// Round-12 Discriminating Regressions (R11-P1-01..04, R11-P2-01..06, R11-P3-01..03)
// ============================================================================

// Round-12 R11-P1-01 (+ R11-P2-01 clean-cache rollback): GetContract returns an
// isolated clone and GetContractMetadataBytes/write-set extraction use the
// authoritative immutable setter checkpoint, preventing in-place pointer edits
// (before storage writes, name-only edits, post-flush edits, or clean reset
// rollback) from diverging layout, published history, write sets, or Commit.
func TestRound12_R11P101_ContractMetadataIsolationAndLayoutCommitConsistency(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{0: 0x01, 31: 0x91}
	vY := tcommon.Hash{31: 0xab}

	t.Run("trxhash_mutation_before_storage_write_and_post_flush_stays_consistent", func(t *testing.T) {
		addr := testAddr(0xd0)
		trxA := bytes.Repeat([]byte{0x11}, 32)
		trxB := bytes.Repeat([]byte{0x22}, 32)
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "NameA", TrxHash: trxA, Version: 0}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 2)
		mTx1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		rowAP := s1.LegacyTVMStorageRowKey(addr, slotK)

		// Mutate returned GetContract pointer BEFORE storage writes.
		m := s1.GetContract(addr)
		m.TrxHash = append([]byte(nil), trxB...)
		m.Name = "MutatedInPlace"

		// Layout, GetContractMetadataBytes, and CaptureTransactionWriteSet MUST all still see NameA / trxA.
		if gotRow := s1.LegacyTVMStorageRowKey(addr, slotK); gotRow != rowAP {
			t.Fatalf("in-place GetContract edit changed layout row key %x != %x", gotRow, rowAP)
		}
		metaBytes, okBytes, err := s1.GetContractMetadataBytes(addr)
		if err != nil || !okBytes {
			t.Fatalf("GetContractMetadataBytes=(%v,%v)", okBytes, err)
		}
		var dec contractpb.SmartContract
		if err := proto.Unmarshal(metaBytes, &dec); err != nil {
			t.Fatal(err)
		}
		if dec.Name != "NameA" || !bytes.Equal(dec.TrxHash, trxA) {
			t.Fatalf("GetContractMetadataBytes exposed mutated pointer: name=%q trxHash=%x", dec.Name, dec.TrxHash)
		}
		writes, known, err := s1.CaptureTransactionWriteSet(mTx1, nil, nil)
		if err != nil || !known {
			t.Fatalf("CaptureTransactionWriteSet=(known=%v err=%v)", known, err)
		}
		wMeta, hasWMeta := writes[TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: addr}]
		if !hasWMeta || !wMeta.Exists {
			t.Fatal("CaptureTransactionWriteSet missing ContractMetadata entry")
		}
		var wDec contractpb.SmartContract
		if err := proto.Unmarshal(wMeta.Value, &wDec); err != nil {
			t.Fatal(err)
		}
		if wDec.Name != "NameA" || !bytes.Equal(wDec.TrxHash, trxA) {
			t.Fatalf("CaptureTransactionWriteSet exposed mutated pointer: name=%q trxHash=%x", wDec.Name, wDec.TrxHash)
		}

		// Write storage K=Y, flush Tx1 via spy to verify exact ContractMetadata history,
		// then mutate another GetContract copy AFTER flush.
		wantMetaANative, err := statecodec.Marshal(metaA)
		if err != nil {
			t.Fatal(err)
		}
		s1.SetState(addr, slotK, vY)
		s1.FinalizeTransaction()
		spy1 := &spyDomainChangePublisher{}
		if err := s1.publishDomainChangesSince(spy1, mTx1, 1); err != nil {
			t.Fatal(err)
		}
		sawMetaHistory := false
		for _, ch := range spy1.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
				sawMetaHistory = true
				if ch.PrevExists || len(ch.Prev) != 0 || !ch.NextExists || !bytes.Equal(ch.Next, wantMetaANative) {
					t.Fatalf("ContractMetadata history=(prev=%v len=%d)->(next=%v equal=%v), want absent->exact NameA native bytes",
						ch.PrevExists, len(ch.Prev), ch.NextExists, bytes.Equal(ch.Next, wantMetaANative))
				}
			}
		}
		if !sawMetaHistory {
			t.Fatal("missing ContractMetadata domain change in Tx1 history")
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
			t.Fatal(err)
		}
		mPostFlush := s1.GetContract(addr)
		mPostFlush.TrxHash = append([]byte(nil), trxB...)
		mPostFlush.Name = "MutatedAfterFlush"

		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r1.Hex())
		}
		if committedMeta, okMeta, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractMetadata, contractMetaKVKey); err != nil || !okMeta || !bytes.Equal(committedMeta, wantMetaANative) {
			t.Fatalf("committed ContractMetadata=(len=%d ok=%v err=%v equal=%v), want exact NameA native bytes", len(committedMeta), okMeta, err, bytes.Equal(committedMeta, wantMetaANative))
		}
		fwd, _ := New(r1, db)
		if got := fwd.GetContract(addr); got == nil || got.Name != "NameA" || !bytes.Equal(got.TrxHash, trxA) {
			t.Fatalf("reopened GetContract=%+v, want NameA/trxA", got)
		}
		if got := fwd.GetState(addr, slotK); got != vY {
			t.Fatalf("reopened GetState(K)=%x, want %x (row A.P)", got, vY)
		}
		if rawRow, okRow, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractStorage, rowAP[:]); err != nil || !okRow || !bytes.Equal(rawRow, vY[:]) {
			t.Fatalf("committed physical row A.P=(%x,%v,%v), want Y", rawRow, okRow, err)
		}
	})

	t.Run("contract_meta_encoded_precedence_over_mutated_struct_pointer", func(t *testing.T) {
		addr := testAddr(0xcf)
		trxA := bytes.Repeat([]byte{0x55}, 32)
		trxB := bytes.Repeat([]byte{0x66}, 32)
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "AuthoritativeEncoded", TrxHash: trxA, Version: 1}
		wantNative, err := statecodec.Marshal(metaA)
		if err != nil {
			t.Fatal(err)
		}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		// Directly tamper obj.contractMeta in memory while leaving authoritative
		// contractMetaEncoded intact; every serialization/history/commit path must
		// prefer contractMetaEncoded over the stale struct pointer.
		s1.stateObjects[addr].contractMeta.Name = "StaleMutatedStruct"
		s1.stateObjects[addr].contractMeta.TrxHash = append([]byte(nil), trxB...)

		rawBytes, okRaw, err := s1.GetContractMetadataBytes(addr)
		if err != nil || !okRaw {
			t.Fatalf("GetContractMetadataBytes=(%v,%v)", okRaw, err)
		}
		var decRaw contractpb.SmartContract
		if err := proto.Unmarshal(rawBytes, &decRaw); err != nil {
			t.Fatal(err)
		}
		if decRaw.Name != "AuthoritativeEncoded" || !bytes.Equal(decRaw.TrxHash, trxA) {
			t.Fatalf("GetContractMetadataBytes preferred mutated struct over contractMetaEncoded: %+v", &decRaw)
		}
		writes, known, err := s1.CaptureTransactionWriteSet(m1, nil, nil)
		if err != nil || !known {
			t.Fatalf("CaptureTransactionWriteSet=(known=%v err=%v)", known, err)
		}
		wMeta, okWMeta := writes[TransactionAccessKey{Kind: TransactionAccessContractMetadata, Address: addr}]
		if !okWMeta || !wMeta.Exists {
			t.Fatal("missing ContractMetadata write-set entry")
		}
		var decW contractpb.SmartContract
		if err := proto.Unmarshal(wMeta.Value, &decW); err != nil {
			t.Fatal(err)
		}
		if decW.Name != "AuthoritativeEncoded" || !bytes.Equal(decW.TrxHash, trxA) {
			t.Fatalf("CaptureTransactionWriteSet preferred mutated struct over contractMetaEncoded: %+v", &decW)
		}
		spy := &spyDomainChangePublisher{}
		if err := s1.publishDomainChangesSince(spy, m1, 1); err != nil {
			t.Fatal(err)
		}
		sawMeta := false
		for _, ch := range spy.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
				sawMeta = true
				if ch.PrevExists || !ch.NextExists || !bytes.Equal(ch.Next, wantNative) {
					t.Fatalf("published ContractMetadata did not match authoritative contractMetaEncoded")
				}
			}
		}
		if !sawMeta {
			t.Fatal("missing published ContractMetadata change")
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r1.Hex())
		}
		if committed, okC, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractMetadata, contractMetaKVKey); err != nil || !okC || !bytes.Equal(committed, wantNative) {
			t.Fatalf("committed ContractMetadata did not match authoritative contractMetaEncoded (ok=%v err=%v)", okC, err)
		}
	})

	t.Run("clean_pointer_mutation_then_reset_and_revert_reloads_authoritative_durable_meta", func(t *testing.T) {
		addr := testAddr(0xd1)
		trxA := bytes.Repeat([]byte{0x33}, 32)
		trxB := bytes.Repeat([]byte{0x44}, 32)
		metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableA", TrxHash: trxA, Version: 0}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaA)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		cleanPtr := s2.GetContract(addr)
		if cleanPtr == nil || cleanPtr.Name != "DurableA" {
			t.Fatalf("clean GetContract=%+v, want DurableA", cleanPtr)
		}
		// Mutate returned clean pointer, snapshot, reset, revert!
		cleanPtr.Name = "TamperedClean"
		cleanPtr.TrxHash = append([]byte(nil), trxB...)
		// Also tamper internal clean cache directly to verify kvResetChange.revert drops clean cache.
		if s2.stateObjects[addr].contractMeta != nil {
			s2.stateObjects[addr].contractMeta.Name = "TamperedInternalClean"
		}
		snap := s2.Snapshot()
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)
		if s2.stateObjects[addr].contractMeta != nil {
			t.Fatal("expected kvResetChange.revert to discard clean contractMeta cache")
		}
		if got := s2.GetContract(addr); got == nil || got.Name != "DurableA" || !bytes.Equal(got.TrxHash, trxA) {
			t.Fatalf("after clean reset+revert GetContract=%+v, want DurableA/trxA", got)
		}
	})
}

// Round-12 R11-P1-02: Both copied pending ResetAccountKV AND copied pending
// CreateAccount replacements must preserve copied generation provenance across
// nested DeleteAccount + CreateAccount, rebasing BOTH the inherited incarnation
// and descendants together on detach (for both surviving and reverted recreation,
// across Copy and CopyBlockExecutionBase, with durable gen 5 vs speculative gen 1).
func TestRound12_R11P102_CopiedSpeculativeProvenanceSurvivesNestedRecreation(t *testing.T) {
	for _, inheritedKind := range []string{"copied_reset", "copied_replacement"} {
		for _, revertSnap := range []bool{false, true} {
			for _, copyKind := range []string{"Copy", "CopyBlockExecutionBase"} {
				name := fmt.Sprintf("%s_revert=%v_%s", inheritedKind, revertSnap, copyKind)
				t.Run(name, func(t *testing.T) {
					addr := testAddr(0xd2)
					disk := ethrawdb.NewMemoryDatabase()
					db := NewDatabase(disk)
					t.Cleanup(func() { _ = db.Close() })

					// Seed durable generation 5 with Q0=durable-gen5.
					s1, _ := New(tcommon.Hash{}, db)
					s1.CreateAccount(addr, corepb.AccountType_Contract)
					for i := 0; i < 5; i++ {
						if err := s1.ResetAccountKV(addr); err != nil {
							t.Fatal(err)
						}
					}
					if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0"), []byte("durable-gen5")); err != nil {
						t.Fatal(err)
					}
					r1, err := s1.Commit()
					if err != nil {
						t.Fatal(err)
					}

					s2, _ := New(r1, db)
					if inheritedKind == "copied_reset" {
						acc := types.NewAccount(addr, corepb.AccountType_Contract)
						coreBytes, _ := acc.MarshalStorageCoreV4(addr)
						envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
						reader := testTransactionVersionedReader{
							{Kind: TransactionAccessAccount, Address: addr}: {
								{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
							},
						}
						s2.SetTransactionVersionedValueReader(reader, 2)
						// Speculative reset: 1 -> 2.
						if err := s2.ResetAccountKV(addr); err != nil {
							t.Fatal(err)
						}
						if got := s2.stateObjects[addr].accountKVGeneration; got != 2 {
							t.Fatalf("pre-copy copied_reset gen=%d, want speculative 2", got)
						}
					} else {
						// Speculative replacement over tombstone + absent generation override:
						// genuinely allocates speculative gen 0 (not durable gen 6).
						reader := testTransactionVersionedReader{
							{Kind: TransactionAccessAccount, Address: addr}: {
								{txIndex: 1, value: TransactionWriteValue{Exists: false}},
							},
							{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
								{txIndex: 1, value: TransactionWriteValue{Exists: false}},
							},
						}
						s2.SetTransactionVersionedValueReader(reader, 2)
						s2.CreateAccount(addr, corepb.AccountType_Contract)
						if got := s2.stateObjects[addr].accountKVGeneration; got != 0 {
							t.Fatalf("pre-copy copied_replacement gen=%d, want speculative 0", got)
						}
					}
					if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q_inh"), []byte("inherited-val")); err != nil {
						t.Fatal(err)
					}

					var cp *StateDB
					if copyKind == "Copy" {
						cp, err = s2.Copy()
					} else {
						cp, err = s2.CopyBlockExecutionBase()
					}
					if err != nil {
						t.Fatal(err)
					}
					snapS := cp.Snapshot()
					cp.DeleteAccount(addr)
					cp.CreateAccount(addr, corepb.AccountType_Contract)
					if err := cp.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q_new"), []byte("recreated-val")); err != nil {
						t.Fatal(err)
					}
					wantPreDetach := uint64(3)
					if inheritedKind == "copied_replacement" {
						wantPreDetach = 1
					}
					if got := cp.stateObjects[addr].accountKVGeneration; got != wantPreDetach {
						t.Fatalf("pre-detach recreated copy gen=%d, want speculative %d", got, wantPreDetach)
					}
					cp.SetTransactionVersionedValueReader(nil, 0)
					if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
						t.Fatalf("after detach surviving nested recreation gen=%d, want 7", got)
					}
					if revertSnap {
						cp.RevertToSnapshot(snapS)
						if got := cp.stateObjects[addr].accountKVGeneration; got != 6 {
							t.Fatalf("after revert nested recreation gen=%d, want 6", got)
						}
						if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q_inh")); err != nil || !ok || !bytes.Equal(got, []byte("inherited-val")) {
							t.Fatalf("reverted Q_inh=(%q,%v,%v), want inherited-val", got, ok, err)
						}
						if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q_new")); err != nil || ok {
							t.Fatalf("reverted Q_new=(%q,%v,%v), want absent", got, ok, err)
						}
					}
					if got, ok, err := cp.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
						t.Fatalf("leaked durable gen-5 Q0=(%q,%v,%v)", got, ok, err)
					}
					r2, err := cp.Commit()
					if err != nil {
						t.Fatal(err)
					}
					fwd, _ := New(r2, db)
					wantGen := uint64(7)
					if revertSnap {
						wantGen = 6
					}
					if gotGen, ok, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !ok || gotGen != wantGen {
						t.Fatalf("committed KVGeneration=(%d,%v,%v), want %d", gotGen, ok, err, wantGen)
					}
					if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q0")); err != nil || ok {
						t.Fatalf("reopened leaked durable gen-5 Q0=(%q,%v,%v)", got, ok, err)
					}
				})
			}
		}
	}
}

// Round-12 R11-P1-03: Direct rebind from R1 to empty R2 on a durable-absent
// material wrapper with durable counter 0 must immediately use generation 1
// (never generation 0) so reads under R2 do not expose deleted gen-0 Q=V and
// writes SetAccountKV(Q, V) under R2 do not collapse to a no-op; explicit R2
// generation overrides still apply when present.
func TestRound12_R11P103_DirectRebindComputesEffectiveDurableAbsentNamespace(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	t.Run("empty_R2_does_not_expose_deleted_gen0_or_drop_write", func(t *testing.T) {
		addr := testAddr(0xd3)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		// Block 1: create addr at gen 0 with Q=V. Block 2: delete addr -> counter 0, durable absent.
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m2 := s2.DomainChangeJournalMark()
		s2.DeleteAccount(addr)
		if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
		r1Reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
			},
		}
		emptyR2 := testTransactionVersionedReader{}

		s3, _ := New(r2, db)
		s3.BeginDomainChangeJournalCapture(disk, 3, b3Hash, 3, 3)
		m3 := s3.DomainChangeJournalMark()
		s3.SetTransactionVersionedValueReader(r1Reader, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		// Direct rebind to empty R2!
		s3.SetTransactionVersionedValueReader(emptyR2, 3)
		if gotGen := s3.stateObjects[addr].accountKVGeneration; gotGen != 1 {
			t.Fatalf("after direct rebind to empty R2 generation=%d, want 1", gotGen)
		}
		// Read Q under R2: MUST NOT leak deleted gen-0 Q=V!
		if gotQ, okQ, err := s3.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || okQ {
			t.Fatalf("under empty R2 GetAccountKV(Q)=(%q,%v,%v), want absent", gotQ, okQ, err)
		}
		// Write Q=V under R2: MUST NOT collapse to no-op!
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		if err := s3.FlushDomainChangesSince(m3, 3); err != nil {
			t.Fatal(err)
		}
		r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: 3, BlockHash: b3Hash, ParentHash: b2Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		fwd, _ := New(r3, db)
		if gotQ, okQ, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !okQ || !bytes.Equal(gotQ, []byte("V")) {
			t.Fatalf("reopened Q=(%q,%v,%v), want V", gotQ, okQ, err)
		}
		if gotR, okR, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil || !okR || !bytes.Equal(gotR, []byte("W")) {
			t.Fatalf("reopened R=(%q,%v,%v), want W", gotR, okR, err)
		}
		if rawQ, okRaw, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !okRaw || !bytes.Equal(rawQ, []byte("V")) {
			t.Fatalf("committed gen-1 Q=(%q,%v,%v), want V", rawQ, okRaw, err)
		}
		u2, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 3, BlockHash: b3Hash, ParentHash: b2Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, TxNum: 2},
			r2,
		)
		if err != nil || u2 != r2 {
			t.Fatalf("unwind=(%s,%v), want %s", u2.Hex(), err, r2.Hex())
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("explicit_R2_generation_override_still_applies_and_final_detach_restores_durable_absent_gen", func(t *testing.T) {
		addr := testAddr(0xd4)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		r1, _ := s1.Commit()
		s2, _ := New(r1, db)
		s2.DeleteAccount(addr)
		r2, _ := s2.Commit()

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
		r1Reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}},
			},
		}
		var gen3Bytes [8]byte
		binary.BigEndian.PutUint64(gen3Bytes[:], 3)
		r2Override := testTransactionVersionedReader{
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 2, value: TransactionWriteValue{Exists: true, Value: gen3Bytes[:]}},
			},
		}

		s3, _ := New(r2, db)
		s3.SetTransactionVersionedValueReader(r1Reader, 2)
		if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s3.SetTransactionVersionedValueReader(r2Override, 3)
		if s3.stateObjects[addr].accountKVGeneration != 1 {
			t.Fatalf("before R2 hydration generation=%d, want 1", s3.stateObjects[addr].accountKVGeneration)
		}
		// Hydrating under R2 applies explicit R2 generation override (3).
		_, _, _ = s3.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"))
		if s3.stateObjects[addr].accountKVGeneration != 3 {
			t.Fatalf("under R2 explicit override generation=%d, want 3", s3.stateObjects[addr].accountKVGeneration)
		}
		// Final detach restores durable-absent effective generation 1.
		s3.SetTransactionVersionedValueReader(nil, 0)
		if s3.stateObjects[addr].accountKVGeneration != 1 {
			t.Fatalf("after final detach generation=%d, want 1", s3.stateObjects[addr].accountKVGeneration)
		}
	})
}

// Round-12 R11-P1-04: Hidden replacement of a previously published synthetic
// owner (both gen-1 with durable counter 0 AND gen-0 with no counter) must
// preserve the published synthetic envelope E as AccountLatest's before-image
// in Tx2, rebase past the published synthetic generation (including gen 0),
// emit exact physical KV/generation history, and pass intermediate AsOfTxNum,
// MuHash rebuild, and post-unwind rebuilt parent commitment checks.
func TestRound12_R11P104_HiddenReplacementPreservesPublishedSyntheticAccountHistory(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	for _, withDurableCounter0 := range []bool{true, false} {
		name := "gen1_with_durable_counter0"
		if !withDurableCounter0 {
			name = "gen0_without_durable_counter"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xd5)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			var parentRoot tcommon.Hash
			var parentBlock uint64
			var parentHash tcommon.Hash
			var parentTx uint64
			if withDurableCounter0 {
				s1, _ := New(tcommon.Hash{}, db)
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
				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
				m2 := s2.DomainChangeJournalMark()
				s2.DeleteAccount(addr)
				if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
				if err != nil {
					t.Fatal(err)
				}
				parentRoot = r2
				parentBlock = 2
				parentHash = b2Hash
				parentTx = 2
			} else {
				// Seed an unrelated block 1 so parent commitment exists with addr completely absent.
				other := testAddr(0xd6)
				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(other, corepb.AccountType_Normal)
				s1.AddBalance(other, 10)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}
				parentRoot = r1
				parentBlock = 1
				parentHash = b1Hash
				parentTx = 1
			}

			blockNum := parentBlock + 1
			blockHash := b3Hash
			tx1Num := parentTx + 1
			tx2Num := parentTx + 2
			wantTx1Gen := uint64(0)
			wantTx2Gen := uint64(1)
			if withDurableCounter0 {
				wantTx1Gen = 1
				wantTx2Gen = 2
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envLive := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, wantTx1Gen, tcommon.Hash{})
			liveReader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envLive}},
				},
			}
			tombstoneReader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldExistence}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: false}},
				},
			}

			s3, _ := New(parentRoot, db)
			s3.BeginDomainChangeJournalCapture(disk, blockNum, blockHash, tx1Num, tx2Num)

			// Tx1: Bind live reader, write Q=W, detach and flush -> publishes synthetic envelope E.
			mTx1 := s3.DomainChangeJournalMark()
			s3.SetTransactionVersionedValueReader(liveReader, 2)
			if err := s3.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
				t.Fatal(err)
			}
			s3.SetTransactionVersionedValueReader(nil, 0)
			spy1 := &spyDomainChangePublisher{}
			if err := s3.publishDomainChangesSince(spy1, mTx1, tx1Num); err != nil {
				t.Fatal(err)
			}
			var tx1SynthEnv []byte
			for _, ch := range spy1.changes {
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr && !ch.PrevExists && ch.NextExists {
					tx1SynthEnv = bytes.Clone(ch.Next)
				}
			}
			if len(tx1SynthEnv) == 0 {
				t.Fatal("Tx1 did not publish synthetic AccountLatest envelope E")
			}
			if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
				t.Fatal(err)
			}

			// Tx2: Delete Q (non-material wrapper), hide behind tombstone, create replacement, detach & flush!
			mTx2 := s3.DomainChangeJournalMark()
			if err := s3.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
				t.Fatal(err)
			}
			s3.SetTransactionVersionedValueReader(tombstoneReader, 2)
			if s3.AccountExists(addr) {
				t.Fatal("expected tombstone reader to hide deletion-only wrapper")
			}
			s3.CreateAccount(addr, corepb.AccountType_Contract)
			s3.AddBalance(addr, 500)
			s3.SetTransactionVersionedValueReader(nil, 0)

			if gotGen := s3.stateObjects[addr].accountKVGeneration; gotGen != wantTx2Gen {
				t.Fatalf("Tx2 rebased replacement generation=%d, want %d", gotGen, wantTx2Gen)
			}
			spy2 := &spyDomainChangePublisher{}
			if err := s3.publishDomainChangesSince(spy2, mTx2, tx2Num); err != nil {
				t.Fatal(err)
			}
			wantReplAcc := types.NewAccount(addr, corepb.AccountType_Contract)
			wantReplAcc.SetBalance(500)
			wantReplCore, err := wantReplAcc.MarshalStorageCoreV4(addr)
			if err != nil {
				t.Fatal(err)
			}
			wantReplEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wantReplCore, EmptyKVRoot, wantTx2Gen, tcommon.Hash{})
			var tx2AccNext []byte
			sawAcc, sawGen, sawQInv := false, false, false
			for _, ch := range spy2.changes {
				if ch.Owner != addr {
					continue
				}
				switch ch.FlatDomain {
				case rawdb.StateFlatDomainAccountLatest:
					sawAcc = true
					if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists || !bytes.Equal(ch.Next, wantReplEnv) {
						t.Fatalf("Tx2 AccountLatest prev=(exists=%v equalE=%v) next=(exists=%v equalWant=%v), want E->exact replacement envelope",
							ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists, bytes.Equal(ch.Next, wantReplEnv))
					}
					tx2AccNext = bytes.Clone(ch.Next)
				case rawdb.StateFlatDomainKVGeneration:
					sawGen = true
					if withDurableCounter0 {
						if !ch.PrevExists || binary.BigEndian.Uint64(ch.Prev) != 1 || !ch.NextExists || binary.BigEndian.Uint64(ch.Next) != 2 {
							t.Fatalf("Tx2 KVGeneration=(%x,%v)->(%x,%v), want 1->2", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
					} else {
						if ch.PrevExists || !ch.NextExists || binary.BigEndian.Uint64(ch.Next) != 1 {
							t.Fatalf("Tx2 KVGeneration=(%x,%v)->(%x,%v), want absent->1", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
					}
				case rawdb.StateFlatDomainKVLatest:
					if ch.Generation == wantTx1Gen && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
						sawQInv = true
						if !ch.PrevExists || !bytes.Equal(ch.Prev, []byte("W")) || ch.NextExists {
							t.Fatalf("Tx2 Q inverse=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
					}
				}
			}
			if !sawAcc || !sawGen || !sawQInv {
				t.Fatalf("Tx2 missing expected changes: sawAcc=%v sawGen=%v sawQInv=%v", sawAcc, sawGen, sawQInv)
			}
			if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
				t.Fatal(err)
			}

			r3, _, err := s3.CommitWithStatsOptions(CommitOptions{BlockNumber: blockNum, BlockHash: blockHash, ParentHash: parentHash, CommitmentTxNum: tx2Num})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
			}

			// Intermediate transaction-level AsOf verification at Tx1!
			asOfAccTx1, okAccTx1, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, tx1Num, tx2Num)
			if err != nil || !okAccTx1 || !bytes.Equal(asOfAccTx1, tx1SynthEnv) {
				t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v), want exact published synthetic envelope E (len=%d)",
					len(asOfAccTx1), okAccTx1, err, len(tx1SynthEnv))
			}
			asOfQTx1, okQTx1, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, wantTx1Gen, kvdomains.AccountResourceAux, []byte("Q"), tx1Num, tx2Num)
			if err != nil || !okQTx1 || !bytes.Equal(asOfQTx1, []byte("W")) {
				t.Fatalf("AsOf(Tx1) Q=(%q,%v,%v), want W", asOfQTx1, okQTx1, err)
			}
			// Final committed state at Tx2.
			if committedEnv, okC, err := rawdb.ReadStateAccountLatest(disk, addr); err != nil || !okC || !bytes.Equal(committedEnv, tx2AccNext) {
				t.Fatalf("committed AccountLatest=(len=%d ok=%v err=%v equalNext=%v), want exact published replacement envelope",
					len(committedEnv), okC, err, bytes.Equal(committedEnv, tx2AccNext))
			}
			fwd, _ := New(r3, db)
			if fwd.GetBalance(addr) != 500 || fwd.stateObjects[addr].accountKVGeneration != wantTx2Gen {
				t.Fatalf("committed replacement mismatch: bal=%d gen=%d", fwd.GetBalance(addr), fwd.stateObjects[addr].accountKVGeneration)
			}
			if gotQ, okQ, err := rawdb.ReadStateKVLatest(disk, addr, wantTx1Gen, kvdomains.AccountResourceAux, []byte("Q")); err != nil || okQ {
				t.Fatalf("committed old gen-%d Q=(%q,%v,%v), want absent", wantTx1Gen, gotQ, okQ, err)
			}

			// Whole-block unwind + post-unwind rebuilt parent commitment!
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: blockNum, BlockHash: blockHash, ParentHash: parentHash, TxNum: tx2Num},
				statedomains.CommitmentIdentity{BlockNum: parentBlock, BlockHash: parentHash, TxNum: parentTx},
				parentRoot,
			)
			if err != nil || uParent != parentRoot {
				t.Fatalf("unwind=(%s,%v), want %s", uParent.Hex(), err, parentRoot.Hex())
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != parentRoot {
				t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, parentRoot.Hex())
			}
		})
	}
}

// Round-12 R11-P2-01: Writing or deleting a non-canonical key in
// kvdomains.ContractMetadata (and reverting it) must NOT invalidate typed
// SetContract(nil) intent, preserving deferred ABI deletion in both
// stageFinalContractABIHistory and Commit.
func TestRound12_R11P201_NonCanonicalContractMetadataKeyPreservesTypedIntent(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	for _, op := range []string{"set_extra_then_revert", "delete_extra_then_revert"} {
		t.Run(op, func(t *testing.T) {
			addr := testAddr(0xd7)
			metaD := &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "DurableD", Version: 1}
			abiD := &contractpb.SmartContract_ABI{
				Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "foo", Type: contractpb.SmartContract_ABI_Entry_Function}},
			}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, metaD)
			if err := s1.WriteContractABI(addr, abiD); err != nil {
				t.Fatal(err)
			}
			if op == "delete_extra_then_revert" {
				if err := s1.SetAccountKV(addr, kvdomains.ContractMetadata, []byte("extra"), []byte("seed")); err != nil {
					t.Fatal(err)
				}
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetContract(addr, nil)
			snap := s2.Snapshot()
			if op == "set_extra_then_revert" {
				if err := s2.SetAccountKV(addr, kvdomains.ContractMetadata, []byte("extra"), []byte("val")); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := s2.DeleteAccountKV(addr, kvdomains.ContractMetadata, []byte("extra")); err != nil {
					t.Fatal(err)
				}
			}
			// Even BEFORE revert, typed nil intent must survive non-canonical key mutation!
			if !s2.stateObjects[addr].contractMetaDirty || s2.stateObjects[addr].contractMeta != nil {
				t.Fatalf("non-canonical key write cleared typed SetContract(nil) intent: dirty=%v meta=%v",
					s2.stateObjects[addr].contractMetaDirty, s2.stateObjects[addr].contractMeta)
			}
			s2.RevertToSnapshot(snap)
			if !s2.stateObjects[addr].contractMetaDirty || s2.stateObjects[addr].contractMeta != nil {
				t.Fatalf("non-canonical key revert cleared typed SetContract(nil) intent: dirty=%v meta=%v",
					s2.stateObjects[addr].contractMetaDirty, s2.stateObjects[addr].contractMeta)
			}

			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			fwd, _ := New(r2, db)
			if got := fwd.GetContract(addr); got != nil {
				t.Fatalf("reopened GetContract=%+v, want nil", got)
			}
			if gotABI := fwd.ReadContractABI(addr); gotABI != nil {
				t.Fatalf("reopened ReadContractABI=%+v, want nil (ABI must be deleted)", gotABI)
			}
			u1, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || u1 != r1 {
				t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
				t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-12 R11-P2-02: Nested ResetAccountKV, Delete+CreateAccount, and
// storageOverlayClearChange undo records must finalize present-zero storage
// slots on revert if FinalizeTransaction ran in between, while an unrelated
// ReplaceContractStorageForOverride must NOT falsely advance txFinalizeEpoch.
func TestRound12_R11P202_NestedResetAndRecreationFinalizePresentZeroStorageAndIsolateOverride(t *testing.T) {
	slotK := tcommon.Hash{31: 0x1d}
	v1 := tcommon.Hash{31: 0x77}
	v2 := tcommon.Hash{31: 0x88}

	for _, mode := range []string{"reset_finalize", "recreate_finalize", "overlay_clear_finalize", "unrelated_override_without_finalize"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xd8)
			other := testAddr(0xd9)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slotK, v1)
			rowP := s1.LegacyTVMStorageRowKey(addr, slotK)
			s1.CreateAccount(other, corepb.AccountType_Contract)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.SetState(addr, slotK, tcommon.Hash{})
			if got, exists := s2.GetStateWithExist(addr, slotK); got != (tcommon.Hash{}) || !exists {
				t.Fatalf("initial SetState(0) GetStateWithExist=(%x,%v), want (0,true)", got, exists)
			}
			snap := s2.Snapshot()
			switch mode {
			case "reset_finalize":
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				s2.FinalizeTransaction()
			case "recreate_finalize":
				s2.DeleteAccount(addr)
				s2.CreateAccount(addr, corepb.AccountType_Contract)
				s2.FinalizeTransaction()
			case "overlay_clear_finalize":
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowP[:], v2[:]); err != nil {
					t.Fatal(err)
				}
				s2.FinalizeTransaction()
			case "unrelated_override_without_finalize":
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				// Override on an unrelated contract increments storageTxEpoch, NOT txFinalizeEpoch!
				s2.ReplaceContractStorageForOverride(other, map[tcommon.Hash]tcommon.Hash{slotK: v2}, false)
			}
			s2.RevertToSnapshot(snap)

			got, exists := s2.GetStateWithExist(addr, slotK)
			if mode == "unrelated_override_without_finalize" {
				if got != (tcommon.Hash{}) || !exists {
					t.Fatalf("%s falsely finalized present-zero slot: got=(%x,%v), want (0,true)", mode, got, exists)
				}
			} else {
				if got != (tcommon.Hash{}) || exists {
					t.Fatalf("%s resurrected finalized present-zero slot: got=(%x,%v), want (0,false)", mode, got, exists)
				}
			}
		})
	}
}

// Round-12 R11-P2-03: Implicit generation corrections on detach (durable live
// reload upward OR downward, durable-absent counter+1 recomputation, and
// mixed-owner batch preimage records) must reconcile buffered optimized
// storage preimages to their exact surviving generation.
func TestRound12_R11P203_ImplicitGenerationCorrectionReconcilesStoragePreimages(t *testing.T) {
	slotK := tcommon.Hash{0: 0x03, 31: 0x44}
	vX := tcommon.Hash{31: 0xdd}

	t.Run("durable_live_gen1_implicit_upward_0_to_1_and_downward_3_to_1", func(t *testing.T) {
		for _, specGen := range []uint64{0, 3} {
			t.Run(fmt.Sprintf("specGen_%d_to_1", specGen), func(t *testing.T) {
				addr := testAddr(0xda)
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				if err := s1.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
				addrHash, _, _ := s1.resolveStorageLayout(addr)
				optKey := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
				r1, err := s1.Commit()
				if err != nil {
					t.Fatal(err)
				}

				acc := types.NewAccount(addr, corepb.AccountType_Contract)
				coreBytes, _ := acc.MarshalStorageCoreV4(addr)
				envSpec := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, specGen, tcommon.Hash{})
				reader := testTransactionVersionedReader{
					{Kind: TransactionAccessAccount, Address: addr}: {
						{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envSpec}},
					},
				}

				s2, _ := New(r1, db)
				s2.SetTransactionVersionedValueReader(reader, 2)
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optKey, vX[:]); err != nil {
					t.Fatal(err)
				}
				s2.RecordContractStoragePreimage(addr, optKey, slotK)
				// Detach WITHOUT creating or resetting addr!
				s2.SetTransactionVersionedValueReader(nil, 0)
				if _, err := s2.Commit(); err != nil {
					t.Fatal(err)
				}

				if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optKey); err != nil || !ok || got != slotK {
					t.Fatalf("gen-1 opt preimage=(%x,%v,%v), want %x", got, ok, err, slotK)
				}
				if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, specGen, optKey); err != nil || ok {
					t.Fatalf("stale specGen-%d opt preimage=(%x,%v,%v), want absent", specGen, got, ok, err)
				}
			})
		}
	})

	t.Run("durable_absent_counter0_implicit_0_to_1_and_mixed_owner_batch", func(t *testing.T) {
		addrImplicit := testAddr(0xdb)
		addrExplicit := testAddr(0xdc)
		addrStatic := testAddr(0xdd)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addrImplicit, corepb.AccountType_Contract)
		s1.CreateAccount(addrExplicit, corepb.AccountType_Contract)
		s1.CreateAccount(addrStatic, corepb.AccountType_Contract)
		addrHashImp, _, _ := s1.resolveStorageLayout(addrImplicit)
		addrHashExp, _, _ := s1.resolveStorageLayout(addrExplicit)
		addrHashStat, _, _ := s1.resolveStorageLayout(addrStatic)
		optImp := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashImp, slotK)
		optExp := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashExp, slotK)
		optStat := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHashStat, slotK)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		// Delete addrImplicit so durable counter 0 remains (durable-absent -> effective gen 1).
		s2, _ := New(r1, db)
		s2.DeleteAccount(addrImplicit)
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}

		accImp := types.NewAccount(addrImplicit, corepb.AccountType_Contract)
		coreImp, _ := accImp.MarshalStorageCoreV4(addrImplicit)
		envImpGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreImp, EmptyKVRoot, 0, tcommon.Hash{})
		reader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addrImplicit}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envImpGen0}},
			},
			{Kind: TransactionAccessAccount, Address: addrExplicit}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}

		s3, _ := New(r2, db)
		s3.SetTransactionVersionedValueReader(reader, 2)
		if err := s3.SetAccountKV(addrImplicit, kvdomains.ContractStorage, optImp, vX[:]); err != nil {
			t.Fatal(err)
		}
		s3.CreateAccount(addrExplicit, corepb.AccountType_Contract)
		if err := s3.SetAccountKV(addrStatic, kvdomains.ContractStorage, optStat, vX[:]); err != nil {
			t.Fatal(err)
		}
		recImp, _ := makeStoragePreimageRecord(addrImplicit, 0, optImp, slotK)
		recExp, _ := makeStoragePreimageRecord(addrExplicit, 0, optExp, slotK)
		recStat, _ := makeStoragePreimageRecord(addrStatic, 0, optStat, slotK)
		s3.RecordStoragePreimages([]StoragePreimageRecord{recImp, recExp, recStat})

		s3.SetTransactionVersionedValueReader(nil, 0)
		if _, err := s3.Commit(); err != nil {
			t.Fatal(err)
		}

		// addrImplicit: implicit 0 -> 1.
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addrImplicit, 1, optImp); err != nil || !ok || got != slotK {
			t.Fatalf("addrImplicit gen-1=(%x,%v,%v), want K", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addrImplicit, 0, optImp); err != nil || ok {
			t.Fatalf("addrImplicit stale gen-0=(%x,%v,%v), want absent", got, ok, err)
		}
		// addrExplicit: explicit create 0 -> 1.
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addrExplicit, 1, optExp); err != nil || !ok || got != slotK {
			t.Fatalf("addrExplicit gen-1=(%x,%v,%v), want K", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addrExplicit, 0, optExp); err != nil || ok {
			t.Fatalf("addrExplicit stale gen-0=(%x,%v,%v), want absent", got, ok, err)
		}
		// addrStatic: unchanged at gen 0.
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addrStatic, 0, optStat); err != nil || !ok || got != slotK {
			t.Fatalf("addrStatic gen-0=(%x,%v,%v), want K", got, ok, err)
		}
	})
}

// Round-12 R11-P2-04: Mark-relative shadow overlay for standalone
// collectDomainChangesSince ensures exact physical before-images across:
//   - Counterexample A: ResetAccountKV (and DeleteAccount) after independent relocation
//   - Counterexample B: Repeated storage and generic KV writes without layout change
//   - Counterexample C: Intervening unrelated flush advancing journalMark
//
// Validating exact per-tx changes, intermediate AsOfTxNum, committed rows,
// MuHash rebuild, and post-unwind rebuilt parent commitment.
func TestRound12_R11P204_IndependentCollectionShadowOverlayExactBeforeImages(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	slotK := tcommon.Hash{0: 0x01, 31: 0x99}
	vL := tcommon.Hash{31: 0x10}
	vY := tcommon.Hash{31: 0x22}
	vZ := tcommon.Hash{31: 0x33}
	vW := tcommon.Hash{31: 0x44}

	t.Run("A_reset_and_delete_after_independent_relocation", func(t *testing.T) {
		for _, op := range []string{"reset", "delete"} {
			t.Run(op, func(t *testing.T) {
				addr := testAddr(0xde)
				metaA := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 0}
				metaB := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x34}, 32), Version: 0}
				metaABytes, _ := statecodec.Marshal(metaA)
				metaBBytes, _ := statecodec.Marshal(metaB)

				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addr, corepb.AccountType_Contract)
				s1.SetContract(addr, metaA)
				rowAP := s1.LegacyTVMStorageRowKey(addr, slotK)
				s1.SetState(addr, slotK, vL)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)

				// Tx0 (FLUSHED): K=Y under layout A.
				mTx0 := s2.DomainChangeJournalMark()
				s2.SetState(addr, slotK, vY)
				s2.FinalizeTransaction()
				if err := s2.FlushDomainChangesSince(mTx0, 2); err != nil {
					t.Fatal(err)
				}

				// Tx1 (INDEPENDENTLY COLLECTED): SetContract(B) relocates A.P:Y->L, B.P:absent->Y, meta:A->B.
				mTx1 := s2.DomainChangeJournalMark()
				s2.SetContract(addr, metaB)
				rowBP := s2.LegacyTVMStorageRowKey(addr, slotK)
				s2.FinalizeTransaction()
				ch1, err := s2.collectDomainChangesSince(mTx1, 3)
				if err != nil {
					t.Fatal(err)
				}

				// Tx2 (fresh mark): ResetAccountKV or DeleteAccount!
				mTx2 := s2.DomainChangeJournalMark()
				if op == "reset" {
					if err := s2.ResetAccountKV(addr); err != nil {
						t.Fatal(err)
					}
				} else {
					s2.DeleteAccount(addr)
				}
				s2.FinalizeTransaction()
				ch2, err := s2.collectDomainChangesSince(mTx2, 4)
				if err != nil {
					t.Fatal(err)
				}
				sawBPInv, sawMetaInv := false, false
				for _, ch := range ch2 {
					if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr {
						continue
					}
					if ch.Domain == kvdomains.ContractStorage {
						if bytes.Equal(ch.Key, rowAP[:]) {
							t.Fatalf("%s Tx2 emitted duplicate stale A.P change (%x,%v)->(%x,%v)", op, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
						if bytes.Equal(ch.Key, rowBP[:]) {
							sawBPInv = true
							if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || ch.NextExists {
								t.Fatalf("%s Tx2 B.P inverse=(%x,%v)->(%x,%v), want Y->absent", op, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
							}
						}
					}
					if ch.Domain == kvdomains.ContractMetadata && bytes.Equal(ch.Key, contractMetaKVKey) {
						sawMetaInv = true
						if !ch.PrevExists || !bytes.Equal(ch.Prev, metaBBytes) || !ch.NextExists || !bytes.Equal(ch.Next, metaABytes) {
							t.Fatalf("%s Tx2 meta inverse=(%x,%v)->(%x,%v), want B->A", op, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
						}
					}
				}
				if !sawBPInv || !sawMetaInv {
					t.Fatalf("%s Tx2 missing expected inverses: sawBPInv=%v sawMetaInv=%v", op, sawBPInv, sawMetaInv)
				}

				pub := defaultStateDomainChangeRunner(disk)
				if err := pub.PublishStateDomainChanges(ch1); err != nil {
					t.Fatal(err)
				}
				if err := pub.PublishStateDomainChanges(ch2); err != nil {
					t.Fatal(err)
				}
				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
					t.Fatalf("%s MuHash=%s err=%v want=%s", op, rebuilt.Hex(), err, r2.Hex())
				}
				// Verify exact intermediate AsOfTxNum at Tx0, Tx1, and Tx2!
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowAP[:], 2, 4); err != nil || !ok || !bytes.Equal(got, vY[:]) {
					t.Fatalf("%s AsOf(Tx0) A.P=(%x,%v,%v), want Y", op, got, ok, err)
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowAP[:], 3, 4); err != nil || !ok || !bytes.Equal(got, vL[:]) {
					t.Fatalf("%s AsOf(Tx1) A.P=(%x,%v,%v), want L", op, got, ok, err)
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowBP[:], 3, 4); err != nil || !ok || !bytes.Equal(got, vY[:]) {
					t.Fatalf("%s AsOf(Tx1) B.P=(%x,%v,%v), want Y", op, got, ok, err)
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowBP[:], 4, 4); err != nil || ok {
					t.Fatalf("%s AsOf(Tx2) B.P=(%x,%v,%v), want absent", op, got, ok, err)
				}
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractMetadata, contractMetaKVKey, 3, 4); err != nil || !ok || !bytes.Equal(got, metaBBytes) {
					t.Fatalf("%s AsOf(Tx1) meta=(%x,%v,%v), want B", op, got, ok, err)
				}
				u1, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
					statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
					r1,
				)
				if err != nil || u1 != r1 {
					t.Fatalf("%s unwind=(%s,%v), want %s", op, u1.Hex(), err, r1.Hex())
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
					t.Fatalf("%s post-unwind RebuildMuHashCommitment=(%s,%v), want %s", op, rebuilt.Hex(), err, r1.Hex())
				}
			})
		}
	})

	t.Run("B_repeated_storage_and_generic_kv_writes_without_layout_change", func(t *testing.T) {
		addr := testAddr(0xdf)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		rowP := s1.LegacyTVMStorageRowKey(addr, slotK)
		s1.SetState(addr, slotK, vL)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("v0")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)

		// Tx0 (FLUSHED): K=Y, Q=v1.
		m0 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, vY)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("v1")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}

		// Tx1 (INDEPENDENTLY COLLECTED): K=Z, Q=v2.
		m1Tx := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, vZ)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("v2")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		ch1, err := s2.collectDomainChangesSince(m1Tx, 3)
		if err != nil {
			t.Fatal(err)
		}

		// Tx2 (INDEPENDENTLY COLLECTED): K=W, Q=v3 -> MUST emit Z->W and v2->v3 (NOT Y->W or v1->v3)!
		m2Tx := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, vW)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("v3")); err != nil {
			t.Fatal(err)
		}
		s2.FinalizeTransaction()
		ch2, err := s2.collectDomainChangesSince(m2Tx, 4)
		if err != nil {
			t.Fatal(err)
		}
		sawP, sawQ := false, false
		for _, ch := range ch2 {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr {
				continue
			}
			if ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowP[:]) {
				sawP = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vZ[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vW[:]) {
					t.Fatalf("Tx2 storage P=(%x,%v)->(%x,%v), want Z->W", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
			if ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
				sawQ = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, []byte("v2")) || !ch.NextExists || !bytes.Equal(ch.Next, []byte("v3")) {
					t.Fatalf("Tx2 generic KV Q=(%q,%v)->(%q,%v), want v2->v3", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
		if !sawP || !sawQ {
			t.Fatalf("Tx2 missing expected changes: sawP=%v sawQ=%v", sawP, sawQ)
		}

		pub := defaultStateDomainChangeRunner(disk)
		if err := pub.PublishStateDomainChanges(ch1); err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishStateDomainChanges(ch2); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowP[:], 3, 4); err != nil || !ok || !bytes.Equal(got, vZ[:]) {
			t.Fatalf("AsOf(Tx1) P=(%x,%v,%v), want Z", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 3, 4); err != nil || !ok || !bytes.Equal(got, []byte("v2")) {
			t.Fatalf("AsOf(Tx1) Q=(%q,%v,%v), want v2", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
		}
	})

	t.Run("C_intervening_unrelated_flush_advances_journalMark_without_dropping_overlay", func(t *testing.T) {
		addr1 := testAddr(0xe0)
		addr2 := testAddr(0xe1)
		metaA := &contractpb.SmartContract{ContractAddress: addr1.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 0}
		metaB := &contractpb.SmartContract{ContractAddress: addr1.Bytes(), TrxHash: bytes.Repeat([]byte{0x34}, 32), Version: 0}

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr1, corepb.AccountType_Contract)
		s1.SetContract(addr1, metaA)
		rowAP := s1.LegacyTVMStorageRowKey(addr1, slotK)
		s1.SetState(addr1, slotK, vL)
		s1.CreateAccount(addr2, corepb.AccountType_Normal)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)

		// Tx0 (FLUSHED): addr1 writes K=Y under A.
		m0 := s2.DomainChangeJournalMark()
		s2.SetState(addr1, slotK, vY)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}

		// Tx1 (INDEPENDENTLY COLLECTED): addr1 switches to layout B.
		m1Tx := s2.DomainChangeJournalMark()
		s2.SetContract(addr1, metaB)
		rowBP := s2.LegacyTVMStorageRowKey(addr1, slotK)
		s2.FinalizeTransaction()
		ch1, err := s2.collectDomainChangesSince(m1Tx, 3)
		if err != nil {
			t.Fatal(err)
		}

		// Tx2 (FLUSHED UNRELATED TX): addr2 adds balance -> advances journalMark past Tx1!
		m2Tx := s2.DomainChangeJournalMark()
		s2.AddBalance(addr2, 99)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(m2Tx, 4); err != nil {
			t.Fatal(err)
		}
		if s2.changeSet.journalMark <= m1Tx {
			t.Fatalf("expected unrelated flush to advance journalMark past %d, got %d", m1Tx, s2.changeSet.journalMark)
		}

		// Tx3: addr1 updates K=W -> MUST still see Tx1's layout B (B.P: Y->W, NO stale A.P)!
		m3Tx := s2.DomainChangeJournalMark()
		s2.SetState(addr1, slotK, vW)
		s2.FinalizeTransaction()
		ch3, err := s2.collectDomainChangesSince(m3Tx, 5)
		if err != nil {
			t.Fatal(err)
		}
		sawBP := false
		for _, ch := range ch3 {
			if ch.FlatDomain != rawdb.StateFlatDomainKVLatest || ch.Owner != addr1 || ch.Domain != kvdomains.ContractStorage {
				continue
			}
			if bytes.Equal(ch.Key, rowAP[:]) {
				t.Fatalf("Tx3 emitted stale A.P change (%x,%v)->(%x,%v)", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			if bytes.Equal(ch.Key, rowBP[:]) {
				sawBP = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, vY[:]) || !ch.NextExists || !bytes.Equal(ch.Next, vW[:]) {
					t.Fatalf("Tx3 B.P=(%x,%v)->(%x,%v), want Y->W", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
		if !sawBP {
			t.Fatal("Tx3 omitted expected B.P: Y->W change")
		}
		pub := defaultStateDomainChangeRunner(disk)
		if err := pub.PublishStateDomainChanges(ch1); err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishStateDomainChanges(ch3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr1, 0, kvdomains.ContractStorage, rowBP[:], 3, 5); err != nil || !ok || !bytes.Equal(got, vY[:]) {
			t.Fatalf("AsOf(Tx1) B.P=(%x,%v,%v), want Y", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr1, 0, kvdomains.ContractStorage, rowBP[:], 5, 5); err != nil || !ok || !bytes.Equal(got, vW[:]) {
			t.Fatalf("AsOf(Tx3) B.P=(%x,%v,%v), want W", got, ok, err)
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("post-unwind RebuildMuHashCommitment=(%s,%v), want %s", rebuilt.Hex(), err, r1.Hex())
		}
	})
}

// Round-12 R11-P2-06: When a durable AccountLatest read fails on an uncached
// address while a live TransactionVersionedValueReader supplies a valid account
// envelope for that address, getStateObjectWithoutAccess must stop immediately
// without hydrating or installing a real wrapper, GetOrCreateAccount must return
// a detached placeholder on every repeated call, AccountExists must stay false,
// internal creation must not append journal entries, and Commit must fail closed.
func TestRound12_R11P206_FailedDurableAccountReadDoesNotHydrateFromVersionedReader(t *testing.T) {
	addr := testAddr(0xe2)
	injectedErr := errors.New("injected durable AccountLatest read failure")
	accKey := rawdb.StateAccountLatestCommitmentKey(addr)

	baseDisk := ethrawdb.NewMemoryDatabase()
	var armed atomic.Bool
	faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: accKey, armed: &armed, err: injectedErr}
	db := NewDatabase(faultDisk)
	t.Cleanup(func() { _ = db.Close() })

	liveAcc := types.NewAccount(addr, corepb.AccountType_Normal)
	liveAcc.SetBalance(1234)
	coreBytes, _ := liveAcc.MarshalStorageCoreV4(addr)
	liveEnv := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: liveEnv}},
		},
	}

	s, _ := New(tcommon.Hash{}, db)
	s.SetTransactionVersionedValueReader(liveReader, 2)
	jLenBefore := s.journal.length()

	armed.Store(true)
	w1 := s.GetOrCreateAccount(addr)
	armed.Store(false)

	if w1 == nil || w1.Account() == nil {
		t.Fatal("expected non-nil detached placeholder from GetOrCreateAccount")
	}
	w1.Account().SetBalance(9999)
	if !errors.Is(s.Error(), injectedErr) {
		t.Fatalf("sticky s.Error()=%v, want %v", s.Error(), injectedErr)
	}
	if s.stateObjects[addr] != nil {
		t.Fatalf("failed durable read installed wrapper into stateObjects: %+v", s.stateObjects[addr])
	}
	if _, dirty := s.dirtyObjects[addr]; dirty {
		t.Fatal("failed durable read polluted dirtyObjects")
	}
	if s.AccountExists(addr) {
		t.Fatal("AccountExists must remain false after failed durable AccountLatest read")
	}
	// Repeated GetOrCreateAccount and internal CreateAccount must stay fail-closed and detached.
	w2 := s.GetOrCreateAccount(addr)
	if w2 == nil || w2.Account() == nil || w2 == w1 {
		t.Fatalf("repeated GetOrCreateAccount should return fresh detached placeholder, got %v", w2)
	}
	s.CreateAccount(addr, corepb.AccountType_Normal)
	if s.stateObjects[addr] != nil {
		t.Fatal("CreateAccount installed wrapper despite sticky durable AccountLatest error")
	}
	if s.journal.length() != jLenBefore {
		t.Fatalf("failed calls appended %d journal entries", s.journal.length()-jLenBefore)
	}
	s.SetTransactionVersionedValueReader(nil, 0)
	if _, err := s.Commit(); !errors.Is(err, injectedErr) {
		t.Fatalf("Commit error=%v, want error wrapping %v", err, injectedErr)
	}

	t.Run("malformed_durable_account_envelope_fails_closed", func(t *testing.T) {
		badAddr := testAddr(0xd9)
		badDisk := ethrawdb.NewMemoryDatabase()
		badDB := NewDatabase(badDisk)
		t.Cleanup(func() { _ = badDB.Close() })
		seed, err := New(tcommon.Hash{}, badDB)
		if err != nil {
			t.Fatal(err)
		}
		seed.CreateAccount(testAddr(0xc0), corepb.AccountType_Normal)
		rSeed, err := seed.Commit()
		if err != nil {
			t.Fatal(err)
		}
		rawdb.WriteStateAccountLatest(badDisk, badAddr, []byte{0xff, 0x00, 0x01, 0x02})

		sb, err := New(rSeed, badDB)
		if err != nil {
			t.Fatal(err)
		}
		jBefore := sb.journal.length()
		w := sb.GetOrCreateAccount(badAddr)
		if w == nil || w.Account() == nil {
			t.Fatal("expected non-nil detached placeholder on malformed durable account")
		}
		if sb.Error() == nil {
			t.Fatal("expected sticky decode error on malformed durable AccountLatest envelope")
		}
		if sb.stateObjects[badAddr] != nil || len(sb.dirtyObjects) != 0 || sb.journal.length() != jBefore {
			t.Fatalf("malformed durable account polluted state: obj=%v dirty=%d jDelta=%d",
				sb.stateObjects[badAddr], len(sb.dirtyObjects), sb.journal.length()-jBefore)
		}
	})

	t.Run("durable_account_address_mismatch_fails_closed", func(t *testing.T) {
		keyAddr := testAddr(0xda)
		otherAddr := testAddr(0xdb)
		wrongAcc := types.NewAccount(otherAddr, corepb.AccountType_Normal)
		wrongAcc.SetBalance(55)
		// Marshal valid V4 (GTRC) storage core with explicit embedded otherAddr
		// (omitting owner-elision so UnmarshalAccountStorageCoreV4 decodes cleanly
		// and hits the explicit address mismatch check at statedb.go:7382).
		wrongCore, err := wrongAcc.MarshalStorageCoreV4()
		if err != nil {
			t.Fatal(err)
		}
		if !types.IsAccountStorageCoreV4(wrongCore) {
			t.Fatal("expected valid GTRC V4 storage core encoding")
		}
		wrongEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wrongCore, EmptyKVRoot, 0, tcommon.Hash{})
		badDisk := ethrawdb.NewMemoryDatabase()
		badDB := NewDatabase(badDisk)
		t.Cleanup(func() { _ = badDB.Close() })
		seed, err := New(tcommon.Hash{}, badDB)
		if err != nil {
			t.Fatal(err)
		}
		seed.CreateAccount(testAddr(0xc1), corepb.AccountType_Normal)
		rSeed, err := seed.Commit()
		if err != nil {
			t.Fatal(err)
		}
		rawdb.WriteStateAccountLatest(badDisk, keyAddr, wrongEnv)

		sb, err := New(rSeed, badDB)
		if err != nil {
			t.Fatal(err)
		}
		jBefore := sb.journal.length()
		w := sb.GetOrCreateAccount(keyAddr)
		if w == nil || w.Account() == nil {
			t.Fatal("expected non-nil detached placeholder on durable address mismatch")
		}
		if sb.Error() == nil || !strings.Contains(sb.Error().Error(), "rooted account address mismatch") {
			t.Fatalf("expected rooted account address mismatch error, got %v", sb.Error())
		}
		if sb.stateObjects[keyAddr] != nil || len(sb.dirtyObjects) != 0 || sb.journal.length() != jBefore {
			t.Fatalf("address mismatch polluted state: obj=%v dirty=%d jDelta=%d",
				sb.stateObjects[keyAddr], len(sb.dirtyObjects), sb.journal.length()-jBefore)
		}
	})

	t.Run("R12_P2_06_cached_versioned_hydration_after_prior_error_and_malformed_versioned_envelope", func(t *testing.T) {
		addrA := testAddr(0xdc)
		addrB := testAddr(0xdd)
		errB := errors.New("injected durable AccountLatest failure on B")
		var armedB atomic.Bool
		baseDisk := ethrawdb.NewMemoryDatabase()
		baseDB := NewDatabase(baseDisk)
		t.Cleanup(func() { _ = baseDB.Close() })

		sSeed, _ := New(tcommon.Hash{}, baseDB)
		sSeed.CreateAccount(addrA, corepb.AccountType_Normal)
		sSeed.AddBalance(addrA, 111)
		sSeed.CreateAccount(addrB, corepb.AccountType_Normal)
		sSeed.AddBalance(addrB, 222)
		rSeed, err := sSeed.Commit()
		if err != nil {
			t.Fatal(err)
		}

		faultDiskB := &failOnKeyGetDB{
			Database: baseDisk,
			failKey:  rawdb.StateAccountLatestCommitmentKey(addrB),
			armed:    &armedB,
			err:      errB,
		}
		faultDBB := NewDatabase(faultDiskB)
		t.Cleanup(func() { _ = faultDBB.Close() })

		sCached, _ := New(rSeed, faultDBB)
		// Warm addrA into stateObjects BEFORE binding versioned reader.
		if bal := sCached.GetBalance(addrA); bal != 111 {
			t.Fatalf("warmed addrA balance=%d, want 111", bal)
		}
		origPtrA := sCached.stateObjects[addrA]
		if origPtrA == nil {
			t.Fatal("expected warmed addrA wrapper in stateObjects")
		}

		accAOverride := types.NewAccount(addrA, corepb.AccountType_Contract)
		accAOverride.SetBalance(999)
		coreAOverride, _ := accAOverride.MarshalStorageCoreV4(addrA)
		envAOverride := appendStateAccountV2Fields(nil, StateAccountVersion, coreAOverride, EmptyKVRoot, 4, tcommon.Hash{})
		rOverride := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addrA}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envAOverride}},
			},
		}
		sCached.SetTransactionVersionedValueReader(rOverride, 2)
		jBefore := sCached.journal.length()

		// Trigger sticky error on addrB.
		armedB.Store(true)
		_ = sCached.GetBalance(addrB)
		armedB.Store(false)
		if !errors.Is(sCached.Error(), errB) {
			t.Fatalf("sticky error=%v, want %v", sCached.Error(), errB)
		}

		// Accessing cached, unhydrated addrA MUST fail closed without overwriting
		// origPtrA or touching hydration maps/journal.
		if got := sCached.GetBalance(addrA); got != 0 {
			t.Fatalf("GetBalance(addrA) after sticky error=%d, want 0 (fail-closed)", got)
		}
		wA := sCached.GetOrCreateAccount(addrA)
		if wA == nil || wA.Account() == nil || wA == origPtrA {
			t.Fatal("GetOrCreateAccount(addrA) after sticky error must return fresh detached placeholder")
		}
		if sCached.stateObjects[addrA] != origPtrA {
			t.Fatal("cached stateObjects[addrA] pointer was replaced despite sticky error")
		}
		if origPtrA.account.Balance() != 111 || origPtrA.account.Proto().GetType() != corepb.AccountType_Normal || origPtrA.accountKVGeneration != 0 {
			t.Fatalf("cached origPtrA was mutated despite sticky error: bal=%d type=%v gen=%d",
				origPtrA.account.Balance(), origPtrA.account.Proto().GetType(), origPtrA.accountKVGeneration)
		}
		if _, ok := sCached.transactionVersionedHydrated[addrA]; ok {
			t.Fatal("addrA was marked hydrated despite sticky error")
		}
		if _, ok := sCached.transactionVersionedMissing[addrA]; ok {
			t.Fatal("addrA was marked missing despite sticky error")
		}
		if _, ok := sCached.transactionVersionedHidden[addrA]; ok {
			t.Fatal("addrA was moved to hidden despite sticky error")
		}
		if sCached.journal.length() != jBefore {
			t.Fatalf("journal grew by %d entries despite sticky error", sCached.journal.length()-jBefore)
		}

		// Also verify malformed versioned envelope directly on a cached wrapper
		// leaves origObj, stateObjects, and hydration maps untouched.
		sMal, _ := New(rSeed, baseDB)
		if bal := sMal.GetBalance(addrA); bal != 111 {
			t.Fatalf("warmed sMal addrA balance=%d, want 111", bal)
		}
		origMalPtr := sMal.stateObjects[addrA]
		badVerReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addrA}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte{0xff, 0x01, 0x02}}},
			},
		}
		sMal.SetTransactionVersionedValueReader(badVerReader, 2)
		if sMal.AccountExists(addrA) {
			t.Fatal("AccountExists must fail closed on malformed versioned envelope")
		}
		if sMal.Error() == nil {
			t.Fatal("expected sticky error on malformed versioned envelope")
		}
		if sMal.stateObjects[addrA] != origMalPtr || origMalPtr.account.Balance() != 111 {
			t.Fatal("malformed versioned envelope evicted or mutated cached wrapper")
		}
		if _, ok := sMal.transactionVersionedHydrated[addrA]; ok {
			t.Fatal("malformed versioned envelope marked cached wrapper hydrated")
		}
		if _, ok := sMal.transactionVersionedMissing[addrA]; ok {
			t.Fatal("malformed versioned envelope marked cached wrapper missing")
		}
	})
}

// Round-12 R11-P3-01:
//   - (a) Repeated transient storage slot rollbacks keep dirtyStoragePhysIdx
//     (legacyByRow and optByHash) at constant O(1) live cardinality with zero
//     stale candidates, and cross-index clears remove from both reverse maps.
//   - (b) Synthetic owner disappearance via zero-storage finalization + eviction
//     purges flushedPhysicalKV, flushedKVByAddrGen, flushedStorageSlots, and
//     flushedStorageSlotsByAddrGen cleanly after pending updates are installed.
func TestRound12_R11P301_DirtyPhysIndexRollbackAndSyntheticZeroFinalizeCleanup(t *testing.T) {
	t.Run("a_repeated_transient_slot_rollbacks_keep_constant_live_index_cardinality", func(t *testing.T) {
		addr := testAddr(0xe3)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x51}, 32), Version: 1})
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		anchorSlot := tcommon.Hash{31: 0x01}
		s2.SetState(addr, anchorSlot, tcommon.Hash{31: 0xaa})
		// Trigger BOTH reverse index maps (optByHash AND legacyByRow) with unrelated physical writes.
		probeSlot := tcommon.Hash{31: 0x02}
		probeOpt := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, probeSlot)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, probeOpt, tcommon.Hash{31: 0xbb}.Bytes()); err != nil {
			t.Fatal(err)
		}
		probeLeg := s2.LegacyTVMStorageRowKey(addr, probeSlot)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, probeLeg[:], tcommon.Hash{31: 0xbc}.Bytes()); err != nil {
			t.Fatal(err)
		}
		obj := s2.stateObjects[addr]
		if obj == nil {
			t.Fatal("expected cached stateObject for anchor address")
		}
		if obj.dirtyStoragePhysIdx == nil || len(obj.dirtyStoragePhysIdx.optByHash) != 1 || len(obj.dirtyStoragePhysIdx.legacyByRow) != 1 {
			t.Fatalf("expected both optByHash and legacyByRow built with 1 anchor slot, got %+v", obj.dirtyStoragePhysIdx)
		}
		// Run N=120 transient slot snapshot + write + revert cycles.
		const nIters = 120
		for i := 0; i < nIters; i++ {
			var transient tcommon.Hash
			binary.BigEndian.PutUint32(transient[28:], uint32(1000+i))
			snap := s2.Snapshot()
			s2.SetState(addr, transient, tcommon.Hash{31: byte(i%200 + 1)})
			s2.RevertToSnapshot(snap)
		}
		if len(obj.dirtyStorage) != 1 || len(obj.dirtyStoragePhysIdx.optByHash) != 1 || len(obj.dirtyStoragePhysIdx.legacyByRow) != 1 {
			t.Fatalf("stale reverse index entries leaked: dirty=%d optByHash=%d legacyByRow=%d, want (1,1,1)",
				len(obj.dirtyStorage), len(obj.dirtyStoragePhysIdx.optByHash), len(obj.dirtyStoragePhysIdx.legacyByRow))
		}
		// Cross-index clear via optimized key MUST remove anchorSlot from BOTH optByHash AND legacyByRow!
		anchorOpt := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, anchorSlot)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, anchorOpt, tcommon.Hash{31: 0xcc}.Bytes()); err != nil {
			t.Fatal(err)
		}
		if len(obj.dirtyStorage) != 0 || len(obj.dirtyStoragePhysIdx.optByHash) != 0 || len(obj.dirtyStoragePhysIdx.legacyByRow) != 0 {
			t.Fatalf("cross-index clear left stale entries: dirty=%d optByHash=%d legacyByRow=%d, want (0,0,0)",
				len(obj.dirtyStorage), len(obj.dirtyStoragePhysIdx.optByHash), len(obj.dirtyStoragePhysIdx.legacyByRow))
		}
	})

	t.Run("b_synthetic_owner_zero_storage_finalize_purges_flushed_secondary_indexes", func(t *testing.T) {
		addr := testAddr(0xe4)
		slotK := tcommon.Hash{31: 0x07}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		// Seed unrelated block 1 so addr is durable-absent.
		other := testAddr(0xe5)
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(other, corepb.AccountType_Normal)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}},
			},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

		// Tx1: Bind live reader, write nonzero storage slot, detach, finalize & flush -> synthetic owner flushed.
		mTx1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		s2.SetState(addr, slotK, tcommon.Hash{31: 0xaa})
		s2.SetTransactionVersionedValueReader(nil, 0)
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
			t.Fatal(err)
		}
		if len(s2.changeSet.flushedSyntheticOwners) != 1 || len(s2.changeSet.flushedStorageSlots) != 1 {
			t.Fatalf("expected flushed synthetic owner + 1 slot, got synth=%d slots=%d",
				len(s2.changeSet.flushedSyntheticOwners), len(s2.changeSet.flushedStorageSlots))
		}

		// Tx2: Write zero to slotK, FinalizeTransaction, flush -> wrapper becomes non-material,
		// evicted on flush, and ALL flushed physical/slot/synthetic indexes MUST be purged!
		mTx2 := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, tcommon.Hash{})
		s2.FinalizeTransaction()
		if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
			t.Fatal(err)
		}
		if s2.stateObjects[addr] != nil {
			t.Fatalf("expected non-material synthetic wrapper evicted after zero-storage flush")
		}
		if len(s2.changeSet.flushedSyntheticOwners) != 0 ||
			len(s2.changeSet.flushedPhysicalKV) != 0 ||
			len(s2.changeSet.flushedKVByAddrGen) != 0 ||
			len(s2.changeSet.flushedStorageSlots) != 0 ||
			len(s2.changeSet.flushedStorageSlotsByAddrGen) != 0 {
			t.Fatalf("stale synthetic disappearance indexes remain: synth=%d phys=%d kvAG=%d slots=%d slotAG=%d",
				len(s2.changeSet.flushedSyntheticOwners),
				len(s2.changeSet.flushedPhysicalKV),
				len(s2.changeSet.flushedKVByAddrGen),
				len(s2.changeSet.flushedStorageSlots),
				len(s2.changeSet.flushedStorageSlotsByAddrGen))
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		u1, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || u1 != r1 {
			t.Fatalf("unwind=(%s,%v), want %s", u1.Hex(), err, r1.Hex())
		}
	})
}

// Round-12 R11-P3-02: Deterministic linear O(N) work verification across all
// three former quadratic paths:
//   - (a) N copied pending resets each with a buffered preimage -> single O(N) preimage pass on detach
//   - (b) N owners staged then all reset within one collection -> single O(N) discardFilterVisits pass
//   - (c) 1 completed flush followed by N independently marked collections -> exact O(1)-per-step shadow overlay
func TestRound12_R11P302_LinearUnbindPreimageBatchDiscardAndIndependentCollections(t *testing.T) {
	t.Run("a_copied_pending_resets_with_preimages_single_O_N_pass", func(t *testing.T) {
		const nOwners = 120
		slotK := tcommon.Hash{31: 0x15}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		owners := make([]tcommon.Address, nOwners)
		optKeys := make([][]byte, nOwners)
		s1, _ := New(tcommon.Hash{}, db)
		for i := 0; i < nOwners; i++ {
			var addr tcommon.Address
			addr[0] = 0x41
			addr[18] = 0xe6
			addr[20] = byte(i + 1)
			owners[i] = addr
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optKeys[i] = appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		reader := testTransactionVersionedReader{}
		for _, addr := range owners {
			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
			reader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}},
			}
		}

		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(reader, 2)
		for _, addr := range owners {
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		for i, addr := range owners {
			cp.RecordContractStoragePreimage(addr, optKeys[i], slotK)
		}
		cp.versionedUnbindPreimageVisits = 0
		cp.SetTransactionVersionedValueReader(nil, 0)
		// One O(N) pass during storagePreimageChange scan + one O(N) bulk pass = at most 2*N (vs N*N = 14,400!).
		if cp.versionedUnbindPreimageVisits == 0 || cp.versionedUnbindPreimageVisits > uint64(nOwners*2) {
			t.Fatalf("versionedUnbindPreimageVisits=%d outside (0,%d] for %d owners", cp.versionedUnbindPreimageVisits, nOwners*2, nOwners)
		}
		if _, err := cp.Commit(); err != nil {
			t.Fatal(err)
		}
		for i, addr := range owners {
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, optKeys[i]); err != nil || !ok || got != slotK {
				t.Fatalf("owner[%d] gen-2 preimage=(%x,%v,%v), want K", i, got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optKeys[i]); err != nil || ok {
				t.Fatalf("owner[%d] stale gen-1 preimage=(%x,%v,%v), want absent", i, got, ok, err)
			}
		}
	})

	t.Run("b_N_staged_KV_writes_then_N_resets_single_O_N_filter_pass", func(t *testing.T) {
		const nOwners = 120
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		owners := make([]tcommon.Address, nOwners)
		s1, _ := New(tcommon.Hash{}, db)
		for i := 0; i < nOwners; i++ {
			var addr tcommon.Address
			addr[0] = 0x41
			addr[18] = 0xe7
			addr[20] = byte(i + 1)
			owners[i] = addr
			s1.CreateAccount(addr, corepb.AccountType_Contract)
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		m := s2.DomainChangeJournalMark()
		for i, addr := range owners {
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("pre"), []byte{byte(i + 1)}); err != nil {
				t.Fatal(err)
			}
		}
		for i, addr := range owners {
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("post"), []byte{byte(i + 1)}); err != nil {
				t.Fatal(err)
			}
		}
		s2.changeSet.discardFilterVisits = 0
		ch, err := s2.collectDomainChangesSince(m, 2)
		if err != nil {
			t.Fatal(err)
		}
		// Exactly 2*N touches examined once (N pre + N post), NOT O(N^2)!
		if s2.changeSet.discardFilterVisits != uint64(nOwners*2) {
			t.Fatalf("discardFilterVisits=%d, want exact linear %d", s2.changeSet.discardFilterVisits, nOwners*2)
		}
		seenPost := make(map[tcommon.Address]byte, nOwners)
		for _, c := range ch {
			if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Domain == kvdomains.AccountResourceAux {
				if bytes.Equal(c.Key, []byte("pre")) {
					t.Fatalf("discarded pre-reset key emitted for %s", c.Owner.Hex())
				}
				if bytes.Equal(c.Key, []byte("post")) {
					if c.Generation != 1 || c.PrevExists || !c.NextExists || len(c.Next) != 1 {
						t.Fatalf("unexpected post-reset KV change for %s: gen=%d prev=%v next=(%x,%v)",
							c.Owner.Hex(), c.Generation, c.PrevExists, c.Next, c.NextExists)
					}
					if _, dup := seenPost[c.Owner]; dup {
						t.Fatalf("duplicate post-reset KV change emitted for %s", c.Owner.Hex())
					}
					seenPost[c.Owner] = c.Next[0]
				}
			}
		}
		if len(seenPost) != nOwners {
			t.Fatalf("emitted %d unique post-reset KV owners, want %d", len(seenPost), nOwners)
		}
		for i, addr := range owners {
			if got, ok := seenPost[addr]; !ok || got != byte(i+1) {
				t.Fatalf("owner[%d] post-reset value=(%d,%v), want (%d,true)", i, got, ok, byte(i+1))
			}
		}
		_ = b1Hash
	})

	t.Run("c_one_flush_followed_by_N_independent_collections_exact_chain", func(t *testing.T) {
		const nSteps = 120
		addr := testAddr(0xe8)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("seq"), []byte{0}); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2+nSteps))
		// Step 0 flushed.
		m0 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("seq"), []byte{1}); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}

		s2.changeSet.journalScanEntries = 0
		s2.changeSet.flushedKVLookupVisits = 0
		s2.changeSet.flushedSlotSecondaryVisits = 0
		pub := defaultStateDomainChangeRunner(disk)
		for step := 1; step <= nSteps; step++ {
			mStep := s2.DomainChangeJournalMark()
			wantPrev := byte(step)
			wantNext := byte(step + 1)
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("seq"), []byte{wantNext}); err != nil {
				t.Fatal(err)
			}
			ch, err := s2.collectDomainChangesSince(mStep, uint64(2+step))
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, c := range ch {
				if c.FlatDomain == rawdb.StateFlatDomainKVLatest && c.Owner == addr && c.Domain == kvdomains.AccountResourceAux && bytes.Equal(c.Key, []byte("seq")) {
					found = true
					if !c.PrevExists || len(c.Prev) != 1 || c.Prev[0] != wantPrev || !c.NextExists || len(c.Next) != 1 || c.Next[0] != wantNext {
						t.Fatalf("step %d seq=(%x,%v)->(%x,%v), want %x->%x", step, c.Prev, c.PrevExists, c.Next, c.NextExists, wantPrev, wantNext)
					}
				}
			}
			if !found {
				t.Fatalf("step %d missing seq change", step)
			}
			if err := pub.PublishStateDomainChanges(ch); err != nil {
				t.Fatal(err)
			}
		}
		// Exact O(1) journal entries scanned per step (120 total, NOT O(N^2) = 7260 prefix rescans!).
		if s2.changeSet.journalScanEntries != uint64(nSteps) || s2.changeSet.flushedKVLookupVisits != 0 || s2.changeSet.flushedSlotSecondaryVisits != 0 {
			t.Fatalf("expected exact %d linear journal scans and 0 secondary scans across %d steps, got journal=%d kv=%d slot=%d",
				nSteps, nSteps, s2.changeSet.journalScanEntries, s2.changeSet.flushedKVLookupVisits, s2.changeSet.flushedSlotSecondaryVisits)
		}
		if s2.changeSet.collectedOverlay == nil || len(s2.changeSet.collectedOverlay.frames) != nSteps-1 {
			t.Fatalf("expected %d incremental O(1) overlay frames, got %v", nSteps-1, s2.changeSet.collectedOverlay)
		}
		// Positive control: a 3-entry preview from earlier mark scans exact 3 journal entries.
		s2.changeSet.journalScanEntries = 0
		if _, err := s2.collectDomainChangesSince(s2.DomainChangeJournalMark()-3, uint64(2+nSteps)); err != nil {
			t.Fatal(err)
		}
		if s2.changeSet.journalScanEntries != 3 {
			t.Fatalf("positive control 3-entry scan recorded journalScanEntries=%d, want 3", s2.changeSet.journalScanEntries)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: uint64(2 + nSteps)})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		// Spot-check intermediate AsOfTxNum across the independent chain.
		for _, checkStep := range []int{1, nSteps / 2, nSteps} {
			got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("seq"), uint64(2+checkStep), uint64(2+nSteps))
			if err != nil || !ok || len(got) != 1 || got[0] != byte(checkStep+1) {
				t.Fatalf("AsOf(step=%d) seq=(%x,%v,%v), want %x", checkStep, got, ok, err, byte(checkStep+1))
			}
		}
	})
}

// Round-12 R11-P3-03: stageFinalContractABIHistory must append ContractABI
// deletion journal entries in deterministic ascending address byte order
// regardless of Go map iteration order over dirtyContractMeta.
func TestRound12_R11P303_StageFinalContractABIHistoryDeterministicJournalOrder(t *testing.T) {
	const nContracts = 10
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	abi := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{{Name: "bar", Type: contractpb.SmartContract_ABI_Entry_Function}},
	}

	addrs := make([]tcommon.Address, nContracts)
	for i := 0; i < nContracts; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[18] = 0xe9
		addr[20] = byte(nContracts - i) // inserted in reverse order
		addrs[i] = addr
	}
	wantSorted := append([]tcommon.Address(nil), addrs...)
	slices.SortFunc(wantSorted, func(a, b tcommon.Address) int {
		return bytes.Compare(a[:], b[:])
	})

	for trial := 0; trial < 5; trial++ {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		s1, _ := New(tcommon.Hash{}, db)
		for _, addr := range addrs {
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Name: "C"})
			if err := s1.WriteContractABI(addr, abi); err != nil {
				t.Fatal(err)
			}
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
		for _, addr := range addrs {
			s2.SetContract(addr, nil)
		}
		jBefore := s2.journal.length()
		if err := s2.stageFinalContractABIHistory(); err != nil {
			t.Fatal(err)
		}
		var stagedOrder []tcommon.Address
		for _, entry := range s2.journal.entries[jBefore:] {
			if kc, ok := entry.(kvChange); ok {
				if domain, _, okSplit := splitKVCompositeKeyString(kc.mapKey); okSplit && domain == kvdomains.ContractABI {
					stagedOrder = append(stagedOrder, kc.address)
				}
			}
		}
		if !slices.Equal(stagedOrder, wantSorted) {
			t.Fatalf("trial %d stageFinalContractABIHistory journal order = %v, want sorted %v", trial, stagedOrder, wantSorted)
		}
		_ = db.Close()
		_ = b1Hash
	}
}

// ============================================================================
// Round-13 Discriminating Regressions (R12-P1-01..03, R12-P2-01..06, R12-P3-01..02)
// ============================================================================

// Round-13 R12-P1-01: Terminal DeleteAccount AND SelfDestruct of a previously
// flushed synthetic owner while bound to a versioned reader MUST preserve the
// effective published synthetic generation on unbind (never regressing to the
// pre-block durable counter 0), emit exact AccountLatest/KVLatest/KVGeneration
// history, preserve Tx1 AsOfTxNum, commit the exact generation counter, isolate
// subsequent recreation, and unwind cleanly to the rebuilt parent commitment.
func TestRound13_R12P101_TerminalDeleteAndSelfDestructOfFlushedSyntheticOwner(t *testing.T) {
	for _, deleteKind := range []string{"DeleteAccount", "SelfDestruct"} {
		for _, withDurableCounter0 := range []bool{true, false} {
			name := fmt.Sprintf("%s_counter0=%v", deleteKind, withDurableCounter0)
			t.Run(name, func(t *testing.T) {
				addr := testAddr(0xf0)
				other := testAddr(0xf1)
				b1Hash := tcommon.Hash{31: 1}
				b2Hash := tcommon.Hash{31: 2}
				b3Hash := tcommon.Hash{31: 3}

				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				// Seed parent state: either deleted gen-0 account (durable counter 0)
				// or brand-new absent address (no durable counter).
				var (
					parentRoot  tcommon.Hash
					parentBlock uint64
					parentHash  tcommon.Hash
					parentTx    uint64
					blockNum    uint64
					blockHash   tcommon.Hash
					tx1Num      uint64
					tx2Num      uint64
					wantTx1Gen  uint64
				)
				if withDurableCounter0 {
					s1, _ := New(tcommon.Hash{}, db)
					s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
					m1 := s1.DomainChangeJournalMark()
					s1.CreateAccount(addr, corepb.AccountType_Contract)
					if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("old"), []byte("gen0")); err != nil {
						t.Fatal(err)
					}
					if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
						t.Fatal(err)
					}
					r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
					if err != nil {
						t.Fatal(err)
					}

					s2, _ := New(r1, db)
					s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
					m2 := s2.DomainChangeJournalMark()
					s2.DeleteAccount(addr)
					if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
						t.Fatal(err)
					}
					r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
					if err != nil {
						t.Fatal(err)
					}
					parentRoot, parentBlock, parentHash, parentTx = r2, 2, b2Hash, 2
					blockNum, blockHash, tx1Num, tx2Num, wantTx1Gen = 3, b3Hash, 3, 4, 1
				} else {
					s1, _ := New(tcommon.Hash{}, db)
					s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
					m1 := s1.DomainChangeJournalMark()
					s1.CreateAccount(other, corepb.AccountType_Normal)
					if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
						t.Fatal(err)
					}
					r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
					if err != nil {
						t.Fatal(err)
					}
					parentRoot, parentBlock, parentHash, parentTx = r1, 1, b1Hash, 1
					blockNum, blockHash, tx1Num, tx2Num, wantTx1Gen = 2, b2Hash, 2, 3, 0
				}

				s, err := New(parentRoot, db)
				if err != nil {
					t.Fatal(err)
				}
				s.BeginDomainChangeJournalCapture(disk, blockNum, blockHash, tx1Num, tx2Num)

				// Tx1: Materialize a TRUE synthetic owner (!created, !accountDirty)
				// at wantTx1Gen with Q=W via live-reader bind -> KV write -> detach, then real-flush.
				synthAcc := types.NewAccount(addr, corepb.AccountType_Contract)
				synthCore, _ := synthAcc.MarshalStorageCoreV4(addr)
				synthEnvLive := appendStateAccountV2Fields(nil, StateAccountVersion, synthCore, EmptyKVRoot, wantTx1Gen, tcommon.Hash{})
				liveReaderTx1 := testTransactionVersionedReader{
					{Kind: TransactionAccessAccount, Address: addr}: {
						{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: synthEnvLive}},
					},
				}
				mTx1 := s.DomainChangeJournalMark()
				s.SetTransactionVersionedValueReader(liveReaderTx1, 2)
				if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
					t.Fatal(err)
				}
				s.SetTransactionVersionedValueReader(nil, 0)
				if objTx1 := s.stateObjects[addr]; objTx1 == nil || objTx1.created || objTx1.accountDirty || objTx1.accountKVGeneration != wantTx1Gen {
					t.Fatalf("Tx1 expected true synthetic owner at gen %d, got %+v", wantTx1Gen, objTx1)
				}
				spy1 := &spyDomainChangePublisher{}
				if err := s.publishDomainChangesSince(spy1, mTx1, tx1Num); err != nil {
					t.Fatal(err)
				}
				var tx1SynthEnv []byte
				for _, ch := range spy1.changes {
					if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
						tx1SynthEnv = bytes.Clone(ch.Next)
					}
				}
				if len(tx1SynthEnv) == 0 {
					t.Fatal("Tx1 missing synthetic AccountLatest publication")
				}
				if _, okSynth := s.changeSet.flushedSyntheticOwners[addr]; !okSynth {
					t.Fatal("Tx1 expected addr recorded in flushedSyntheticOwners")
				}
				if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
					t.Fatal(err)
				}

				// Tx2: Bind versioned reader (live override so addr is hydrated),
				// terminally delete or self-destruct addr, then detach.
				var balBuf [8]byte
				binary.BigEndian.PutUint64(balBuf[:], 777)
				reader := testTransactionVersionedReader{
					{Kind: TransactionAccessAccountField, Address: addr, AccountField: TransactionAccountFieldBalance}: {
						{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: balBuf[:]}},
					},
				}
				mTx2 := s.DomainChangeJournalMark()
				s.SetTransactionVersionedValueReader(reader, 2)
				if deleteKind == "DeleteAccount" {
					s.DeleteAccount(addr)
				} else {
					s.SelfDestruct(addr)
					s.FinalizeTransaction()
				}
				s.SetTransactionVersionedValueReader(nil, 0)

				obj := s.stateObjects[addr]
				if obj == nil || obj.accountKVGeneration != wantTx1Gen {
					t.Fatalf("after unbind terminal %s gen=%v, want preserved synthetic gen %d", deleteKind, obj, wantTx1Gen)
				}

				spy2 := &spyDomainChangePublisher{}
				if err := s.publishDomainChangesSince(spy2, mTx2, tx2Num); err != nil {
					t.Fatal(err)
				}
				sawAccDel, sawQDel, sawGen := false, false, false
				for _, ch := range spy2.changes {
					if ch.Owner != addr {
						continue
					}
					switch ch.FlatDomain {
					case rawdb.StateFlatDomainAccountLatest:
						sawAccDel = true
						if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || ch.NextExists || len(ch.Next) != 0 {
							t.Fatalf("Tx2 AccountLatest=(prev=%v eqE=%v)->(next=%v len=%d), want E->absent",
								ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists, len(ch.Next))
						}
					case rawdb.StateFlatDomainKVLatest:
						if ch.Generation == wantTx1Gen && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
							sawQDel = true
							if !ch.PrevExists || !bytes.Equal(ch.Prev, []byte("W")) || ch.NextExists {
								t.Fatalf("Tx2 Q inverse=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
							}
						}
					case rawdb.StateFlatDomainKVGeneration:
						sawGen = true
						if !ch.NextExists || binary.BigEndian.Uint64(ch.Next) != wantTx1Gen {
							t.Fatalf("Tx2 KVGeneration next=(%x,%v), want %d", ch.Next, ch.NextExists, wantTx1Gen)
						}
					}
				}
				if !sawAccDel || !sawQDel {
					t.Fatalf("Tx2 missing expected changes: sawAccDel=%v sawQDel=%v", sawAccDel, sawQDel)
				}
				if !withDurableCounter0 && !sawGen {
					t.Fatal("Tx2 without prior durable counter must emit KVGeneration absent->0 on terminal delete")
				}
				if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
					t.Fatal(err)
				}

				rCommit, _, err := s.CommitWithStatsOptions(CommitOptions{
					BlockNumber: blockNum, BlockHash: blockHash, ParentHash: parentHash, CommitmentTxNum: tx2Num,
				})
				if err != nil {
					t.Fatal(err)
				}
				if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != rCommit {
					t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, rCommit.Hex())
				}
				// Verify Tx1 intermediate AsOfTxNum reconstruction.
				if asOfAcc, okA, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, tx1Num, tx2Num); err != nil || !okA || !bytes.Equal(asOfAcc, tx1SynthEnv) {
					t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v eqE=%v), want E", len(asOfAcc), okA, err, bytes.Equal(asOfAcc, tx1SynthEnv))
				}
				if asOfQ, okQ, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, wantTx1Gen, kvdomains.AccountResourceAux, []byte("Q"), tx1Num, tx2Num); err != nil || !okQ || !bytes.Equal(asOfQ, []byte("W")) {
					t.Fatalf("AsOf(Tx1) Q=(%q,%v,%v), want W", asOfQ, okQ, err)
				}
				// Verify final committed physical rows: account & Q absent, counter == wantTx1Gen.
				if _, okAcc, err := rawdb.ReadStateAccountLatest(disk, addr); err != nil || okAcc {
					t.Fatalf("committed AccountLatest ok=%v err=%v, want absent", okAcc, err)
				}
				if gotQ, okQ, err := rawdb.ReadStateKVLatest(disk, addr, wantTx1Gen, kvdomains.AccountResourceAux, []byte("Q")); err != nil || okQ {
					t.Fatalf("committed Q=(%q,%v,%v), want absent", gotQ, okQ, err)
				}
				if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || gotGen != wantTx1Gen {
					t.Fatalf("committed KVGeneration=(%d,%v,%v), want (%d,true)", gotGen, okG, err, wantTx1Gen)
				}

				// Verify subsequent recreation on a fresh StateDB allocates wantTx1Gen+1
				// (using a detached copy of state so we can also unwind blockNum cleanly below).
				sNext, err := New(rCommit, db)
				if err != nil {
					t.Fatal(err)
				}
				sNext.CreateAccount(addr, corepb.AccountType_Normal)
				if got := sNext.stateObjects[addr].accountKVGeneration; got != wantTx1Gen+1 {
					t.Fatalf("next recreation gen=%d, want %d", got, wantTx1Gen+1)
				}
				if gotQ, okQ, err := sNext.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || okQ {
					t.Fatalf("next recreation leaked old Q=(%q,%v,%v)", gotQ, okQ, err)
				}

				// Whole-block unwind + post-unwind rebuilt parent commitment!
				uParent, err := statedomains.UnwindMuHashCommitment(
					disk,
					statedomains.CommitmentIdentity{BlockNum: blockNum, BlockHash: blockHash, ParentHash: parentHash, TxNum: tx2Num},
					statedomains.CommitmentIdentity{BlockNum: parentBlock, BlockHash: parentHash, TxNum: parentTx},
					parentRoot,
				)
				if err != nil {
					t.Fatal(err)
				}
				if uParent != parentRoot {
					t.Fatalf("unwound root=%s, want parentRoot=%s", uParent.Hex(), parentRoot.Hex())
				}
				if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != parentRoot {
					t.Fatalf("post-unwind RebuildMuHash=%s err=%v, want parentRoot=%s", rebuiltParent.Hex(), err, parentRoot.Hex())
				}
			})
		}
	}
}

// Round-13 R12-P1-02: Repeated direct rebinding R1 -> R2 (untouched) -> R3
// MUST re-evaluate preserveForRebind on every reader transition so a
// deletion-only durable-absent wrapper preserved for live R2 is evicted when
// switching to empty R3 (while staying preserved when switching to live R3).
func TestRound13_R12P102_RepeatedRebindUntouchedDeletionOnlyWrapperEvictedOnEmptyR3(t *testing.T) {
	makeLiveEnv := func(addr tcommon.Address, bal int64) []byte {
		acc := types.NewAccount(addr, corepb.AccountType_Normal)
		acc.SetBalance(bal)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		return appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	}

	t.Run("evicted_on_empty_R3_and_allows_clean_write_commit", func(t *testing.T) {
		addr := testAddr(0xf2)
		other := testAddr(0xf3)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		seed, _ := New(tcommon.Hash{}, db)
		seed.CreateAccount(other, corepb.AccountType_Normal)
		rSeed, err := seed.Commit()
		if err != nil {
			t.Fatal(err)
		}

		r1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 10)}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "Q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("V1")}},
			},
		}
		r2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 20)}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "Q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("V2")}},
			},
		}
		r3Empty := testTransactionVersionedReader{}

		s, _ := New(rSeed, db)
		s.SetTransactionVersionedValueReader(r1, 2)
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("temp")); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		// Direct rebind R1 -> R2: preserved because R2 supplies a live account.
		s.SetTransactionVersionedValueReader(r2, 3)
		if s.stateObjects[addr] == nil {
			t.Fatal("expected deletion-only wrapper preserved on live R2")
		}
		// Do NOT touch addr under R2; directly rebind R2 -> empty R3!
		s.SetTransactionVersionedValueReader(r3Empty, 4)
		if s.stateObjects[addr] != nil {
			t.Fatalf("stale deletion-only wrapper survived untouched R2 -> empty R3: %+v", s.stateObjects[addr])
		}
		if s.AccountExists(addr) {
			t.Fatal("AccountExists must be false under empty R3 after eviction")
		}
		// Fresh write Q=V under empty R3 must succeed and commit cleanly.
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s.SetTransactionVersionedValueReader(nil, 0)
		rCommit, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		fwd, _ := New(rCommit, db)
		if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || !bytes.Equal(got, []byte("V")) {
			t.Fatalf("committed Q=(%q,%v,%v), want V", got, ok, err)
		}
	})

	t.Run("preserved_on_live_R3_and_evicted_on_final_detach", func(t *testing.T) {
		addr := testAddr(0xf4)
		other := testAddr(0xf5)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		seed, _ := New(tcommon.Hash{}, db)
		seed.CreateAccount(other, corepb.AccountType_Normal)
		rSeed, err := seed.Commit()
		if err != nil {
			t.Fatal(err)
		}

		r1 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 10)}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "Q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("V1")}},
			},
		}
		r2 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 20)}},
			},
		}
		r3Live := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 30)}},
			},
			{Kind: TransactionAccessAccountKV, Address: addr, KVDomain: kvdomains.AccountResourceAux, LogicalKey: "Q"}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte("V3")}},
			},
		}

		s, _ := New(rSeed, db)
		s.SetTransactionVersionedValueReader(r1, 2)
		if err := s.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		s.SetTransactionVersionedValueReader(r2, 3)
		// Untouched under R2, switch to live R3: deletion tombstone MUST still shadow V3.
		s.SetTransactionVersionedValueReader(r3Live, 4)
		if got, ok, err := s.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
			t.Fatalf("live R3 leaked shadowed Q=(%q,%v,%v), want absent", got, ok, err)
		}
		// Final detach to nil MUST evict the deletion-only durable-absent wrapper.
		s.SetTransactionVersionedValueReader(nil, 0)
		if s.stateObjects[addr] != nil || s.AccountExists(addr) {
			t.Fatalf("final detach left deletion-only durable-absent wrapper: %+v", s.stateObjects[addr])
		}
	})
}

// Round-13 R12-P2-01: Ordinary storageChange rollback across a FinalizeTransaction
// boundary MUST convert a saved dirty present-zero slot to absent pending delete
// (while preserving same-epoch present-zero semantics).
func TestRound13_R12P201_OrdinaryStorageRollbackFinalizesPresentZeroAcrossEpoch(t *testing.T) {
	slotK := tcommon.Hash{31: 0x11}
	vX := tcommon.Hash{31: 0x22}
	vY := tcommon.Hash{31: 0x33}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, withReset := range []bool{false, true} {
		name := "cross_epoch_ordinary_overwrite"
		if withReset {
			name = "cross_epoch_overwrite_with_intermediate_reset"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xf6)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slotK, vX)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			m2 := s2.DomainChangeJournalMark()
			s2.SetState(addr, slotK, tcommon.Hash{})
			if val, exists := s2.GetStateWithExist(addr, slotK); val != (tcommon.Hash{}) || !exists {
				t.Fatalf("same-tx SetState(0) GetStateWithExist=(%x,%v), want (0,true)", val, exists)
			}
			snap := s2.Snapshot()
			s2.SetState(addr, slotK, vY)
			if withReset {
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			}
			s2.FinalizeTransaction()
			s2.RevertToSnapshot(snap)

			if val, exists := s2.GetStateWithExist(addr, slotK); val != (tcommon.Hash{}) || exists {
				t.Fatalf("post-cross-epoch revert GetStateWithExist=(%x,%v), want (0,false) pending delete", val, exists)
			}
			if err := s2.FlushDomainChangesSince(m2, 2); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			fwd, _ := New(r2, db)
			if val, exists := fwd.GetStateWithExist(addr, slotK); val != (tcommon.Hash{}) || exists {
				t.Fatalf("reopened GetStateWithExist=(%x,%v), want (0,false)", val, exists)
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 2},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}

	for _, startNonZeroEpoch := range []bool{false, true} {
		name := "same_epoch_ordinary_overwrite_preserves_present_zero_control"
		if startNonZeroEpoch {
			name += "_nonzero_starting_epoch"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xf7)
			other := testAddr(0xe7)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetState(addr, slotK, vX)
			s1.CreateAccount(other, corepb.AccountType_Contract)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}
			s2, _ := New(r1, db)
			if startNonZeroEpoch {
				// Advance txFinalizeEpoch to 1 before starting so a missing
				// sc.txFinalizeEpoch = s.txFinalizeEpoch assignment would fail.
				s2.SetState(other, slotK, vY)
				s2.FinalizeTransaction()
				if s2.txFinalizeEpoch == 0 {
					t.Fatal("expected nonzero starting txFinalizeEpoch")
				}
			}
			s2.SetState(addr, slotK, tcommon.Hash{})
			snap := s2.Snapshot()
			s2.SetState(addr, slotK, vY)
			s2.RevertToSnapshot(snap)
			if val, exists := s2.GetStateWithExist(addr, slotK); val != (tcommon.Hash{}) || !exists {
				t.Fatalf("same-epoch (epoch=%d) revert GetStateWithExist=(%x,%v), want (0,true)", s2.txFinalizeEpoch, val, exists)
			}
			// Now cross to the next finalization epoch and verify revert DOES finalize to (0,false).
			snap2 := s2.Snapshot()
			s2.SetState(addr, slotK, vY)
			s2.FinalizeTransaction()
			s2.RevertToSnapshot(snap2)
			if val, exists := s2.GetStateWithExist(addr, slotK); val != (tcommon.Hash{}) || exists {
				t.Fatalf("cross-epoch (epoch=%d) revert GetStateWithExist=(%x,%v), want (0,false)", s2.txFinalizeEpoch, val, exists)
			}
		})
	}
}

// Round-13 R12-P2-02: Same-owner storage preimage reconciliation MUST respect
// binding and reset boundaries:
//   - (A) Pre-binding / prior-incarnation preimages at gen 0 stay untouched when
//     a later bound implicit correction moves bound preimages 0 -> 1.
//   - (B) A single bound tx with pre-reset opt write K1 and post-reset opt write
//     K2 reconciles BOTH K1 (0 -> 1) and K2 (1 -> 2) cleanly across both
//     surviving commit and rollback to pre-reset snapshot S.
//   - (C) Downward durable-absent correction (3 -> 1) and downward pre-reset
//     prefix correction (3 -> 1 with delta == 0) both reconcile accurately.
func TestRound13_R12P202_SameOwnerPreimageIncarnationBoundaries(t *testing.T) {
	newOptContractMeta := func(addr tcommon.Address) *contractpb.SmartContract {
		return &contractpb.SmartContract{
			ContractAddress: addr.Bytes(),
			TrxHash:         bytes.Repeat([]byte{0x77}, 32),
			Version:         1,
		}
	}
	makeLiveEnv := func(addr tcommon.Address, gen uint64) []byte {
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		return appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, gen, tcommon.Hash{})
	}
	findPreimageGen := func(s *StateDB, owner tcommon.Address, slot tcommon.Hash) (uint64, bool) {
		for _, p := range s.storagePreimages {
			if p.Owner == owner && p.RawSlot == slot {
				return p.Generation, true
			}
		}
		return 0, false
	}

	t.Run("A_pre_binding_gen0_preimage_untouched_by_bound_implicit_0_to_1_shift", func(t *testing.T) {
		addr := testAddr(0xf8)
		slotPre := tcommon.Hash{31: 0x01}
		slotBound := tcommon.Hash{31: 0x02}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		// Seed durable contract at generation 1 with opt layout.
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s1.SetContract(addr, newOptContractMeta(addr))
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		optPre := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotPre)
		optBound := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotBound)
		rGen1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		sCheck, _ := New(rGen1, db)
		// Record a pre-binding gen-0 preimage before binding reader (simulating a
		// prior gen-0 incarnation recorded before binding at bindPreimageMark=1).
		recPre, okRec := makeStoragePreimageRecord(addr, 0, optPre, slotPre)
		if !okRec {
			t.Fatal("failed to construct pre-binding storage preimage record")
		}
		sCheck.RecordStoragePreimages([]StoragePreimageRecord{recPre})

		readerGen0 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 0)}},
			},
		}
		sCheck.SetTransactionVersionedValueReader(readerGen0, 2)
		if err := sCheck.SetAccountKV(addr, kvdomains.ContractStorage, optBound, tcommon.Hash{31: 0xb2}.Bytes()); err != nil {
			t.Fatal(err)
		}
		sCheck.RecordContractStoragePreimage(addr, optBound, slotBound)
		if g, ok := findPreimageGen(sCheck, addr, slotBound); !ok || g != 0 {
			t.Fatalf("pre-detach bound slotBound gen=(%d,%v), want (0,true)", g, ok)
		}
		sCheck.SetTransactionVersionedValueReader(nil, 0)

		if g, ok := findPreimageGen(sCheck, addr, slotPre); !ok || g != 0 {
			t.Fatalf("pre-binding slotPre was corrupted to gen=(%d,%v), want untouched (0,true)", g, ok)
		}
		if g, ok := findPreimageGen(sCheck, addr, slotBound); !ok || g != 1 {
			t.Fatalf("bound slotBound gen=(%d,%v), want reconciled (1,true)", g, ok)
		}
		if _, err := sCheck.Commit(); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optPre); err != nil || !ok || got != slotPre {
			t.Fatalf("committed pre-binding gen-0 preimage=(%x,%v,%v), want slotPre", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optBound); err != nil || !ok || got != slotBound {
			t.Fatalf("committed bound gen-1 preimage=(%x,%v,%v), want slotBound", got, ok, err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optBound); err != nil || ok {
			t.Fatalf("committed stale gen-0 bound preimage=(%x,%v,%v), want absent", got, ok, err)
		}
	})

	for _, revertReset := range []bool{false, true} {
		name := "B_pre_reset_and_post_reset_surviving"
		if revertReset {
			name = "B_pre_reset_and_post_reset_reverted_to_S"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xf9)
			slotK1 := tcommon.Hash{31: 0x11}
			slotK2 := tcommon.Hash{31: 0x12}
			meta := newOptContractMeta(addr)
			metaProto, _ := proto.Marshal(meta)

			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
			t.Cleanup(func() { _ = db.Close() })

			// Seed durable contract at generation 1 with opt layout.
			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s1.SetContract(addr, meta)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK1)
			optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK2)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}

			// Speculative reader reports gen 0 with same opt metadata.
			readerGen0 := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 0)}},
				},
				{Kind: TransactionAccessContractMetadata, Address: addr}: {
					{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}},
				},
			}
			s2, _ := New(r1, db)
			s2.SetTransactionVersionedValueReader(readerGen0, 2)
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, tcommon.Hash{31: 0xc1}.Bytes()); err != nil {
				t.Fatal(err)
			}
			s2.RecordContractStoragePreimage(addr, optK1, slotK1)
			if g, ok := findPreimageGen(s2, addr, slotK1); !ok || g != 0 {
				t.Fatalf("pre-detach K1 gen=(%d,%v), want speculative (0,true)", g, ok)
			}
			snapS := s2.Snapshot()
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			s2.SetContract(addr, meta)
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, tcommon.Hash{31: 0xc2}.Bytes()); err != nil {
				t.Fatal(err)
			}
			s2.RecordContractStoragePreimage(addr, optK2, slotK2)
			if g, ok := findPreimageGen(s2, addr, slotK2); !ok || g != 1 {
				t.Fatalf("pre-detach K2 gen=(%d,%v), want speculative (1,true)", g, ok)
			}

			// Detach: K1 MUST move 0->1 (pre-reset prefix) AND K2 MUST move 1->2 (post-reset descendant)!
			s2.SetTransactionVersionedValueReader(nil, 0)
			if got := s2.stateObjects[addr].accountKVGeneration; got != 2 {
				t.Fatalf("post-detach surviving gen=%d, want 2", got)
			}
			if g, ok := findPreimageGen(s2, addr, slotK1); !ok || g != 1 {
				t.Fatalf("post-detach K1 gen=(%d,%v), want reconciled (1,true)", g, ok)
			}
			if g, ok := findPreimageGen(s2, addr, slotK2); !ok || g != 2 {
				t.Fatalf("post-detach K2 gen=(%d,%v), want reconciled (2,true)", g, ok)
			}
			if revertReset {
				s2.RevertToSnapshot(snapS)
				if got := s2.stateObjects[addr].accountKVGeneration; got != 1 {
					t.Fatalf("post-revert gen=%d, want durable 1", got)
				}
				if g, ok := findPreimageGen(s2, addr, slotK1); !ok || g != 1 {
					t.Fatalf("post-revert K1 gen=(%d,%v), want (1,true)", g, ok)
				}
				if _, ok := findPreimageGen(s2, addr, slotK2); ok {
					t.Fatal("post-revert K2 preimage should have been rolled back")
				}
			}
			r2, err := s2.Commit()
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			if revertReset {
				if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK1); err != nil || !okP || pre != slotK1 {
					t.Fatalf("committed reverted K1 preimage at gen 1=(%x,%v,%v), want slotK1", pre, okP, err)
				}
				if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK1); err != nil || okP {
					t.Fatalf("committed stale gen-0 K1 preimage=(%x,%v,%v), want absent", pre, okP, err)
				}
			} else {
				if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 2, optK2); err != nil || !okP || pre != slotK2 {
					t.Fatalf("committed surviving K2 preimage at gen 2=(%x,%v,%v), want slotK2", pre, okP, err)
				}
				if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK1); err != nil || !okP || pre != slotK1 {
					t.Fatalf("committed surviving K1 preimage at gen 1=(%x,%v,%v), want slotK1", pre, okP, err)
				}
			}
		})
	}

	t.Run("C1_downward_durable_absent_3_to_1", func(t *testing.T) {
		addr := testAddr(0xfa)
		slotK := tcommon.Hash{31: 0x21}
		meta := newOptContractMeta(addr)
		metaProto, _ := proto.Marshal(meta)

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		// Seed deleted gen-0 account -> durable absent with counter 0 (effective absent gen = 1).
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, db)
		s2.DeleteAccount(addr)
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}

		readerGen3 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 3)}},
			},
			{Kind: TransactionAccessContractMetadata, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}},
			},
		}
		s3, _ := New(r2, db)
		s3.SetTransactionVersionedValueReader(readerGen3, 2)
		s3.SetContract(addr, meta)
		if err := s3.SetAccountKV(addr, kvdomains.ContractStorage, optK, tcommon.Hash{31: 0xd1}.Bytes()); err != nil {
			t.Fatal(err)
		}
		s3.RecordContractStoragePreimage(addr, optK, slotK)
		if g, ok := findPreimageGen(s3, addr, slotK); !ok || g != 3 {
			t.Fatalf("pre-detach slotK gen=(%d,%v), want speculative (3,true)", g, ok)
		}
		s3.SetTransactionVersionedValueReader(nil, 0)
		if got := s3.stateObjects[addr].accountKVGeneration; got != 1 {
			t.Fatalf("post-detach durable-absent gen=%d, want 1", got)
		}
		if g, ok := findPreimageGen(s3, addr, slotK); !ok || g != 1 {
			t.Fatalf("post-detach slotK gen=(%d,%v), want downward-corrected (1,true)", g, ok)
		}
		if _, err := s3.Commit(); err != nil {
			t.Fatal(err)
		}
		if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK); err != nil || !okP || pre != slotK {
			t.Fatalf("committed gen-1 preimage=(%x,%v,%v), want slotK", pre, okP, err)
		}
		if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 3, optK); err != nil || okP {
			t.Fatalf("committed stale gen-3 preimage=(%x,%v,%v), want absent", pre, okP, err)
		}
	})

	t.Run("C2_downward_pre_reset_prefix_3_to_1_with_delta_zero", func(t *testing.T) {
		addr := testAddr(0xfb)
		slotK1 := tcommon.Hash{31: 0x31}
		slotK2 := tcommon.Hash{31: 0x32}
		meta := newOptContractMeta(addr)
		metaProto, _ := proto.Marshal(meta)

		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		t.Cleanup(func() { _ = db.Close() })

		// Seed durable contract at gen 1 with opt layout.
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s1.SetContract(addr, meta)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		optK1 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK1)
		optK2 := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK2)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		// Speculative reader reports HIGHER gen 3 -> reset goes 3->4 (delta == 0 because 4 > 1!).
		readerGen3 := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeLiveEnv(addr, 3)}},
			},
			{Kind: TransactionAccessContractMetadata, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}},
			},
		}
		s2, _ := New(r1, db)
		s2.SetTransactionVersionedValueReader(readerGen3, 2)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK1, tcommon.Hash{31: 0xe1}.Bytes()); err != nil {
			t.Fatal(err)
		}
		s2.RecordContractStoragePreimage(addr, optK1, slotK1)
		snapS := s2.Snapshot()
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		s2.SetContract(addr, meta)
		if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK2, tcommon.Hash{31: 0xe2}.Bytes()); err != nil {
			t.Fatal(err)
		}
		s2.RecordContractStoragePreimage(addr, optK2, slotK2)
		s2.SetTransactionVersionedValueReader(nil, 0)

		if got := s2.stateObjects[addr].accountKVGeneration; got != 4 {
			t.Fatalf("post-detach surviving gen=%d, want 4", got)
		}
		if g, ok := findPreimageGen(s2, addr, slotK2); !ok || g != 4 {
			t.Fatalf("post-detach K2 gen=(%d,%v), want untouched (4,true)", g, ok)
		}
		if g, ok := findPreimageGen(s2, addr, slotK1); !ok || g != 1 {
			t.Fatalf("post-detach K1 gen=(%d,%v), want downward-corrected prefix (1,true)", g, ok)
		}
		s2.RevertToSnapshot(snapS)
		if got := s2.stateObjects[addr].accountKVGeneration; got != 1 {
			t.Fatalf("post-revert gen=%d, want durable 1", got)
		}
		if g, ok := findPreimageGen(s2, addr, slotK1); !ok || g != 1 {
			t.Fatalf("post-revert K1 gen=(%d,%v), want (1,true)", g, ok)
		}
		if _, err := s2.Commit(); err != nil {
			t.Fatal(err)
		}
		if pre, okP, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK1); err != nil || !okP || pre != slotK1 {
			t.Fatalf("committed reverted gen-1 K1 preimage=(%x,%v,%v), want slotK1", pre, okP, err)
		}
	})
}

// Round-13 R12-P2-03: Per-mark undoable overlay checkpoints MUST support:
//   - (a) Re-collecting from an earlier mark m2 after m3 promotion rewinds ONLY
//     superseded tail frames and emits exact Z -> U.
//   - (b) Partial RevertToSnapshot back to m2 discards only tail frames above m2
//     while preserving surviving prefix frames so a real flush from m2 emits Z -> V,
//     preserving Tx1/Tx2/Tx3 AsOfTxNum, MuHash, and whole-block unwind.
func TestRound13_R12P203_RollbackCapablePerMarkOverlayCheckpoints(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	findKV := func(changes []*rawdb.StateDomainChange, addr tcommon.Address, key string) (*rawdb.StateDomainChange, bool) {
		for _, ch := range changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Domain == kvdomains.AccountResourceAux && string(ch.Key) == key {
				return ch, true
			}
		}
		return nil, false
	}

	t.Run("a_earlier_mark_recollection_after_later_promotion", func(t *testing.T) {
		addr := testAddr(0xfc)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("X")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 6)
		// Genuinely flush Q=Y so flushedPhysicalKV holds a distinct baseline (Y != Z),
		// ensuring e.prevEntry.val alone cannot pass without an active overlay at Z.
		m0 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}
		m1Mark := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Z")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m1Mark, 3); err != nil {
			t.Fatal(err)
		}
		m2Mark := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m2Mark, 4); err != nil {
			t.Fatal(err)
		}
		m3Mark := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("U")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m3Mark, 5); err != nil {
			t.Fatal(err)
		}

		// Re-collect from earlier mark m2Mark after m3Mark promotion: MUST emit Z -> U!
		chRe, err := s2.collectDomainChangesSince(m2Mark, 6)
		if err != nil {
			t.Fatal(err)
		}
		kvCh, ok := findKV(chRe, addr, "Q")
		if !ok || kvCh == nil {
			t.Fatal("re-collected from m2Mark missing Q change")
		}
		if !kvCh.PrevExists || !bytes.Equal(kvCh.Prev, []byte("Z")) || !kvCh.NextExists || !bytes.Equal(kvCh.Next, []byte("U")) {
			t.Fatalf("re-collected from m2Mark Q=(%q,%v)->(%q,%v), want Z->U", kvCh.Prev, kvCh.PrevExists, kvCh.Next, kvCh.NextExists)
		}
	})

	t.Run("b_partial_revert_preserves_surviving_prefix_frames_across_real_flush_and_unwind", func(t *testing.T) {
		addr := testAddr(0xfd)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("X")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
		pub := defaultStateDomainChangeRunner(disk)

		m0 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
			t.Fatal(err)
		}
		ch1, err := s2.collectDomainChangesSince(m0, 2)
		if err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishStateDomainChanges(ch1); err != nil {
			t.Fatal(err)
		}

		m1Mark := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Z")); err != nil {
			t.Fatal(err)
		}
		ch2, err := s2.collectDomainChangesSince(m1Mark, 3)
		if err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishStateDomainChanges(ch2); err != nil {
			t.Fatal(err)
		}

		// Snapshot S at m2Mark; advance two speculative collections past S to promote tail frames.
		m2Mark := s2.DomainChangeJournalMark()
		snapS := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m2Mark, 4); err != nil {
			t.Fatal(err)
		}
		m3Mark := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("U")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m3Mark, 5); err != nil {
			t.Fatal(err)
		}

		// Revert to S (m2Mark): tail frame(s) above m2Mark are popped, prefix frames [m0..m1] & [m1..m2] survive!
		s2.RevertToSnapshot(snapS)
		if s2.changeSet.collectedOverlay == nil || s2.changeSet.collectedOverlay.validAtMark != m2Mark {
			t.Fatalf("expected surviving overlay at m2Mark=%d, got %+v", m2Mark, s2.changeSet.collectedOverlay)
		}

		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, m2Mark, 4); err != nil {
			t.Fatal(err)
		}
		kvCh, ok := findKV(spy.changes, addr, "Q")
		if !ok || kvCh == nil {
			t.Fatal("post-revert real flush missing Q change")
		}
		if !kvCh.PrevExists || !bytes.Equal(kvCh.Prev, []byte("Z")) || !kvCh.NextExists || !bytes.Equal(kvCh.Next, []byte("V")) {
			t.Fatalf("post-revert real flush Q=(%q,%v)->(%q,%v), want Z->V", kvCh.Prev, kvCh.PrevExists, kvCh.Next, kvCh.NextExists)
		}
		if err := pub.PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}

		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		for _, tc := range []struct {
			txNum uint64
			want  string
		}{
			{2, "Y"},
			{3, "Z"},
			{4, "V"},
		} {
			got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), tc.txNum, 4)
			if err != nil || !ok || string(got) != tc.want {
				t.Fatalf("AsOf(tx=%d) Q=(%q,%v,%v), want %q", tc.txNum, got, ok, err, tc.want)
			}
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
			t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-13 R12-P2-04: Independent collection boundaries MUST act as effective
// published synthetic-owner and account-coalescing watermarks so:
//   - (A) Explicit account mutations (AddBalance / AddAllowanceFinalReward) and
//     hidden-overlay replacements after an independently collected synthetic
//     owner emit Prev=E (not absent) and rebase gen 0 -> 1.
//   - (B) A live snapshot held across two independently collected balance
//     updates does NOT coalesce the second update away.
func TestRound13_R12P204_IndependentSyntheticAccountHistoryAndCoalescingBoundary(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	t.Run("A_independent_synthetic_owner_followed_by_account_mutations_and_hidden_replacement", func(t *testing.T) {
		addr := testAddr(0xfe)
		other := testAddr(0xef)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(other, corepb.AccountType_Normal)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		pub := defaultStateDomainChangeRunner(disk)

		// Tx1: Independently collect TRUE synthetic owner (!created, !accountDirty) at gen 0 with Q=W.
		synthAcc := types.NewAccount(addr, corepb.AccountType_Contract)
		synthCore, _ := synthAcc.MarshalStorageCoreV4(addr)
		synthEnvLive := appendStateAccountV2Fields(nil, StateAccountVersion, synthCore, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: synthEnvLive}},
			},
		}
		mTx1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if objTx1 := s2.stateObjects[addr]; objTx1 == nil || objTx1.created || objTx1.accountDirty {
			t.Fatalf("Tx1 expected true synthetic owner, got %+v", objTx1)
		}
		ch1, err := s2.collectDomainChangesSince(mTx1, 2)
		if err != nil {
			t.Fatal(err)
		}
		var tx1SynthEnv []byte
		for _, ch := range ch1 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
				tx1SynthEnv = bytes.Clone(ch.Next)
			}
		}
		if len(tx1SynthEnv) == 0 {
			t.Fatal("Tx1 independent collection missing synthetic AccountLatest envelope")
		}
		if _, okPending := s2.changeSet.pendingSyntheticOwnerMap[addr]; !okPending {
			t.Fatal("Tx1 expected synthetic owner in pendingSyntheticOwnerMap")
		}
		if err := pub.PublishStateDomainChanges(ch1); err != nil {
			t.Fatal(err)
		}

		// Tx2: AddBalance + AddAllowanceFinalReward -> MUST emit Prev=E (not absent!).
		mTx2 := s2.DomainChangeJournalMark()
		s2.AddBalance(addr, 500)
		s2.AddAllowanceFinalReward(addr, 7)
		ch2, err := s2.collectDomainChangesSince(mTx2, 3)
		if err != nil {
			t.Fatal(err)
		}
		wantAcc := types.NewAccount(addr, corepb.AccountType_Normal)
		wantAcc.SetBalance(500)
		wantAcc.SetAllowance(7)
		wantCore, err := wantAcc.MarshalStorageCoreV4(addr)
		if err != nil {
			t.Fatal(err)
		}
		wantEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wantCore, EmptyKVRoot, 0, tcommon.Hash{})
		sawAcc := false
		for _, ch := range ch2 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				sawAcc = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists || !bytes.Equal(ch.Next, wantEnv) {
					t.Fatalf("Tx2 AccountLatest prev=(exists=%v eqE=%v) next=(exists=%v eqWant=%v), want E->updated",
						ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists, bytes.Equal(ch.Next, wantEnv))
				}
			}
		}
		if !sawAcc {
			t.Fatal("Tx2 missing AccountLatest change")
		}
		if err := pub.PublishStateDomainChanges(ch2); err != nil {
			t.Fatal(err)
		}

		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if asOfAcc, okA, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !okA || !bytes.Equal(asOfAcc, tx1SynthEnv) {
			t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v eqE=%v), want exact synthetic E", len(asOfAcc), okA, err, bytes.Equal(asOfAcc, tx1SynthEnv))
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
			t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
		}

		// Also verify hidden-overlay replacement over independently collected gen-0 synthetic owner rebases 0 -> 1.
		sHid, _ := New(r1, db)
		sHid.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		mH1 := sHid.DomainChangeJournalMark()
		sHid.SetTransactionVersionedValueReader(liveReader, 2)
		if err := sHid.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		sHid.SetTransactionVersionedValueReader(nil, 0)
		if objH1 := sHid.stateObjects[addr]; objH1 == nil || objH1.created || objH1.accountDirty {
			t.Fatalf("sHid Tx1 expected true synthetic owner, got %+v", objH1)
		}
		chH1, err := sHid.collectDomainChangesSince(mH1, 2)
		if err != nil {
			t.Fatal(err)
		}
		var h1Env []byte
		for _, ch := range chH1 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
				h1Env = bytes.Clone(ch.Next)
			}
		}
		if len(h1Env) == 0 {
			t.Fatal("sHid Tx1 missing synthetic AccountLatest envelope")
		}
		mH2 := sHid.DomainChangeJournalMark()
		if err := sHid.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		tombReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {
				{txIndex: 1, value: TransactionWriteValue{Exists: false}},
			},
		}
		sHid.SetTransactionVersionedValueReader(tombReader, 2)
		sHid.CreateAccount(addr, corepb.AccountType_Contract)
		if got := sHid.stateObjects[addr].accountKVGeneration; got != 0 {
			t.Fatalf("pre-detach replacement gen=%d, want speculative 0", got)
		}
		sHid.SetTransactionVersionedValueReader(nil, 0)
		if got := sHid.stateObjects[addr].accountKVGeneration; got != 1 {
			t.Fatalf("post-detach replacement over independent gen-0 synthetic owner gen=%d, want 1", got)
		}
		chH2, err := sHid.collectDomainChangesSince(mH2, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawH2Acc := false
		for _, ch := range chH2 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				sawH2Acc = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, h1Env) || !ch.NextExists {
					t.Fatalf("hidden replacement AccountLatest prev=(%v eqE=%v) next=%v, want E->new",
						ch.PrevExists, bytes.Equal(ch.Prev, h1Env), ch.NextExists)
				}
			}
		}
		if !sawH2Acc {
			t.Fatal("hidden replacement over independent synthetic owner missing AccountLatest change")
		}
	})

	t.Run("B_live_snapshot_across_independent_collections_does_not_coalesce_balance", func(t *testing.T) {
		addr := testAddr(0xee)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		s1.AddBalance(addr, 100)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		pub := defaultStateDomainChangeRunner(disk)
		// Keep a live snapshot open across both independently collected balance writes!
		liveSnap := s2.Snapshot()
		_ = liveSnap

		mTx1 := s2.DomainChangeJournalMark()
		s2.AddBalance(addr, 50) // 100 -> 150
		ch1, err := s2.collectDomainChangesSince(mTx1, 2)
		if err != nil {
			t.Fatal(err)
		}
		if err := pub.PublishStateDomainChanges(ch1); err != nil {
			t.Fatal(err)
		}

		mTx2 := s2.DomainChangeJournalMark()
		s2.AddBalance(addr, 70) // 150 -> 220
		ch2, err := s2.collectDomainChangesSince(mTx2, 3)
		if err != nil {
			t.Fatal(err)
		}
		readBal := func(raw []byte) int64 {
			var env StateAccountV3
			if err := decodeStateAccountV3Into(raw, &env); err != nil {
				t.Fatal(err)
			}
			acc, err := types.UnmarshalAccountStorageCoreV4(env.AccountProto, addr)
			if err != nil {
				t.Fatal(err)
			}
			return acc.Balance()
		}
		sawTx2Acc := false
		for _, ch := range ch2 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				sawTx2Acc = true
				if !ch.PrevExists || readBal(ch.Prev) != 150 || !ch.NextExists || readBal(ch.Next) != 220 {
					t.Fatalf("Tx2 AccountLatest bal=(%d,%v)->(%d,%v), want 150->220",
						readBal(ch.Prev), ch.PrevExists, readBal(ch.Next), ch.NextExists)
				}
			}
		}
		if !sawTx2Acc {
			t.Fatal("Tx2 balance update was coalesced away across live snapshot after independent collection")
		}
		if err := pub.PublishStateDomainChanges(ch2); err != nil {
			t.Fatal(err)
		}

		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if raw1, ok1, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !ok1 || readBal(raw1) != 150 {
			t.Fatalf("AsOf(Tx1) balance=(%d,%v,%v), want 150", readBal(raw1), ok1, err)
		}
		if raw2, ok2, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 3, 3); err != nil || !ok2 || readBal(raw2) != 220 {
			t.Fatalf("AsOf(Tx2) balance=(%d,%v,%v), want 220", readBal(raw2), ok2, err)
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
			t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-13 R12-P2-05: Repeated standalone collectDomainChangesSince previews
// MUST be idempotent and MUST NOT consume accepted DomainChangeStage sequence
// numbers, so a subsequent stage.FlushOrdinal + stage.FlushFinal succeeds with
// strict contiguous packed block sequence numbers, exact MuHash, and unwind.
func TestRound13_R12P205_RepeatedPreviewDoesNotConsumeStagePublicationSequenceNumbers(t *testing.T) {
	addr := testAddr(0xed)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 10)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum:   2,
		BlockHash:  b2Hash,
		BeginTxNum: 2,
		EndTxNum:   3,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Tx1 via canonical stage: FlushOrdinal consumes accepted seq 1.
	mTx1 := stage.JournalMark()
	s2.AddBalance(addr, 5) // 10 -> 15
	if err := stage.FlushOrdinal(mTx1, 0); err != nil {
		t.Fatal(err)
	}
	if s2.changeSet.seq != 1 {
		t.Fatalf("after Tx1 FlushOrdinal seq=%d, want 1", s2.changeSet.seq)
	}

	// Tx2: Perform TWO repeated standalone previews before stage.FlushOrdinal!
	mTx2 := stage.JournalMark()
	s2.AddBalance(addr, 7) // 15 -> 22
	p1, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if s2.changeSet.seq != 1 {
		t.Fatalf("preview #1 mutated accepted seq to %d, want 1", s2.changeSet.seq)
	}
	p2, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if s2.changeSet.seq != 1 {
		t.Fatalf("preview #2 mutated accepted seq to %d, want 1", s2.changeSet.seq)
	}
	if len(p1) != 1 || len(p2) != 1 || p1[0].Seq != 2 || p2[0].Seq != 2 {
		t.Fatalf("repeated previews must both see contiguous Seq=2: p1=%v p2=%v", p1, p2)
	}
	if !bytes.Equal(p1[0].Prev, p2[0].Prev) || !bytes.Equal(p1[0].Next, p2[0].Next) {
		t.Fatal("repeated previews diverged in Prev/Next bytes")
	}

	// Canonical stage FlushOrdinal + FlushFinal MUST succeed with contiguous [1, 2]!
	if err := stage.FlushOrdinal(mTx2, 1); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatalf("stage.FlushFinal failed (non-contiguous seq gap?): %v", err)
	}
	if s2.changeSet.seq != 2 {
		t.Fatalf("final accepted seq=%d, want 2", s2.changeSet.seq)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	readBal := func(raw []byte) int64 {
		var env StateAccountV3
		if err := decodeStateAccountV3Into(raw, &env); err != nil {
			t.Fatal(err)
		}
		acc, err := types.UnmarshalAccountStorageCoreV4(env.AccountProto, addr)
		if err != nil {
			t.Fatal(err)
		}
		return acc.Balance()
	}
	if raw1, ok1, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !ok1 || readBal(raw1) != 15 {
		t.Fatalf("AsOf(Tx1) bal=(%d,%v,%v), want 15", readBal(raw1), ok1, err)
	}
	if raw2, ok2, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 3, 3); err != nil || !ok2 || readBal(raw2) != 22 {
		t.Fatalf("AsOf(Tx2) bal=(%d,%v,%v), want 22", readBal(raw2), ok2, err)
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}

	// Also verify repeated empty-journal preview (noJournal / synthetic disappearance at same mark)
	// does not self-promote into collectedOverlay or advance accepted stage sequence numbers.
	t.Run("repeated_empty_journal_preview_does_not_self_promote", func(t *testing.T) {
		noJAddr := testAddr(0xe9)
		d2 := ethrawdb.NewMemoryDatabase()
		db2 := NewDatabase(d2)
		t.Cleanup(func() { _ = db2.Close() })

		seed, _ := New(tcommon.Hash{}, db2)
		seed.BeginDomainChangeJournalCapture(d2, 1, b1Hash, 1, 1)
		ms := seed.DomainChangeJournalMark()
		seed.CreateAccount(noJAddr, corepb.AccountType_Normal)
		seed.AddBalance(noJAddr, 10)
		if err := seed.FlushDomainChangesSince(ms, 1); err != nil {
			t.Fatal(err)
		}
		rs, _, err := seed.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		sb, _ := New(rs, db2)
		st, err := sb.BeginDomainChangeStage(d2, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 3,
		})
		if err != nil {
			t.Fatal(err)
		}
		m0 := st.JournalMark()
		sb.AddBalance(noJAddr, 5)
		if err := st.FlushOrdinal(m0, 0); err != nil {
			t.Fatal(err)
		}
		// AddAllowanceFinalReward records a no-journal account touch so journal length does not advance (startMark == endMark).
		mSame := st.JournalMark()
		sb.AddAllowanceFinalReward(noJAddr, 3)
		if sb.DomainChangeJournalMark() != mSame {
			t.Fatalf("expected no-journal AddAllowanceFinalReward at mark %d, got %d", mSame, sb.DomainChangeJournalMark())
		}
		q1, err := sb.collectDomainChangesSince(mSame, 3)
		if err != nil {
			t.Fatal(err)
		}
		q2, err := sb.collectDomainChangesSince(mSame, 3)
		if err != nil {
			t.Fatal(err)
		}
		if sb.changeSet.collectedOverlay != nil {
			t.Fatal("same-mark empty-journal preview must not self-promote into collectedOverlay")
		}
		if sb.changeSet.seq != 1 {
			t.Fatalf("same-mark empty-journal preview mutated accepted seq to %d, want 1", sb.changeSet.seq)
		}
		if len(q1) != 1 || len(q2) != 1 {
			t.Fatalf("same-mark no-journal previews must each emit 1 AccountLatest row: len(q1)=%d len(q2)=%d", len(q1), len(q2))
		}
		for idx, row := range []*rawdb.StateDomainChange{q1[0], q2[0]} {
			if row.Owner != noJAddr || row.FlatDomain != rawdb.StateFlatDomainAccountLatest ||
				row.Seq != 2 || row.TxNum != 3 || !row.PrevExists || !row.NextExists {
				t.Fatalf("preview[%d] metadata mismatch: owner=%s dom=%v seq=%d tx=%d prev=%v next=%v",
					idx, row.Owner.Hex(), row.FlatDomain, row.Seq, row.TxNum, row.PrevExists, row.NextExists)
			}
			var prevEnv, nextEnv StateAccountV3
			if err := decodeStateAccountV3Into(row.Prev, &prevEnv); err != nil {
				t.Fatalf("preview[%d] decode prev: %v", idx, err)
			}
			if err := decodeStateAccountV3Into(row.Next, &nextEnv); err != nil {
				t.Fatalf("preview[%d] decode next: %v", idx, err)
			}
			prevAcc, err := types.UnmarshalAccountStorageCoreV4(prevEnv.AccountProto, noJAddr)
			if err != nil {
				t.Fatalf("preview[%d] unmarshal prev acc: %v", idx, err)
			}
			nextAcc, err := types.UnmarshalAccountStorageCoreV4(nextEnv.AccountProto, noJAddr)
			if err != nil {
				t.Fatalf("preview[%d] unmarshal next acc: %v", idx, err)
			}
			if prevAcc.Allowance() != 0 || nextAcc.Allowance() != 3 {
				t.Fatalf("preview[%d] allowance=%d->%d, want 0->3", idx, prevAcc.Allowance(), nextAcc.Allowance())
			}
		}
		if !bytes.Equal(q1[0].Prev, q2[0].Prev) || !bytes.Equal(q1[0].Next, q2[0].Next) || bytes.Equal(q1[0].Prev, q1[0].Next) {
			t.Fatalf("same-mark previews payload mismatch: eqPrev=%v eqNext=%v prevEqNext=%v",
				bytes.Equal(q1[0].Prev, q2[0].Prev), bytes.Equal(q1[0].Next, q2[0].Next), bytes.Equal(q1[0].Prev, q1[0].Next))
		}
		if err := st.FlushOrdinal(mSame, 1); err != nil {
			t.Fatal(err)
		}
		if err := st.FlushFinal(); err != nil {
			t.Fatalf("FlushFinal after same-mark empty-journal preview failed: %v", err)
		}
	})
}

// Round-13 R12-P3-01: When Tx1 creates a synthetic owner via independent
// collection (with storage + KV) and Tx2 clears material state, finalizes, and
// performs a real flush, finishDomainChangeFlush MUST purge all four flushed
// maps and live overlay maps for the disappearing synthetic owner.
func TestRound13_R12P301_MixedIndependentCollectAndRealFlushPurgesSyntheticIndexes(t *testing.T) {
	addr := testAddr(0xec)
	other := testAddr(0xeb)
	slotK := tcommon.Hash{31: 0x09}
	vNonZero := tcommon.Hash{31: 0x99}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(other, corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
	pub := defaultStateDomainChangeRunner(disk)

	// Tx1: Independent collection creates TRUE synthetic owner (!created, !accountDirty)
	// at gen 0 with storage + KV via live-reader bind -> write -> detach.
	synthAcc := types.NewAccount(addr, corepb.AccountType_Contract)
	synthCore, _ := synthAcc.MarshalStorageCoreV4(addr)
	synthEnvLive := appendStateAccountV2Fields(nil, StateAccountVersion, synthCore, EmptyKVRoot, 0, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: synthEnvLive}},
		},
	}
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	s2.SetState(addr, slotK, vNonZero)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K1"), []byte("V1")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	s2.FinalizeTransaction()
	if objTx1 := s2.stateObjects[addr]; objTx1 == nil || objTx1.created || objTx1.accountDirty {
		t.Fatalf("Tx1 expected true synthetic owner, got %+v", objTx1)
	}
	ch1, err := s2.collectDomainChangesSince(mTx1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if _, okPending := s2.changeSet.pendingSyntheticOwnerMap[addr]; !okPending {
		t.Fatal("Tx1 expected synthetic owner in pendingSyntheticOwnerMap")
	}
	if err := pub.PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}

	// Tx2: Zero storage + delete KV + FinalizeTransaction + REAL flush!
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetState(addr, slotK, tcommon.Hash{})
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("K1")); err != nil {
		t.Fatal(err)
	}
	s2.FinalizeTransaction()
	if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
		t.Fatal(err)
	}

	// Verify complete cleanup of stateObjects, all 4 flushed maps, flushedSyntheticOwners,
	// AND live collectedOverlay maps for addr/gen 0!
	ag0 := flushedAddrGenKey{addr: addr, gen: 0}
	if s2.stateObjects[addr] != nil {
		t.Fatalf("expected disappeared synthetic owner evicted from stateObjects, got %+v", s2.stateObjects[addr])
	}
	if _, ok := s2.changeSet.flushedSyntheticOwners[addr]; ok {
		t.Fatal("stale flushedSyntheticOwners entry remained")
	}
	if len(s2.changeSet.flushedKVByAddrGen[ag0]) != 0 || len(s2.changeSet.flushedStorageSlotsByAddrGen[ag0]) != 0 {
		t.Fatalf("stale flushed secondary indexes remained: kv=%d slots=%d",
			len(s2.changeSet.flushedKVByAddrGen[ag0]), len(s2.changeSet.flushedStorageSlotsByAddrGen[ag0]))
	}
	for fk := range s2.changeSet.flushedPhysicalKV {
		if fk.addr == addr {
			t.Fatalf("stale flushedPhysicalKV entry remained: %+v", fk)
		}
	}
	for sk := range s2.changeSet.flushedStorageSlots {
		if sk.addr == addr {
			t.Fatalf("stale flushedStorageSlots entry remained: %+v", sk)
		}
	}
	if ov := s2.changeSet.collectedOverlay; ov != nil {
		if _, ok := ov.syntheticOwners[addr]; ok {
			t.Fatal("stale collectedOverlay.syntheticOwners entry remained")
		}
		if len(ov.kvByAddrGen[ag0]) != 0 || len(ov.storageSlotsByAG[ag0]) != 0 {
			t.Fatalf("stale collectedOverlay secondary indexes remained: kv=%d slots=%d",
				len(ov.kvByAddrGen[ag0]), len(ov.storageSlotsByAG[ag0]))
		}
		for fk := range ov.physicalKV {
			if fk.addr == addr {
				t.Fatalf("stale collectedOverlay.physicalKV entry remained: %+v", fk)
			}
		}
		for sk := range ov.storageSlots {
			if sk.addr == addr {
				t.Fatalf("stale collectedOverlay.storageSlots entry remained: %+v", sk)
			}
		}
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Tx1 intermediate AsOf sees synthetic account + K1=V1; committed state has addr and KVGeneration absent.
	if asOfAcc, okAcc, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !okAcc || len(asOfAcc) == 0 {
		t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v), want present synthetic envelope", len(asOfAcc), okAcc, err)
	}
	if gotK1, okK1, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("K1"), 2, 3); err != nil || !okK1 || string(gotK1) != "V1" {
		t.Fatalf("AsOf(Tx1) K1=(%q,%v,%v), want V1", gotK1, okK1, err)
	}
	if _, okAcc, err := rawdb.ReadStateAccountLatest(disk, addr); err != nil || okAcc {
		t.Fatalf("committed AccountLatest ok=%v err=%v, want absent", okAcc, err)
	}
	if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || okG {
		t.Fatalf("committed KVGeneration=(%d,%v,%v), want absent for disappeared gen-0 synthetic owner", gotGen, okG, err)
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-13 R12-P3-02: FinalizeTransaction marking N pending independently
// collected synthetic owners dirty MUST perform O(1) map lookup per owner
// (exact N visits, NOT O(N^2) linear scans over pendingSyntheticOwners).
func TestRound13_R12P302_LinearPendingSyntheticOwnerDirtyLookup(t *testing.T) {
	const nOwners = 120
	slotK := tcommon.Hash{31: 0x05}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(testAddr(0xea), corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
	owners := make([]tcommon.Address, nOwners)
	liveReader := testTransactionVersionedReader{}
	for i := 0; i < nOwners; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[18] = 0xe9
		addr[19] = byte(i >> 8)
		addr[20] = byte(i + 1)
		owners[i] = addr
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envLive := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envLive}},
		}
	}
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	for i, addr := range owners {
		s2.SetState(addr, slotK, tcommon.Hash{31: byte(i%200 + 1)})
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	s2.FinalizeTransaction()
	// Single independent collection keeps all N true synthetic owners in pendingSyntheticOwners
	// (collectedOverlay == nil and flushedSyntheticOwners == nil).
	ch1, err := s2.collectDomainChangesSince(mTx1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(s2.changeSet.pendingSyntheticOwnerMap) != nOwners {
		t.Fatalf("pendingSyntheticOwnerMap len=%d, want %d", len(s2.changeSet.pendingSyntheticOwnerMap), nOwners)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}
	if s2.changeSet.collectedOverlay != nil || len(s2.changeSet.flushedSyntheticOwners) != 0 {
		t.Fatalf("expected owners solely in pending collection, got overlay=%v flushed=%d",
			s2.changeSet.collectedOverlay != nil, len(s2.changeSet.flushedSyntheticOwners))
	}

	mTx2 := s2.DomainChangeJournalMark()
	for _, addr := range owners {
		s2.SetState(addr, slotK, tcommon.Hash{})
	}
	s2.changeSet.synthDirtyLookupVisits = 0
	s2.FinalizeTransaction()

	if s2.changeSet.synthDirtyLookupVisits != uint64(nOwners) {
		t.Fatalf("synthDirtyLookupVisits=%d, want exact linear %d (1 map probe per owner)", s2.changeSet.synthDirtyLookupVisits, nOwners)
	}
	// Positive control: probing a missing address against non-empty pending map
	// increments synthDirtyLookupVisits by 1 without adding it to dirtySyntheticOwners.
	s2.markFlushedSyntheticOwnerDirty(testAddr(0x01))
	if s2.changeSet.synthDirtyLookupVisits != uint64(nOwners+1) {
		t.Fatalf("positive control miss probe visits=%d, want %d", s2.changeSet.synthDirtyLookupVisits, nOwners+1)
	}
	if len(s2.changeSet.dirtySyntheticOwners) != nOwners {
		t.Fatalf("dirtySyntheticOwners=%d, want %d", len(s2.changeSet.dirtySyntheticOwners), nOwners)
	}
	if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
		t.Fatal(err)
	}
	for i, addr := range owners {
		if s2.stateObjects[addr] != nil {
			t.Fatalf("owner[%d] was not evicted after synthetic disappearance", i)
		}
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
}

// ============================================================================
// Round-14 Discriminating Regressions (R13-P1-01..04, R13-P2-01..07, R13-P3-01)
// ============================================================================

// Round-14 R13-P1-01: Copy(), CopyBlockExecutionBase(), and nested copies MUST
// preserve effective published synthetic-owner and KV-generation occupancy
// independently of the copied journal/history writer, so terminal DeleteAccount
// / SelfDestruct (both counter0=true gen-1 and counter0=false gen-0) and
// tombstone replacements reconcile identically to the original.
func TestRound14_R13P101_CopiesPreservePublishedSyntheticGenerationOccupancy(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}

	for _, deleteKind := range []string{"DeleteAccount", "SelfDestruct"} {
		for _, withCounter0 := range []bool{true, false} {
			for _, copyKind := range []string{"Original", "Copy", "CopyBlockExecutionBase", "NestedCopy"} {
				name := fmt.Sprintf("%s_counter0=%v_%s", deleteKind, withCounter0, copyKind)
				t.Run(name, func(t *testing.T) {
					addr := testAddr(0xb0)
					other := testAddr(0xb1)
					disk := ethrawdb.NewMemoryDatabase()
					db := NewDatabase(disk)
					t.Cleanup(func() { _ = db.Close() })

					var (
						parentRoot tcommon.Hash
						wantGen    uint64
						blockNum   uint64
						blockHash  tcommon.Hash
						tx1Num     uint64
					)
					if withCounter0 {
						s1, _ := New(tcommon.Hash{}, db)
						s1.CreateAccount(addr, corepb.AccountType_Contract)
						if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("old"), []byte("v0")); err != nil {
							t.Fatal(err)
						}
						r1, err := s1.Commit()
						if err != nil {
							t.Fatal(err)
						}
						s2, _ := New(r1, db)
						s2.DeleteAccount(addr)
						r2, err := s2.Commit()
						if err != nil {
							t.Fatal(err)
						}
						parentRoot, wantGen, blockNum, blockHash, tx1Num = r2, 1, 3, b3Hash, 3
					} else {
						s1, _ := New(tcommon.Hash{}, db)
						s1.CreateAccount(other, corepb.AccountType_Normal)
						r1, err := s1.Commit()
						if err != nil {
							t.Fatal(err)
						}
						parentRoot, wantGen, blockNum, blockHash, tx1Num = r1, 0, 2, b2Hash, 2
					}

					src, err := New(parentRoot, db)
					if err != nil {
						t.Fatal(err)
					}
					src.BeginDomainChangeJournalCapture(disk, blockNum, blockHash, tx1Num, tx1Num+1)
					mTx1 := src.DomainChangeJournalMark()

					// Materialize and genuinely flush synthetic owner at wantGen with Q=W.
					acc := types.NewAccount(addr, corepb.AccountType_Contract)
					coreBytes, _ := acc.MarshalStorageCoreV4(addr)
					envLive := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, wantGen, tcommon.Hash{})
					liveReader := testTransactionVersionedReader{
						{Kind: TransactionAccessAccount, Address: addr}: {
							{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envLive}},
						},
					}
					src.SetTransactionVersionedValueReader(liveReader, 2)
					if err := src.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
						t.Fatal(err)
					}
					src.SetTransactionVersionedValueReader(nil, 0)
					if err := src.FlushDomainChangesSince(mTx1, tx1Num); err != nil {
						t.Fatal(err)
					}

					var target *StateDB
					switch copyKind {
					case "Original":
						target = src
					case "Copy":
						target, err = src.Copy()
					case "CopyBlockExecutionBase":
						target, err = src.CopyBlockExecutionBase()
					case "NestedCopy":
						mid, errMid := src.Copy()
						if errMid != nil {
							t.Fatal(errMid)
						}
						target, err = mid.CopyBlockExecutionBase()
					}
					if err != nil {
						t.Fatal(err)
					}

					// Bind empty non-nil reader, perform terminal deletion, and detach.
					target.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
					if deleteKind == "DeleteAccount" {
						target.DeleteAccount(addr)
					} else {
						target.SelfDestruct(addr)
						target.FinalizeTransaction()
					}
					target.SetTransactionVersionedValueReader(nil, 0)

					obj := target.stateObjects[addr]
					if obj == nil || obj.accountKVGeneration != wantGen {
						t.Fatalf("%s terminal %s gen=%v, want %d", copyKind, deleteKind, obj, wantGen)
					}
					rCommit, err := target.Commit()
					if err != nil {
						t.Fatal(err)
					}
					if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != rCommit {
						t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, rCommit.Hex())
					}
					if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || gotGen != wantGen {
						t.Fatalf("committed KVGeneration=(%d,%v,%v), want (%d,true)", gotGen, okG, err, wantGen)
					}
					fwd, err := New(rCommit, db)
					if err != nil {
						t.Fatal(err)
					}
					fwd.CreateAccount(addr, corepb.AccountType_Normal)
					if got := fwd.stateObjects[addr].accountKVGeneration; got != wantGen+1 {
						t.Fatalf("next recreation gen=%d, want %d", got, wantGen+1)
					}
					_ = b1Hash
				})
			}
		}
	}

	t.Run("gen0_synthetic_occupancy_preserved_on_copy_tombstone_replacement", func(t *testing.T) {
		addr := testAddr(0xb2)
		other := testAddr(0xb3)
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(other, corepb.AccountType_Normal)
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}

		src, _ := New(r1, db)
		src.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m1 := src.DomainChangeJournalMark()
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		src.SetTransactionVersionedValueReader(testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env0}}},
		}, 2)
		if err := src.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		src.SetTransactionVersionedValueReader(nil, 0)
		if err := src.FlushDomainChangesSince(m1, 2); err != nil {
			t.Fatal(err)
		}

		mid, err := src.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp, err := mid.CopyBlockExecutionBase()
		if err != nil {
			t.Fatal(err)
		}
		if err := cp.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		tombReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}:             {{txIndex: 1, value: TransactionWriteValue{Exists: false}}},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: false}}},
		}
		cp.SetTransactionVersionedValueReader(tombReader, 2)
		cp.CreateAccount(addr, corepb.AccountType_Contract)
		if got := cp.stateObjects[addr].accountKVGeneration; got != 0 {
			t.Fatalf("pre-detach replacement gen=%d, want 0", got)
		}
		cp.SetTransactionVersionedValueReader(nil, 0)
		if got := cp.stateObjects[addr].accountKVGeneration; got != 1 {
			t.Fatalf("post-detach copy replacement over gen-0 synthetic occupancy gen=%d, want 1", got)
		}
	})
}

// Round-14 R13-P1-02: Reverting to snapshot S under empty R3 after non-material
// wrapper eviction MUST restore effective durable-absent generation (1) BEFORE
// versioned overrides, so deleted gen-0 Q=V is never resurrected and SetAccountKV(Q,V)
// is not collapsed to a no-op, while explicit live/generation R3 overrides still win.
func TestRound14_R13P102_RollbackUnderEmptyR3RestoresEffectiveDurableAbsentGeneration(t *testing.T) {
	makeEnv := func(addr tcommon.Address, gen uint64) []byte {
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		return appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, gen, tcommon.Hash{})
	}
	seedDeletedGen0 := func(t *testing.T, addr tcommon.Address) (*Database, ethdb.Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		r1, err := s1.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, _ := New(r1, db)
		s2.DeleteAccount(addr)
		r2, err := s2.Commit()
		if err != nil {
			t.Fatal(err)
		}
		return db, disk, r2
	}

	t.Run("empty_R3_rollback_restores_gen1_and_does_not_resurrect_deleted_gen0", func(t *testing.T) {
		addr := testAddr(0xb4)
		db, disk, r2 := seedDeletedGen0(t, addr)

		r1Live := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, 1)}}},
		}
		r2Live := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, 1)}}},
		}
		r3Empty := testTransactionVersionedReader{}

		s, _ := New(r2, db)
		s.SetTransactionVersionedValueReader(r1Live, 2)
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		snapS := s.Snapshot()
		if err := s.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil {
			t.Fatal(err)
		}
		// Untouched live R2 -> empty R3 evicts non-material wrapper.
		s.SetTransactionVersionedValueReader(r2Live, 3)
		s.SetTransactionVersionedValueReader(r3Empty, 4)
		if s.stateObjects[addr] != nil {
			t.Fatalf("expected eviction on empty R3, got %+v", s.stateObjects[addr])
		}
		// Revert S while empty R3 is still bound!
		s.RevertToSnapshot(snapS)
		if obj := s.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
			t.Fatalf("post-revert under empty R3 gen=%v, want 1", obj)
		}
		if got, ok, err := s.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok {
			t.Fatalf("rollback under empty R3 resurrected deleted gen-0 Q=(%q,%v,%v)", got, ok, err)
		}
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		s.SetTransactionVersionedValueReader(nil, 0)
		r3, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r3 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
		}
		fwd, _ := New(r3, db)
		if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok || string(got) != "V" {
			t.Fatalf("committed Q=(%q,%v,%v), want V", got, ok, err)
		}
		if got, ok, err := fwd.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil || !ok || string(got) != "W" {
			t.Fatalf("committed R=(%q,%v,%v), want W", got, ok, err)
		}
	})

	t.Run("live_R3_and_explicit_generation_override_still_win_on_rollback", func(t *testing.T) {
		addr := testAddr(0xb5)
		db, _, r2 := seedDeletedGen0(t, addr)

		r1Live := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, 1)}}},
		}
		var gen4Buf [8]byte
		binary.BigEndian.PutUint64(gen4Buf[:], 4)
		r3Override := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}:             {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, 3)}}},
			{Kind: TransactionAccessAccountKVGeneration, Address: addr}: {{txIndex: 2, value: TransactionWriteValue{Exists: true, Value: gen4Buf[:]}}},
		}

		s, _ := New(r2, db)
		s.SetTransactionVersionedValueReader(r1Live, 2)
		if err := s.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		snapS := s.Snapshot()
		if err := s.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("R")); err != nil {
			t.Fatal(err)
		}
		s.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
		s.SetTransactionVersionedValueReader(r3Override, 4)
		s.RevertToSnapshot(snapS)
		if obj := s.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 4 {
			t.Fatalf("explicit R3 generation override after rollback gen=%v, want 4", obj)
		}
	})
}

// Round-14 R13-P1-03: Final detach (reader == nil) MUST unconditionally clear
// copied speculative provenance inside every kvResetChange checkpoint (even when
// delta == 0 and hydratedAddrs is empty after an earlier direct rebind) so
// post-detach rollback + flush + subsequent bind/detach never falsely rebases.
func TestRound14_R13P103_FinalDetachClearsCopiedResetCheckpointProvenance(t *testing.T) {
	addr := testAddr(0xb6)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Seed durable generation 5.
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	for i := 0; i < 5; i++ {
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
	}
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
	r1Reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
	}

	src, _ := New(r1, db)
	src.SetTransactionVersionedValueReader(r1Reader, 2)
	if err := src.ResetAccountKV(addr); err != nil { // 1 -> 2
		t.Fatal(err)
	}
	cp, err := src.Copy()
	if err != nil {
		t.Fatal(err)
	}
	cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
	snapS := cp.Snapshot()
	if err := cp.ResetAccountKV(addr); err != nil { // 2 -> 3
		t.Fatal(err)
	}
	// Direct rebind R1 -> empty R2: shifts current 3->7, checkpoint 2->6 (keeps Copied while R2 active).
	cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
		t.Fatalf("after direct rebind gen=%d, want 7", got)
	}
	// Immediately detach R2 without reading addr (delta == 0, hydratedAddrs empty).
	cp.SetTransactionVersionedValueReader(nil, 0)
	// Revert S: must restore gen 6 with speculativeGenOrigin == None!
	cp.RevertToSnapshot(snapS)
	obj := cp.stateObjects[addr]
	if obj == nil {
		t.Fatal("post-revert after final detach evicted addr stateObject")
	}
	if obj.accountKVGeneration != 6 || obj.speculativeGenOrigin != speculativeGenOriginNone || obj.hasSpeculativeFirstGen {
		t.Fatalf("post-revert after final detach leaked speculative provenance: gen=%d origin=%v firstGen=(%d,%v)",
			obj.accountKVGeneration, obj.speculativeGenOrigin, obj.speculativeFirstGen, obj.hasSpeculativeFirstGen)
	}
	// Reset unbound 6 -> 7, genuinely flush gen 7, then bind and detach empty reader with no writes!
	mTx1 := cp.DomainChangeJournalMark()
	if err := cp.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if err := cp.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}
	cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 4)
	cp.SetTransactionVersionedValueReader(nil, 0)
	if got := cp.stateObjects[addr].accountKVGeneration; got != 7 {
		t.Fatalf("empty bind/detach falsely rebased stable flushed gen 7 to %d", got)
	}
	r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || gotGen != 7 {
		t.Fatalf("committed KVGeneration=(%d,%v,%v), want (7,true)", gotGen, okG, err)
	}
	fwd, err := New(r2, db)
	if err != nil {
		t.Fatal(err)
	}
	if got := fwd.getStateObject(addr); got == nil || got.accountKVGeneration != 7 {
		t.Fatalf("reopened generation=%v, want 7", got)
	}
}

// Round-14 R13-P1-04: Replacement CreateAccount immediately after non-material
// wrapper eviction (no hiddenObjectDisplaceChange, no kvResetChange) MUST emit
// the displaced published synthetic generation's KV inverse (Q@gen0: W->absent),
// preserving Tx1 AsOfTxNum, committed rows, MuHash, and whole-block unwind.
func TestRound14_R13P104_ReplacementAfterNonMaterialEvictionEmitsDisplacedSyntheticInverse(t *testing.T) {
	addr := testAddr(0xb7)
	other := testAddr(0xb8)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(other, corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1: Genuinely flush synthetic gen-0 owner with Q=W (envelope E).
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	spy1 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy1, mTx1, 2); err != nil {
		t.Fatal(err)
	}
	var tx1SynthEnv []byte
	for _, ch := range spy1.changes {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
			tx1SynthEnv = bytes.Clone(ch.Next)
		}
	}
	if len(tx1SynthEnv) == 0 {
		t.Fatal("Tx1 missing synthetic AccountLatest publication")
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
		t.Fatal(err)
	}

	// Tx2: Bind live R1, delete Q, rebind untouched live R2, rebind empty R3
	// (evicting non-material wrapper!), CreateAccount while R3 bound, detach & flush!
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(liveReader, 3)
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 4)
	if s2.stateObjects[addr] != nil || len(s2.transactionVersionedHidden) != 0 {
		t.Fatalf("expected non-material wrapper evicted (not hidden): obj=%v hidden=%d",
			s2.stateObjects[addr], len(s2.transactionVersionedHidden))
	}
	s2.CreateAccount(addr, corepb.AccountType_Contract)
	s2.AddBalance(addr, 500)
	if got := s2.stateObjects[addr].accountKVGeneration; got != 0 {
		t.Fatalf("pre-detach replacement gen=%d, want 0", got)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	if got := s2.stateObjects[addr].accountKVGeneration; got != 1 {
		t.Fatalf("post-detach replacement gen=%d, want 1", got)
	}

	spy2 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy2, mTx2, 3); err != nil {
		t.Fatal(err)
	}
	wantAcc := types.NewAccount(addr, corepb.AccountType_Contract)
	wantAcc.SetBalance(500)
	wantCore, _ := wantAcc.MarshalStorageCoreV4(addr)
	wantEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wantCore, EmptyKVRoot, 1, tcommon.Hash{})

	sawAcc, sawGen, sawQInv := false, false, false
	for _, ch := range spy2.changes {
		if ch.Owner != addr {
			continue
		}
		switch ch.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			sawAcc = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists || !bytes.Equal(ch.Next, wantEnv) {
				t.Fatalf("Tx2 AccountLatest prev=(%v eqE=%v) next=(%v eqWant=%v)",
					ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists, bytes.Equal(ch.Next, wantEnv))
			}
		case rawdb.StateFlatDomainKVGeneration:
			sawGen = true
			if ch.PrevExists || !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 1 {
				t.Fatalf("Tx2 KVGeneration=(%x,%v)->(%x,%v), want absent->1", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		case rawdb.StateFlatDomainKVLatest:
			if ch.Generation == 0 && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
				sawQInv = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, []byte("W")) || ch.NextExists {
					t.Fatalf("Tx2 Q@gen0 inverse=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			}
		}
	}
	if !sawAcc || !sawGen || !sawQInv {
		t.Fatalf("Tx2 missing expected changes: sawAcc=%v sawGen=%v sawQInv=%v", sawAcc, sawGen, sawQInv)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Tx1 intermediate AsOf MUST return both synthetic E AND Q@gen0 == W!
	if asOfAcc, okA, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !okA || !bytes.Equal(asOfAcc, tx1SynthEnv) {
		t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v eqE=%v), want E", len(asOfAcc), okA, err, bytes.Equal(asOfAcc, tx1SynthEnv))
	}
	if asOfQ, okQ, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 2, 3); err != nil || !okQ || string(asOfQ) != "W" {
		t.Fatalf("AsOf(Tx1) Q@gen0=(%q,%v,%v), want W", asOfQ, okQ, err)
	}
	if gotQ, okQ, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q")); err != nil || okQ {
		t.Fatalf("committed Q@gen0=(%q,%v,%v), want absent", gotQ, okQ, err)
	}
	if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || gotGen != 1 {
		t.Fatalf("committed KVGeneration=(%d,%v,%v), want (1,true)", gotGen, okG, err)
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-14 R13-P2-01: Temporary non-material preserveForRebind placeholders (and
// non-material evictions) MUST reconcile buffered storage preimages to the
// effective durable-absent generation (1), never to a dummy placeholder 0.
func TestRound14_R13P201_NonMaterialPlaceholderDoesNotCorruptBufferedPreimages(t *testing.T) {
	slotK := tcommon.Hash{31: 0x41}
	makeEnv := func(addr tcommon.Address, gen uint64) []byte {
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		return appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, gen, tcommon.Hash{})
	}
	for _, tc := range []struct {
		name         string
		r1Gen        uint64
		directRebind bool
	}{
		{"r1_gen1_rebind_live_r2_then_detach_and_revert", 1, true},
		{"r1_gen3_rebind_live_r2_then_detach_and_revert", 3, true},
		{"r1_gen3_direct_detach_evict_and_revert", 3, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0xb9)
			meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}
			metaProto, _ := proto.Marshal(meta)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
			t.Cleanup(func() { _ = db.Close() })

			// Seed durable-absent owner with permanent counter 0 (effective durable-absent gen = 1).
			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
			r1, err := s1.Commit()
			if err != nil {
				t.Fatal(err)
			}
			s2, _ := New(r1, db)
			s2.DeleteAccount(addr)
			r2, err := s2.Commit()
			if err != nil {
				t.Fatal(err)
			}

			r1Reader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}:          {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, tc.r1Gen)}}},
				{Kind: TransactionAccessContractMetadata, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}}},
			}
			r2Live := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: makeEnv(addr, 1)}}},
			}

			s3, _ := New(r2, db)
			s3.SetTransactionVersionedValueReader(r1Reader, 2)
			if err := s3.SetAccountKV(addr, kvdomains.ContractStorage, optK, tcommon.Hash{31: 0x77}.Bytes()); err != nil {
				t.Fatal(err)
			}
			s3.RecordContractStoragePreimage(addr, optK, slotK)
			snapS := s3.Snapshot()
			if err := s3.DeleteAccountKV(addr, kvdomains.ContractStorage, optK); err != nil {
				t.Fatal(err)
			}
			if tc.directRebind {
				s3.SetTransactionVersionedValueReader(r2Live, 3)
			}
			s3.SetTransactionVersionedValueReader(nil, 0)
			s3.RevertToSnapshot(snapS)

			if obj := s3.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
				t.Fatalf("post-revert material owner gen=%v, want 1", obj)
			}
			if _, err := s3.Commit(); err != nil {
				t.Fatal(err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK); err != nil || !ok || got != slotK {
				t.Fatalf("committed gen-1 preimage=(%x,%v,%v), want slotK", got, ok, err)
			}
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK); err != nil || ok {
				t.Fatalf("committed stale gen-0 preimage=(%x,%v,%v), want absent", got, ok, err)
			}
			if tc.r1Gen != 1 {
				if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, tc.r1Gen, optK); err != nil || ok {
					t.Fatalf("committed stale gen-%d preimage=(%x,%v,%v), want absent", tc.r1Gen, got, ok, err)
				}
			}
		})
	}
}

// Round-14 R13-P2-02: An earlier throwaway preview starting before snapshot S
// MUST NOT permanently destroy surviving overlay checkpoints (whether already
// promoted or still pending), so reverting S and real-flushing from S emits
// exact Z -> V (distinct from real-flushed baseline Y) at contiguous Seq 3.
func TestRound14_R13P202_EarlierThrowawayPreviewPreservesSurvivingCheckpoints(t *testing.T) {
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	findKV := func(changes []*rawdb.StateDomainChange, addr tcommon.Address, key string) (*rawdb.StateDomainChange, bool) {
		for _, ch := range changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Domain == kvdomains.AccountResourceAux && string(ch.Key) == key {
				return ch, true
			}
		}
		return nil, false
	}

	for _, unpromotedZ := range []bool{false, true} {
		name := "promoted_Z_survives_earlier_throwaway_preview"
		if unpromotedZ {
			name = "unpromoted_pending_Z_survives_earlier_throwaway_preview"
		}
		t.Run(name, func(t *testing.T) {
			addr := testAddr(0xba)
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("X")); err != nil {
				t.Fatal(err)
			}
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
			pub := defaultStateDomainChangeRunner(disk)

			// Step 1: Genuinely flush Q=Y at Seq 1.
			m0 := s2.DomainChangeJournalMark()
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
				t.Fatal(err)
			}
			if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
				t.Fatal(err)
			}

			// Step 2: Independently collect and publish Y->Z at Seq 2.
			m1Mark := s2.DomainChangeJournalMark()
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Z")); err != nil {
				t.Fatal(err)
			}
			chZ, err := s2.collectDomainChangesSince(m1Mark, 3)
			if err != nil {
				t.Fatal(err)
			}
			kvZ, okZ := findKV(chZ, addr, "Q")
			if !okZ || kvZ == nil || kvZ.Seq != 2 || !bytes.Equal(kvZ.Prev, []byte("Y")) || !bytes.Equal(kvZ.Next, []byte("Z")) {
				t.Fatalf("chZ=(%v,%v), want Y->Z at Seq 2", kvZ, okZ)
			}
			if err := pub.PublishStateDomainChanges(chZ); err != nil {
				t.Fatal(err)
			}

			// Step 3: Snapshot S at m2Mark (end of Z).
			m2Mark := s2.DomainChangeJournalMark()
			snapS := s2.Snapshot()

			// Step 4: Write W (and optionally collect later writes to promote Z & W).
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
				t.Fatal(err)
			}
			if !unpromotedZ {
				if _, err := s2.collectDomainChangesSince(m2Mark, 4); err != nil {
					t.Fatal(err)
				}
				m3Mark := s2.DomainChangeJournalMark()
				if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("U")); err != nil {
					t.Fatal(err)
				}
				if _, err := s2.collectDomainChangesSince(m3Mark, 5); err != nil {
					t.Fatal(err)
				}
			}

			// Step 5: Earlier-mark throwaway preview starting BEFORE Z (at m1Mark); discard result!
			chThrowaway, err := s2.collectDomainChangesSince(m1Mark, 4)
			if err != nil {
				t.Fatal(err)
			}
			kvTh, okTh := findKV(chThrowaway, addr, "Q")
			if !okTh || kvTh == nil || !bytes.Equal(kvTh.Prev, []byte("Y")) {
				t.Fatalf("throwaway earlier preview from m1Mark=(%v,%v), want prev=Y", kvTh, okTh)
			}

			// Step 6: Revert S (back to m2Mark), write V, and genuinely flush from m2Mark!
			s2.RevertToSnapshot(snapS)
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("V")); err != nil {
				t.Fatal(err)
			}
			spy := &spyDomainChangePublisher{}
			if err := s2.publishDomainChangesSince(spy, m2Mark, 4); err != nil {
				t.Fatal(err)
			}
			kvV, okV := findKV(spy.changes, addr, "Q")
			if !okV || kvV == nil {
				t.Fatal("post-revert real flush missing Q change")
			}
			if kvV.Seq != 3 || !kvV.PrevExists || !bytes.Equal(kvV.Prev, []byte("Z")) || !kvV.NextExists || !bytes.Equal(kvV.Next, []byte("V")) {
				t.Fatalf("post-revert real flush Q=(seq=%d %q,%v -> %q,%v), want seq=3 Z->V",
					kvV.Seq, kvV.Prev, kvV.PrevExists, kvV.Next, kvV.NextExists)
			}
			if err := pub.PublishStateDomainChanges(spy.changes); err != nil {
				t.Fatal(err)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			for _, tc := range []struct {
				txNum uint64
				want  string
			}{{2, "Y"}, {3, "Z"}, {4, "V"}} {
				if got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), tc.txNum, 4); err != nil || !ok || string(got) != tc.want {
					t.Fatalf("AsOf(tx=%d) Q=(%q,%v,%v), want %q", tc.txNum, got, ok, err, tc.want)
				}
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-14 R13-P2-03: Binding and detaching an empty reader after previewing an
// unbound account mutation on a flushed synthetic gen-0 owner MUST NOT destroy
// the pre-binding accountChange's prevLatest (E), so real flush emits E->updated.
func TestRound14_R13P203_ReadOnlyBindAfterPreviewPreservesPreBindingSyntheticAccountHistory(t *testing.T) {
	addr := testAddr(0xbb)
	other := testAddr(0xbc)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(other, corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	env0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env0}}},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1: Genuinely flush synthetic gen-0 envelope E via KV-only write.
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	spy1 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy1, mTx1, 2); err != nil {
		t.Fatal(err)
	}
	var tx1SynthEnv []byte
	for _, ch := range spy1.changes {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
			tx1SynthEnv = bytes.Clone(ch.Next)
		}
	}
	if len(tx1SynthEnv) == 0 {
		t.Fatal("Tx1 missing synthetic AccountLatest publication")
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
		t.Fatal(err)
	}

	// Tx2: Unbound AddBalance(1), preview Tx2, then bind empty reader + GetBalance + detach!
	mTx2 := s2.DomainChangeJournalMark()
	s2.AddBalance(addr, 1)
	if _, err := s2.collectDomainChangesSince(mTx2, 3); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	if bal := s2.GetBalance(addr); bal != 1 {
		t.Fatalf("GetBalance under empty reader=%d, want 1", bal)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)

	// Genuinely flush Tx2 from mTx2: MUST emit Prev=E -> updated!
	spy2 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy2, mTx2, 3); err != nil {
		t.Fatal(err)
	}
	wantAcc := types.NewAccount(addr, corepb.AccountType_Normal)
	wantAcc.SetBalance(1)
	wantCore, _ := wantAcc.MarshalStorageCoreV4(addr)
	wantEnv := appendStateAccountV2Fields(nil, StateAccountVersion, wantCore, EmptyKVRoot, 0, tcommon.Hash{})
	sawAcc := false
	for _, ch := range spy2.changes {
		if ch.Owner != addr {
			continue
		}
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest {
			t.Fatalf("unexpected KVLatest inverse on balance-only update: gen=%d dom=%v key=%q prev=(%q,%v) next=(%q,%v)",
				ch.Generation, ch.Domain, ch.Key, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
		}
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
			sawAcc = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists || !bytes.Equal(ch.Next, wantEnv) {
				t.Fatalf("Tx2 AccountLatest prev=(%v eqE=%v) next=(%v eqWant=%v), want E->updated",
					ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists, bytes.Equal(ch.Next, wantEnv))
			}
		}
	}
	if !sawAcc {
		t.Fatal("Tx2 missing AccountLatest change")
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if asOfAcc, okA, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !okA || !bytes.Equal(asOfAcc, tx1SynthEnv) {
		t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v eqE=%v), want E", len(asOfAcc), okA, err, bytes.Equal(asOfAcc, tx1SynthEnv))
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-14 R13-P2-04: DomainChangeStage.FlushOrdinal MUST reject advancing past
// an unaccepted provisional preview before mutating capture state, so calling
// FlushFinal (from journalMark) publishes contiguous [1, 2] with zero gap.
func TestRound14_R13P204_StageRejectsSkippingUnacceptedPreviewAndPreservesContiguousSeq(t *testing.T) {
	addr := testAddr(0xbd)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 10)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Step 1: Stage Tx1 (Seq 1).
	m0 := stage.JournalMark()
	s2.AddBalance(addr, 5) // 10 -> 15
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	mAfterTx1 := s2.changeSet.journalMark
	if s2.changeSet.seq != 1 || len(stage.pending) != 1 {
		t.Fatalf("after Tx1 seq=%d pending=%d, want (1,1)", s2.changeSet.seq, len(stage.pending))
	}

	// Step 2: Independently preview Tx2 (Seq 2; accepted seq stays 1).
	s2.AddBalance(addr, 7) // 15 -> 22
	chPrev, err := s2.collectDomainChangesSince(mAfterTx1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(chPrev) != 1 {
		t.Fatalf("preview len=%d, want 1 (acceptedSeq=%d)", len(chPrev), s2.changeSet.seq)
	}
	if chPrev[0].Seq != 2 || s2.changeSet.seq != 1 {
		t.Fatalf("preview seq=%d acceptedSeq=%d, want (2, 1)", chPrev[0].Seq, s2.changeSet.seq)
	}

	// Step 3-4: Advance mark past preview, make 3rd change, call FlushOrdinal(mSkipped, 1) -> MUST REJECT atomically!
	mSkipped := stage.JournalMark()
	s2.AddBalance(addr, 9) // 22 -> 31
	if err := stage.FlushOrdinal(mSkipped, 1); err == nil {
		t.Fatal("expected FlushOrdinal skipping unaccepted preview to fail closed")
	}
	if s2.changeSet.seq != 1 || len(stage.pending) != 1 || s2.changeSet.journalMark != mAfterTx1 {
		t.Fatalf("rejected FlushOrdinal mutated stage state: seq=%d pending=%d mark=%d (want 1,1,%d)",
			s2.changeSet.seq, len(stage.pending), s2.changeSet.journalMark, mAfterTx1)
	}

	// Step 5: FlushFinal (from journalMark mAfterTx1) incorporates [mAfterTx1..end] contiguously at Seq 2!
	if err := stage.FlushFinal(); err != nil {
		t.Fatalf("FlushFinal after rejected skip failed: %v", err)
	}
	if s2.changeSet.seq != 2 {
		t.Fatalf("final accepted seq=%d, want 2", s2.changeSet.seq)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-14 R13-P2-05: Manual finishDomainChangeFlush after collectDomainChangesSince
// of an account-only no-journal write (AddAllowanceFinalReward on an existing
// ordinary account, including txNum == 0) MUST commit preview sequence and txNum
// bookkeeping so the next published change never reuses Seq 1.
func TestRound14_R13P205_ManualFinishAfterAccountOnlyNoJournalCollectPreservesSeqAndZeroTxNum(t *testing.T) {
	addr := testAddr(0xbe)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 0, 0)
	mSeed := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	if err := s1.FlushDomainChangesSince(mSeed, 0); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 0})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 0, 1)
	pub := defaultStateDomainChangeRunner(disk)

	// Account-only no-journal mutation with txNum == 0 and unchanged journal length!
	m0 := s2.DomainChangeJournalMark()
	s2.AddAllowanceFinalReward(addr, 11)
	if s2.DomainChangeJournalMark() != m0 {
		t.Fatalf("expected unchanged journal mark %d, got %d", m0, s2.DomainChangeJournalMark())
	}
	ch1, err := s2.collectDomainChangesSince(m0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(ch1) != 1 {
		t.Fatalf("ch1 len=%d, want 1", len(ch1))
	}
	if ch1[0].Seq != 1 || ch1[0].TxNum != 0 {
		t.Fatalf("ch1=(seq=%d tx=%d), want (1, 0)", ch1[0].Seq, ch1[0].TxNum)
	}
	if err := pub.PublishStateDomainChanges(ch1); err != nil {
		t.Fatal(err)
	}
	// Manual finishDomainChangeFlush MUST commit Seq 1 and TxNum 0.
	s2.finishDomainChangeFlush()
	if s2.changeSet.seq != 1 || s2.changeSet.txNum != 0 {
		t.Fatalf("after manual finish seq=%d txNum=%d, want (1,0)", s2.changeSet.seq, s2.changeSet.txNum)
	}

	// Next change MUST receive Seq 2 (never overwriting Seq 1 in rawdb)!
	m1 := s2.DomainChangeJournalMark()
	s2.AddBalance(addr, 5)
	ch2, err := s2.collectDomainChangesSince(m1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(ch2) != 1 {
		t.Fatalf("ch2 len=%d, want 1", len(ch2))
	}
	if ch2[0].Seq != 2 || ch2[0].TxNum != 1 {
		t.Fatalf("ch2=(seq=%d tx=%d), want (2, 1)", ch2[0].Seq, ch2[0].TxNum)
	}
	if err := pub.PublishStateDomainChanges(ch2); err != nil {
		t.Fatal(err)
	}
	s2.finishDomainChangeFlush()

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Both txNum=0 (bal=100, allowance=11) and txNum=1 (bal=105, allowance=11) are intact!
	raw0, ok0, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 0, 1)
	if err != nil || !ok0 {
		t.Fatalf("AsOf(tx=0) ok=%v err=%v", ok0, err)
	}
	var env0 StateAccountV3
	if err := decodeStateAccountV3Into(raw0, &env0); err != nil {
		t.Fatal(err)
	}
	acc0, err := types.UnmarshalAccountStorageCoreV4(env0.AccountProto, addr)
	if err != nil {
		t.Fatal(err)
	}
	if acc0.Balance() != 100 || acc0.Allowance() != 11 {
		t.Fatalf("AsOf(tx=0) bal=%d allowance=%d, want (100,11) (Seq 1 must not be overwritten)", acc0.Balance(), acc0.Allowance())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 1},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 0},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-14 R13-P2-06: Rollback hydration in revertForState MUST respect pre- and
// post-hydration sticky StateDB errors so neither a prior read error on B nor a
// malformed versioned override on A overwrites cached A or mutates hydration maps.
func TestRound14_R13P206_RollbackHydrationRespectsStickyErrorAndMalformedOverride(t *testing.T) {
	addrA := testAddr(0xbf)
	addrB := testAddr(0xa0)
	baseDisk := ethrawdb.NewMemoryDatabase()
	baseDB := NewDatabase(baseDisk)
	t.Cleanup(func() { _ = baseDB.Close() })

	seed, _ := New(tcommon.Hash{}, baseDB)
	seed.CreateAccount(addrA, corepb.AccountType_Normal)
	seed.AddBalance(addrA, 111)
	seed.CreateAccount(addrB, corepb.AccountType_Normal)
	seed.AddBalance(addrB, 222)
	rSeed, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("prior_sticky_error_on_B_blocks_rollback_hydration_on_A", func(t *testing.T) {
		errB := errors.New("injected durable failure on B")
		var armedB atomic.Bool
		faultDisk := &failOnKeyGetDB{
			Database: baseDisk,
			failKey:  rawdb.StateAccountLatestCommitmentKey(addrB),
			armed:    &armedB,
			err:      errB,
		}
		faultDB := NewDatabase(faultDisk)
		t.Cleanup(func() { _ = faultDB.Close() })

		s, _ := New(rSeed, faultDB)
		if bal := s.GetBalance(addrA); bal != 111 {
			t.Fatalf("warmed A bal=%d, want 111", bal)
		}
		origPtrA := s.stateObjects[addrA]
		snapS := s.Snapshot()
		s.AddBalance(addrA, 1)

		overrideAcc := types.NewAccount(addrA, corepb.AccountType_Normal)
		overrideAcc.SetBalance(999)
		overrideCore, _ := overrideAcc.MarshalStorageCoreV4(addrA)
		overrideEnv := appendStateAccountV2Fields(nil, StateAccountVersion, overrideCore, EmptyKVRoot, 0, tcommon.Hash{})
		s.SetTransactionVersionedValueReader(testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addrA}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: overrideEnv}}},
		}, 2)

		armedB.Store(true)
		_ = s.GetBalance(addrB)
		armedB.Store(false)
		if !errors.Is(s.Error(), errB) {
			t.Fatalf("sticky error=%v, want %v", s.Error(), errB)
		}

		// Revert S while still bound: must restore A to 111 without hydrating 999!
		s.RevertToSnapshot(snapS)
		if s.stateObjects[addrA] != origPtrA || origPtrA.account.Balance() != 111 {
			t.Fatalf("rollback hydrated cached A despite sticky error: ptrEq=%v bal=%d, want true and 111",
				s.stateObjects[addrA] == origPtrA, origPtrA.account.Balance())
		}
		if _, ok := s.transactionVersionedHydrated[addrA]; ok {
			t.Fatal("rollback marked A hydrated despite sticky error")
		}
		if _, ok := s.transactionVersionedMissing[addrA]; ok {
			t.Fatal("rollback marked A missing despite sticky error")
		}
		if _, ok := s.transactionVersionedHidden[addrA]; ok {
			t.Fatal("rollback moved A to hidden despite sticky error")
		}
	})

	t.Run("malformed_versioned_override_during_rollback_leaves_cached_A_and_maps_untouched", func(t *testing.T) {
		s, _ := New(rSeed, baseDB)
		if bal := s.GetBalance(addrA); bal != 111 {
			t.Fatalf("warmed A bal=%d, want 111", bal)
		}
		origPtrA := s.stateObjects[addrA]
		snapS := s.Snapshot()
		s.AddBalance(addrA, 1)

		s.SetTransactionVersionedValueReader(testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addrA}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: []byte{0xff, 0x01, 0x02}}}},
		}, 2)
		s.RevertToSnapshot(snapS)

		if s.Error() == nil {
			t.Fatal("expected sticky decode error from malformed versioned override during rollback")
		}
		if s.stateObjects[addrA] != origPtrA || origPtrA.account.Balance() != 111 {
			t.Fatalf("malformed rollback hydration corrupted cached A: ptrEq=%v bal=%d",
				s.stateObjects[addrA] == origPtrA, origPtrA.account.Balance())
		}
		if _, ok := s.transactionVersionedHydrated[addrA]; ok {
			t.Fatal("malformed rollback hydration marked A hydrated")
		}
		if _, ok := s.transactionVersionedMissing[addrA]; ok {
			t.Fatal("malformed rollback hydration marked A missing")
		}
		if _, ok := s.transactionVersionedHidden[addrA]; ok {
			t.Fatal("malformed rollback hydration moved A to hidden")
		}
	})
}

// Round-14 R13-P2-07: Speculative-generation boundary scanning on detach MUST
// depend on the authoritative journalMark/versionedBindJournalMark and never be
// suppressed by an unaccepted provisional preview watermark.
func TestRound14_R13P207_UnacceptedPreviewWatermarkCannotSuppressSpeculativeResetRebase(t *testing.T) {
	addr := testAddr(0xa1)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	for i := 0; i < 5; i++ {
		if err := s1.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
	}
	r1, err := s1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
	r1Reader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
	s2.SetTransactionVersionedValueReader(r1Reader, 2)
	if err := s2.ResetAccountKV(addr); err != nil {
		t.Fatal(err)
	}
	if got := s2.stateObjects[addr].accountKVGeneration; got != 2 {
		t.Fatalf("pre-detach speculative gen=%d, want 2", got)
	}
	// Preview while reader is bound MUST remain fail-closed.
	if _, err := s2.collectDomainChangesSince(0, 2); err == nil {
		t.Fatal("expected collectDomainChangesSince blocked while versioned reader is bound")
	}
	// Defense-in-depth: even if a provisional pending watermark were ahead of
	// versionedBindJournalMark, buildPostMarkGenBoundaries MUST still scan from
	// max(journalMark, versionedBindJournalMark) and rebase 2 -> 6 on detach!
	s2.changeSet.hasPendingCollected = true
	s2.changeSet.pendingCollectEnd = s2.journal.length()
	s2.SetTransactionVersionedValueReader(nil, 0)
	if got := s2.stateObjects[addr].accountKVGeneration; got != 6 {
		t.Fatalf("post-detach gen=%d, want 6 (provisional watermark must never suppress rebasing)", got)
	}
	_ = b1Hash
}

// Round-14 R13-P3-01: N sequential independent zero+finalize+collect intervals
// over N synthetic owners MUST retire processed dirtySyntheticOwners candidates
// per promoted overlay frame (exact N total candidate visits, NOT O(N^2)), and
// rolling back promoted frames MUST restore retired dirtySyntheticOwners.
func TestRound14_R13P301_SequentialIndependentSyntheticDisappearancesAreLinear(t *testing.T) {
	const nOwners = 120
	slotK := tcommon.Hash{31: 0x06}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(testAddr(0xa2), corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2+nOwners))
	pub := defaultStateDomainChangeRunner(disk)

	owners := make([]tcommon.Address, nOwners)
	liveReader := testTransactionVersionedReader{}
	for i := 0; i < nOwners; i++ {
		var addr tcommon.Address
		addr[0] = 0x41
		addr[18] = 0xa3
		addr[19] = byte(i >> 8)
		addr[20] = byte(i + 1)
		owners[i] = addr
		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		env0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader[TransactionAccessKey{Kind: TransactionAccessAccount, Address: addr}] = []testTransactionVersion{
			{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: env0}},
		}
	}
	mSeed := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	for i, addr := range owners {
		s2.SetState(addr, slotK, tcommon.Hash{31: byte(i%200 + 1)})
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	s2.FinalizeTransaction()
	chSeed, err := s2.collectDomainChangesSince(mSeed, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishStateDomainChanges(chSeed); err != nil {
		t.Fatal(err)
	}

	// Sequentially zero, finalize, and independently collect one owner per step.
	s2.changeSet.dirtySynthCandidateVisits = 0
	var midSnap int
	for i, addr := range owners {
		if i == nOwners-2 {
			midSnap = s2.Snapshot()
		}
		mStep := s2.DomainChangeJournalMark()
		s2.SetState(addr, slotK, tcommon.Hash{})
		s2.FinalizeTransaction()
		chStep, err := s2.collectDomainChangesSince(mStep, uint64(3+i))
		if err != nil {
			t.Fatal(err)
		}
		sawDel := false
		for _, ch := range chStep {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.PrevExists && !ch.NextExists {
				sawDel = true
			}
		}
		if !sawDel {
			t.Fatalf("step %d missing synthetic owner disappearance for %s", i, addr.Hex())
		}
		if err := pub.PublishStateDomainChanges(chStep); err != nil {
			t.Fatal(err)
		}
	}
	// Exact N candidate visits (1 per step), NOT O(N^2) = 7,260!
	if s2.changeSet.dirtySynthCandidateVisits != uint64(nOwners) {
		t.Fatalf("dirtySynthCandidateVisits=%d, want exact linear %d", s2.changeSet.dirtySynthCandidateVisits, nOwners)
	}
	// Verify rollback of promoted tail frames restores retired dirtySyntheticOwners!
	s2.RevertToSnapshot(midSnap)
	if _, restored := s2.changeSet.dirtySyntheticOwners[owners[nOwners-2]]; !restored {
		t.Fatal("reverting promoted frame did not restore retired dirtySyntheticOwners candidate")
	}
}

// Round-15 R14-P1-01: After deleting Q on a published gen-0 synthetic owner,
// evicting through R1->R2->R3, creating a replacement rebased to gen 1 (via
// e.rebasedGenHistory with no kvResetChange), and writing SetAccountKV(Q, X)
// before Tx2 flush (both X!=W and X==W), Tx2 MUST emit Q@0: W->absent AND
// Q@1: absent->X (never W->X and never silently dropped when X==W), preserving
// Tx1 AsOfTxNum, committed latest rows, MuHash, and whole-block unwind.
func TestRound15_R14P101_RebasedReplacementSameKeyRewriteEmitsFreshGen1AndOldInverse(t *testing.T) {
	for _, tc := range []struct {
		name string
		valX string
	}{
		{name: "X_not_equal_W", valX: "X"},
		{name: "X_equal_W", valX: "W"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0xc1)
			other := testAddr(0xc2)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(other, corepb.AccountType_Normal)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
			liveReader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
			}

			s2, _ := New(r1, db)
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

			// Tx1: Genuinely publish synthetic gen-0 owner (E, Q=W).
			mTx1 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(liveReader, 2)
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
				t.Fatal(err)
			}
			s2.SetTransactionVersionedValueReader(nil, 0)
			spy1 := &spyDomainChangePublisher{}
			if err := s2.publishDomainChangesSince(spy1, mTx1, 2); err != nil {
				t.Fatal(err)
			}
			var tx1SynthEnv []byte
			for _, ch := range spy1.changes {
				if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
					tx1SynthEnv = bytes.Clone(ch.Next)
				}
			}
			if len(tx1SynthEnv) == 0 {
				t.Fatal("Tx1 missing synthetic AccountLatest publication")
			}
			if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
				t.Fatal(err)
			}

			// Tx2: Delete Q, evict via R1->R2->R3, CreateAccount under R3, detach
			// (rebased to gen 1 via e.rebasedGenHistory), then write Q=valX before flush!
			mTx2 := s2.DomainChangeJournalMark()
			s2.SetTransactionVersionedValueReader(liveReader, 2)
			if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
				t.Fatal(err)
			}
			s2.SetTransactionVersionedValueReader(liveReader, 3)
			s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 4)
			if s2.stateObjects[addr] != nil || len(s2.transactionVersionedHidden) != 0 {
				t.Fatalf("expected non-material wrapper evicted: obj=%v hidden=%d", s2.stateObjects[addr], len(s2.transactionVersionedHidden))
			}
			s2.CreateAccount(addr, corepb.AccountType_Contract)
			s2.AddBalance(addr, 500)
			s2.SetTransactionVersionedValueReader(nil, 0)
			if obj := s2.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
				t.Fatalf("post-detach replacement obj=%v, want gen 1", obj)
			}
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte(tc.valX)); err != nil {
				t.Fatal(err)
			}

			spy2 := &spyDomainChangePublisher{}
			if err := s2.publishDomainChangesSince(spy2, mTx2, 3); err != nil {
				t.Fatal(err)
			}
			sawAcc, sawGen, sawQ0Inv, sawQ1New := false, false, false, false
			for _, ch := range spy2.changes {
				if ch.Owner != addr {
					continue
				}
				switch ch.FlatDomain {
				case rawdb.StateFlatDomainAccountLatest:
					sawAcc = true
					if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists {
						t.Fatalf("Tx2 AccountLatest prev=(%v eqE=%v) next=%v", ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists)
					}
				case rawdb.StateFlatDomainKVGeneration:
					sawGen = true
					if ch.PrevExists || !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 1 {
						t.Fatalf("Tx2 KVGeneration=(%x,%v)->(%x,%v), want absent->1", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
					}
				case rawdb.StateFlatDomainKVLatest:
					if ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
						switch ch.Generation {
						case 0:
							sawQ0Inv = true
							if !ch.PrevExists || string(ch.Prev) != "W" || ch.NextExists {
								t.Fatalf("Tx2 Q@0=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
							}
						case 1:
							sawQ1New = true
							if ch.PrevExists || !ch.NextExists || string(ch.Next) != tc.valX {
								t.Fatalf("Tx2 Q@1=(%q,%v)->(%q,%v), want absent->%q", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists, tc.valX)
							}
						default:
							t.Fatalf("unexpected Q generation %d", ch.Generation)
						}
					}
				}
			}
			if !sawAcc || !sawGen || !sawQ0Inv || !sawQ1New {
				t.Fatalf("Tx2 missing rows: sawAcc=%v sawGen=%v sawQ0Inv=%v sawQ1New=%v", sawAcc, sawGen, sawQ0Inv, sawQ1New)
			}
			if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
				t.Fatal(err)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			if asOfQ0, ok0, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 2, 3); err != nil || !ok0 || string(asOfQ0) != "W" {
				t.Fatalf("AsOf(Tx1) Q@0=(%q,%v,%v), want W", asOfQ0, ok0, err)
			}
			if curQ1, ok1, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !ok1 || string(curQ1) != tc.valX {
				t.Fatalf("committed Q@1=(%q,%v,%v), want %q", curQ1, ok1, err, tc.valX)
			}
			if _, ok0, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok0 {
				t.Fatalf("committed Q@0=(ok=%v,err=%v), want absent", ok0, err)
			}

			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
			if _, ok1, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.AccountResourceAux, []byte("Q")); err != nil || ok1 {
				t.Fatalf("post-unwind Q@1=(ok=%v,err=%v), want absent", ok1, err)
			}
		})
	}
}

// Round-15 R14-P1-02: A copied explicit live owner (published synthetic gen-1
// owner over durable counter 0 -> AddBalance(1) -> flushed -> Copy()) MUST
// preserve generation 1 on both ordinary snapshot rollback AND empty-reader
// hydration/detach (never bumping to 2), while deleting it before a nested Copy
// clears liveOwner so successor creation on the nested copy advances to 2.
func TestRound15_R14P102_CopiedExplicitLiveOwnerPreservesGenOnRollbackAndEmptyReaderDetach(t *testing.T) {
	addr := testAddr(0xc3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Create + Delete addr -> durable absent with KVGeneration counter 0.
	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.DeleteAccount(addr)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
	}

	// Block 2: Publish synthetic gen-1 owner (Q=W), convert to explicit via AddBalance(1), flush.
	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}
	mTx2 := s2.DomainChangeJournalMark()
	s2.AddBalance(addr, 1)
	if err := s2.FlushDomainChangesSince(mTx2, 3); err != nil {
		t.Fatal(err)
	}
	if len(s2.changeSet.flushedSyntheticOwners) != 0 {
		t.Fatalf("expected explicit flush to clear flushedSyntheticOwners, got %d", len(s2.changeSet.flushedSyntheticOwners))
	}
	if origObj := s2.stateObjects[addr]; origObj == nil || origObj.accountKVGeneration != 1 || origObj.accountKVGenerationDirty {
		t.Fatalf("expected clean explicit gen-1 owner before copy, got %+v", origObj)
	}

	// Copy and compare ordinary rollback + empty-reader detach against original.
	cp, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	snapOrig := s2.Snapshot()
	s2.AddBalance(addr, 5)
	s2.RevertToSnapshot(snapOrig)

	snapCP := cp.Snapshot()
	cp.AddBalance(addr, 5)
	cp.RevertToSnapshot(snapCP)

	origObj := s2.stateObjects[addr]
	cpObj := cp.stateObjects[addr]
	if origObj == nil || cpObj == nil {
		t.Fatalf("unexpected nil object after rollback: orig=%v cp=%v", origObj, cpObj)
	}
	if origObj.accountKVGeneration != 1 || cpObj.accountKVGeneration != 1 {
		t.Fatalf("rollback generation mismatch: orig=%d cp=%d, want (1, 1)", origObj.accountKVGeneration, cpObj.accountKVGeneration)
	}

	// Empty-reader hydration + mutation + detach on copy MUST also keep gen 1.
	cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	cp.AddBalance(addr, 7)
	cp.SetTransactionVersionedValueReader(nil, 0)
	if got := cp.stateObjects[addr]; got == nil || got.accountKVGeneration != 1 {
		t.Fatalf("copy post-empty-reader-detach gen=%v, want 1", got)
	}

	// Negative control: DeleteAccount on copy + nested copy clears liveOwner so
	// successor materialization on nested copy advances to gen 2.
	cpDel, err := cp.Copy()
	if err != nil {
		t.Fatal(err)
	}
	cpDel.DeleteAccount(addr)
	cpNested, err := cpDel.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if cg, ok := cpNested.copiedPublishedGens[addr]; !ok || cg.liveOwner || !cg.hasGen || cg.gen != 1 {
		t.Fatalf("nested copy after DeleteAccount copiedPublishedGens=(%+v,%v), want absent/deleted gen=1", cg, ok)
	}
	if wantGen, ok := cpNested.recomputeDurableAbsentGeneration(addr); !ok || wantGen != 2 {
		t.Fatalf("nested deleted copy recomputeDurableAbsentGeneration=(%d,%v), want (2,true)", wantGen, ok)
	}

	// Commit cp and confirm generation 1 and Q@1=W persisted cleanly.
	r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if genRow, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || genRow != 1 {
		t.Fatalf("committed KVGeneration=(%d,%v,%v), want (1,true)", genRow, okG, err)
	}
	if qVal, okQ, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !okQ || string(qVal) != "W" {
		t.Fatalf("committed Q@1=(%q,%v,%v), want W", qVal, okQ, err)
	}
}

// Round-15 R14-P1-03: Detaching empty R3 BEFORE calling CreateAccount after
// non-material wrapper eviction MUST allocate gen 1 (not 0), preserve the
// published synthetic envelope E as prevLatest, emit KVGeneration absent->1
// (not 0->1), emit Q@0: W->absent, and emit Q@1: absent->W cleanly across
// MuHash rebuild and whole-block unwind.
func TestRound15_R14P103_UnboundReplacementAfterEvictionPreservesSynthEnvelopeAndInverse(t *testing.T) {
	addr := testAddr(0xc4)
	other := testAddr(0xc5)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(other, corepb.AccountType_Normal)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	liveReader := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)

	// Tx1: Genuinely publish synthetic gen-0 owner (E, Q=W).
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	spy1 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy1, mTx1, 2); err != nil {
		t.Fatal(err)
	}
	var tx1SynthEnv []byte
	for _, ch := range spy1.changes {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
			tx1SynthEnv = bytes.Clone(ch.Next)
		}
	}
	if len(tx1SynthEnv) == 0 {
		t.Fatal("Tx1 missing synthetic AccountLatest publication")
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy1.changes); err != nil {
		t.Fatal(err)
	}

	// Tx2: Delete Q, evict via R1->R2->R3, DETACH R3 BEFORE CreateAccount!
	mTx2 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveReader, 2)
	if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(liveReader, 3)
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 4)
	s2.SetTransactionVersionedValueReader(nil, 0)
	if s2.stateObjects[addr] != nil {
		t.Fatalf("expected evicted wrapper before unbound CreateAccount, got %+v", s2.stateObjects[addr])
	}
	s2.CreateAccount(addr, corepb.AccountType_Contract)
	s2.AddBalance(addr, 500)
	if obj := s2.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
		t.Fatalf("unbound replacement after eviction obj=%v, want gen 1", obj)
	}
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}

	spy2 := &spyDomainChangePublisher{}
	if err := s2.publishDomainChangesSince(spy2, mTx2, 3); err != nil {
		t.Fatal(err)
	}
	sawAcc, sawGen, sawQ0Inv, sawQ1New := false, false, false, false
	for _, ch := range spy2.changes {
		if ch.Owner != addr {
			continue
		}
		switch ch.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			sawAcc = true
			if !ch.PrevExists || !bytes.Equal(ch.Prev, tx1SynthEnv) || !ch.NextExists {
				t.Fatalf("Tx2 AccountLatest prev=(%v eqE=%v) next=%v", ch.PrevExists, bytes.Equal(ch.Prev, tx1SynthEnv), ch.NextExists)
			}
		case rawdb.StateFlatDomainKVGeneration:
			sawGen = true
			if ch.PrevExists || !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 1 {
				t.Fatalf("Tx2 KVGeneration=(%x,%v)->(%x,%v), want absent->1", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
		case rawdb.StateFlatDomainKVLatest:
			if ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
				switch ch.Generation {
				case 0:
					sawQ0Inv = true
					if !ch.PrevExists || string(ch.Prev) != "W" || ch.NextExists {
						t.Fatalf("Tx2 Q@0=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
					}
				case 1:
					sawQ1New = true
					if ch.PrevExists || !ch.NextExists || string(ch.Next) != "W" {
						t.Fatalf("Tx2 Q@1=(%q,%v)->(%q,%v), want absent->W", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
					}
				}
			}
		}
	}
	if !sawAcc || !sawGen || !sawQ0Inv || !sawQ1New {
		t.Fatalf("Tx2 missing rows: sawAcc=%v sawGen=%v sawQ0Inv=%v sawQ1New=%v", sawAcc, sawGen, sawQ0Inv, sawQ1New)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy2.changes); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	if asOfAcc, okA, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, 2, 3); err != nil || !okA || !bytes.Equal(asOfAcc, tx1SynthEnv) {
		t.Fatalf("AsOf(Tx1) AccountLatest=(len=%d ok=%v err=%v eqE=%v), want E", len(asOfAcc), okA, err, bytes.Equal(asOfAcc, tx1SynthEnv))
	}
	if asOfQ0, ok0, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q"), 2, 3); err != nil || !ok0 || string(asOfQ0) != "W" {
		t.Fatalf("AsOf(Tx1) Q@0=(%q,%v,%v), want W", asOfQ0, ok0, err)
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
	if _, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || okG {
		t.Fatalf("post-unwind KVGeneration=(ok=%v,err=%v), want absent", okG, err)
	}
}

// Round-15 R14-P1-04: Successful deferred-fold commit MUST clear
// copiedPublishedGens via resetJournal so reusing the committed StateDB or
// taking CopyBlockExecutionBase into the next block cannot inherit stale
// synthetic gen-0 occupancy over the newly committed durable counter 0.
func TestRound15_R14P104_DeferredFoldCommitClearsCopiedPublishedGensOnReuse(t *testing.T) {
	addr := testAddr(0xc6)
	b1Hash := tcommon.Hash{31: 1}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	acc := types.NewAccount(addr, corepb.AccountType_Contract)
	coreBytes, _ := acc.MarshalStorageCoreV4(addr)
	envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
	envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
	liveGen0 := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
	}
	liveGen1 := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
	}

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m0 := s1.DomainChangeJournalMark()
	s1.SetTransactionVersionedValueReader(liveGen0, 2)
	if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s1.SetTransactionVersionedValueReader(nil, 0)
	if err := s1.FlushDomainChangesSince(m0, 1); err != nil {
		t.Fatal(err)
	}

	// Copy published synthetic gen-0 owner, terminally delete, and commit via deferred fold.
	cp, err := s1.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if len(cp.copiedPublishedGens) == 0 {
		t.Fatal("expected copiedPublishedGens populated on Copy")
	}
	cp.DeleteAccount(addr)
	scope := cp.NewCommitScope()
	defer scope.Close()
	cp.SetDeferFold(true)
	zeroRoot, _, err := cp.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1, DeepAsync: true})
	if err != nil {
		t.Fatal(err)
	}
	if zeroRoot != (tcommon.Hash{}) {
		t.Fatalf("expected deferred zero root, got %s", zeroRoot.Hex())
	}
	if len(cp.copiedPublishedGens) != 0 {
		t.Fatalf("deferred-fold commit retained stale copiedPublishedGens: %+v", cp.copiedPublishedGens)
	}
	captured := cp.TakeCapturedFold()
	if captured == nil {
		t.Fatal("expected non-nil CapturedCommit")
	}
	root, err := captured.Fold(cp.accountKVIndex())
	if err != nil {
		t.Fatal(err)
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != root {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, root.Hex())
	}
	if genRow, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || genRow != 0 {
		t.Fatalf("committed durable counter=(%d,%v,%v), want (0,true)", genRow, okG, err)
	}

	// Reuse post-commit state via CopyBlockExecutionBase into next block.
	nextBase, err := cp.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	if len(nextBase.copiedPublishedGens) != 0 {
		t.Fatalf("CopyBlockExecutionBase inherited stale copiedPublishedGens: %+v", nextBase.copiedPublishedGens)
	}
	nextBase.SetTransactionVersionedValueReader(liveGen1, 2)
	if err := nextBase.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	nextBase.SetTransactionVersionedValueReader(nil, 0)
	obj := nextBase.stateObjects[addr]
	if obj == nil {
		t.Fatal("expected materialized synthetic owner on next block")
	}
	if obj.accountKVGeneration != 1 {
		t.Fatalf("post-deferred-commit reused StateDB allocated gen=%d, want 1 (durable counter 0 + 1)", obj.accountKVGeneration)
	}
}

// Round-15 R14-P1-05: Installing block-level capture (SetDomainChangeSetWriterRange
// or BeginDomainChangeJournalCapture) AFTER a speculative ResetAccountKV while a
// versioned reader is still bound MUST NOT suppress detach generation rebasing.
func TestRound15_R14P105_CaptureInitAfterSpeculativeResetStillRebasesOnDetach(t *testing.T) {
	for _, mode := range []string{"SetDomainChangeSetWriterRange", "BeginDomainChangeJournalCapture"} {
		t.Run(mode, func(t *testing.T) {
			addr := testAddr(0xc7)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			for i := 0; i < 5; i++ {
				if err := s1.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
			r1Spec := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
			}

			s2, _ := New(r1, db)
			s2.SetTransactionVersionedValueReader(r1Spec, 2)
			if err := s2.ResetAccountKV(addr); err != nil {
				t.Fatal(err)
			}
			if obj := s2.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 2 {
				t.Fatalf("speculative reset obj=%v, want gen 2", obj)
			}
			if mode == "SetDomainChangeSetWriterRange" {
				s2.SetDomainChangeSetWriterRange(disk, 2, b2Hash, 2, 2)
			} else {
				s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 2)
			}
			if s2.changeSet.journalMark == 0 || s2.changeSet.flushedJournalMark != 0 {
				t.Fatalf("capture init marks: journalMark=%d flushedJournalMark=%d, want (>0, 0)",
					s2.changeSet.journalMark, s2.changeSet.flushedJournalMark)
			}
			s2.SetTransactionVersionedValueReader(nil, 0)
			obj := s2.stateObjects[addr]
			if obj == nil {
				t.Fatal("expected live object after detach")
			}
			if obj.accountKVGeneration != 6 {
				t.Fatalf("post-detach gen=%d after %s, want 6 (durable 5 + 1)", obj.accountKVGeneration, mode)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			if gotGen, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || !okG || gotGen != 6 {
				t.Fatalf("committed KVGeneration=(%d,%v,%v), want (6,true)", gotGen, okG, err)
			}
		})
	}
}

// Round-15 R14-P2-01: Taking Copy() after collecting a pending synthetic-owner
// disappearance MUST resolve effective KVGeneration and synthetic occupancy in
// chronological layer order, restoring the underlying counter 0 (so unbound
// recreation selects gen 1, not 2) and omitting a disappearing gen-0 synthetic
// owner with no underlying counter completely.
func TestRound15_R14P201_PendingSyntheticDisappearanceOnCopyResolvesChronologicalCounter(t *testing.T) {
	t.Run("durable_counter_0_restored_after_synthetic_gen1_disappearance", func(t *testing.T) {
		addr := testAddr(0xc8)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.DeleteAccount(addr)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m1, 2); err != nil {
			t.Fatal(err)
		}

		// Delete last live KV, detach (evicts wrapper), independently collect disappearance (pending, no finish).
		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if _, err := s2.collectDomainChangesSince(m2, 3); err != nil {
			t.Fatal(err)
		}

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cg, ok := cp.copiedPublishedGens[addr]
		if !ok || !cg.hasGen || cg.gen != 0 || cg.hasSynthetic || cg.liveOwner {
			t.Fatalf("copy copiedPublishedGens=(%+v,%v), want {hasGen:true gen:0 hasSynthetic:false liveOwner:false}", cg, ok)
		}
		cp.CreateAccount(addr, corepb.AccountType_Contract)
		if obj := cp.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 1 {
			t.Fatalf("unbound recreation on copy got obj=%v, want gen 1 (not 2)", obj)
		}
	})

	t.Run("disappearing_gen0_synthetic_without_counter_omitted_from_copy", func(t *testing.T) {
		addr := testAddr(0xc9)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(testAddr(0xca), corepb.AccountType_Normal)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if err := s2.FlushDomainChangesSince(m1, 2); err != nil {
			t.Fatal(err)
		}

		m2 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		if _, err := s2.collectDomainChangesSince(m2, 3); err != nil {
			t.Fatal(err)
		}

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if cg, ok := cp.copiedPublishedGens[addr]; ok {
			t.Fatalf("disappearing gen-0 synthetic owner without counter must be omitted from copiedPublishedGens, got %+v", cg)
		}
		// Fresh gen-0 write-set creation must succeed without spurious serial fallback!
		cpWS, err := cp.Copy()
		if err != nil {
			t.Fatal(err)
		}
		freshAcc := types.NewAccount(addr, corepb.AccountType_Normal)
		freshAcc.SetBalance(42)
		freshCore, _ := freshAcc.MarshalStorageCoreV4(addr)
		freshEnv := appendStateAccountV2Fields(nil, StateAccountVersion, freshCore, EmptyKVRoot, 0, tcommon.Hash{})
		ws := TransactionWriteSet{
			{Kind: TransactionAccessAccount, Address: addr}: {Exists: true, Value: freshEnv},
		}
		if err := cpWS.ApplyTransactionWriteSet(ws, nil, nil); err != nil {
			t.Fatalf("fresh gen-0 ApplyTransactionWriteSet failed spuriously: %v", err)
		}
		cp.CreateAccount(addr, corepb.AccountType_Normal)
		if obj := cp.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 0 {
			t.Fatalf("unbound creation after gen-0 disappearance got obj=%v, want gen 0", obj)
		}
	})
}

// Round-15 R14-P2-02: Fresh capture on a Copy() MUST recognize inherited
// published synthetic owners consistently across journaling, empty-reader
// unbind, AND last-KV eviction disappearance (emitting E->updated on bound
// balance update and E->absent + KVGeneration revert + Q->absent on eviction).
func TestRound15_R14P202_FreshCaptureOnCopyRecognizesInheritedSyntheticOwner(t *testing.T) {
	t.Run("bound_empty_reader_balance_update_preserves_E", func(t *testing.T) {
		addr := testAddr(0xcb)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(testAddr(0xcc), corepb.AccountType_Normal)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		spy1 := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy1, m1, 2); err != nil {
			t.Fatal(err)
		}
		var synthEnv []byte
		for _, ch := range spy1.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
				synthEnv = bytes.Clone(ch.Next)
			}
		}
		if len(synthEnv) == 0 {
			t.Fatal("missing Tx1 synthetic envelope E")
		}

		// Copy + fresh capture -> bind empty reader -> AddBalance(1) -> detach -> collect!
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 3, 3)
		mCP := cp.DomainChangeJournalMark()
		cp.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
		cp.AddBalance(addr, 1)
		cp.SetTransactionVersionedValueReader(nil, 0)
		chCP, err := cp.collectDomainChangesSince(mCP, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc := false
		for _, ch := range chCP {
			if ch.Owner != addr {
				continue
			}
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest {
				t.Fatalf("unexpected KVLatest row on copied balance update: %+v", ch)
			}
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				sawAcc = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, synthEnv) || !ch.NextExists {
					t.Fatalf("copied AccountLatest prev=(%v eqE=%v) next=%v, want E->updated",
						ch.PrevExists, bytes.Equal(ch.Prev, synthEnv), ch.NextExists)
				}
			}
		}
		if !sawAcc {
			t.Fatal("copied fresh capture missing AccountLatest E->updated row")
		}
	})

	t.Run("last_kv_deletion_and_eviction_on_copy_emits_disappearance", func(t *testing.T) {
		addr := testAddr(0xcd)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.DeleteAccount(addr)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 1, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen1}}},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m1 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		spy1 := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy1, m1, 2); err != nil {
			t.Fatal(err)
		}
		var synthEnv []byte
		for _, ch := range spy1.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
				synthEnv = bytes.Clone(ch.Next)
			}
		}
		if len(synthEnv) == 0 {
			t.Fatal("missing Tx1 synthetic envelope E")
		}

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 3, 3)
		mCP := cp.DomainChangeJournalMark()
		cp.SetTransactionVersionedValueReader(liveReader, 3)
		if err := cp.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
			t.Fatal(err)
		}
		cp.SetTransactionVersionedValueReader(nil, 0)
		if cp.stateObjects[addr] != nil {
			t.Fatalf("expected evicted non-material wrapper on copy, got %+v", cp.stateObjects[addr])
		}
		spyCP := &spyDomainChangePublisher{}
		if err := cp.publishDomainChangesSince(spyCP, mCP, 3); err != nil {
			t.Fatal(err)
		}
		sawAccDel, sawGenRev, sawQDel := false, false, false
		for _, ch := range spyCP.changes {
			if ch.Owner != addr {
				continue
			}
			switch ch.FlatDomain {
			case rawdb.StateFlatDomainAccountLatest:
				sawAccDel = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, synthEnv) || ch.NextExists {
					t.Fatalf("copy disappearance AccountLatest prev=(%v eqE=%v) next=%v, want E->absent",
						ch.PrevExists, bytes.Equal(ch.Prev, synthEnv), ch.NextExists)
				}
			case rawdb.StateFlatDomainKVGeneration:
				sawGenRev = true
				if !ch.PrevExists || len(ch.Prev) != 8 || binary.BigEndian.Uint64(ch.Prev) != 1 ||
					!ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 0 {
					t.Fatalf("copy disappearance KVGeneration=(%x,%v)->(%x,%v), want 1->0", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
			case rawdb.StateFlatDomainKVLatest:
				if ch.Generation == 1 && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
					sawQDel = true
					if !ch.PrevExists || string(ch.Prev) != "W" || ch.NextExists {
						t.Fatalf("copy disappearance Q@1=(%q,%v)->(%q,%v), want W->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
					}
				}
			}
		}
		if !sawAccDel || !sawGenRev || !sawQDel {
			t.Fatalf("copy disappearance missing rows: acc=%v gen=%v q=%v", sawAccDel, sawGenRev, sawQDel)
		}
	})
}

// Round-15 R14-P2-03: Durable counter 0 (durable-absent) + live R1 exposing
// gen 3 (or gen 0) -> write optimized slot K (recording preimage) -> snapshot S
// -> DeleteAccount(addr) -> detach R1 (or direct rebind R1->R2->detach) ->
// RevertToSnapshot(S) -> Commit MUST keep BOTH committed storage row K AND
// buffered/flushed storage preimage for K at material generation 1 (never 0).
func TestRound15_R14P203_TerminalDeleteDetachRevertPreservesMaterialPreimageGeneration(t *testing.T) {
	for _, tc := range []struct {
		name         string
		r1Gen        uint64
		directRebind bool
	}{
		{name: "R1_gen3_detach", r1Gen: 3, directRebind: false},
		{name: "R1_gen0_detach", r1Gen: 0, directRebind: false},
		{name: "R1_gen3_rebind_R2_gen5_detach", r1Gen: 3, directRebind: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0xce)
			slotK := tcommon.Hash{31: 0x33}
			valV := tcommon.Hash{31: 0x77}
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
			t.Cleanup(func() { _ = db.Close() })

			meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0xab}, 32), Version: 1}
			metaProto, _ := proto.Marshal(meta)

			// Block 1: Create with optimized contract + Delete -> durable-absent with counter 0.
			s1, _ := New(tcommon.Hash{}, db)
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, meta)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotK)
			s1.DeleteAccount(addr)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envR1 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, tc.r1Gen, tcommon.Hash{})

			reader1 := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}:          {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envR1}}},
				{Kind: TransactionAccessContractMetadata, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}}},
			}

			s2, _ := New(r1, db)
			s2.SetTransactionVersionedValueReader(reader1, 2)
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK, valV[:]); err != nil {
				t.Fatal(err)
			}
			s2.RecordContractStoragePreimage(addr, optK, slotK)
			if len(s2.storagePreimages) == 0 {
				t.Fatal("expected optimized storage preimage recorded under R1")
			}

			snapS := s2.Snapshot()
			s2.DeleteAccount(addr)
			if tc.directRebind {
				envR2 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 5, tcommon.Hash{})
				reader2 := testTransactionVersionedReader{
					{Kind: TransactionAccessAccount, Address: addr}:          {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envR2}}},
					{Kind: TransactionAccessContractMetadata, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: metaProto}}},
				}
				s2.SetTransactionVersionedValueReader(reader2, 3)
			}
			s2.SetTransactionVersionedValueReader(nil, 0)

			// Revert S: restores material live object at generation 1!
			s2.RevertToSnapshot(snapS)
			obj := s2.stateObjects[addr]
			if obj == nil || obj.deleted || obj.accountKVGeneration != 1 {
				t.Fatalf("restored object=%+v, want live gen 1", obj)
			}
			foundGen1Preimage := false
			for _, rec := range s2.storagePreimages {
				if rec.Owner == addr && rec.RawSlot == slotK {
					if rec.Generation != 1 {
						t.Fatalf("buffered preimage Generation=%d, want 1", rec.Generation)
					}
					foundGen1Preimage = true
				}
			}
			if !foundGen1Preimage {
				t.Fatalf("missing gen-1 buffered preimage for slotK in %+v", s2.storagePreimages)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			// Verify committed physical storage row at gen 1 AND persisted preimage at gen 1!
			if rawVal, okRow, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.ContractStorage, optK); err != nil || !okRow || !bytes.Equal(rawVal, valV[:]) {
				t.Fatalf("committed storage row@gen1=(len=%d ok=%v err=%v), want valV", len(rawVal), okRow, err)
			}
			if preSlot, okPre, err := rawdb.ReadStateStoragePreimage(disk, addr, 1, optK); err != nil || !okPre || preSlot != slotK {
				t.Fatalf("committed preimage@gen1=(%s ok=%v err=%v), want %s", preSlot.Hex(), okPre, err, slotK.Hex())
			}
			if _, okPre0, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optK); err != nil || okPre0 {
				t.Fatalf("unexpected preimage leaked at gen 0: ok=%v err=%v", okPre0, err)
			}
		})
	}
}

// Round-15 R14-P2-04: Repeated discarded earlier-mark previews MUST stay
// isolated from the surviving collectedOverlay frame chain, never destroying
// surviving checkpoint Z or regressing ov.seq across either partial rollback or
// subsequent forward collections.
func TestRound15_R14P204_RepeatedEarlierThrowawayPreviewsPreserveCheckpointAndSeq(t *testing.T) {
	setup := func(t *testing.T) (*StateDB, ethdb.KeyValueStore, tcommon.Address, tcommon.Hash, tcommon.Hash, tcommon.Hash, int, int, int) {
		t.Helper()
		addr := testAddr(0xcf)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		mSeed := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s1.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("BASE")); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(mSeed, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 10)
		pub := defaultStateDomainChangeRunner(disk)

		// Step 1: Genuinely flush Y at Seq 1.
		m0 := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("Y")); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}

		// Step 2: Independently collect and publish Z at Seq 2.
		mZStart := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("Z")); err != nil {
			t.Fatal(err)
		}
		chZ, err := s2.collectDomainChangesSince(mZStart, 3)
		if err != nil {
			t.Fatal(err)
		}
		if len(chZ) != 1 || chZ[0].Seq != 2 || string(chZ[0].Prev) != "Y" || string(chZ[0].Next) != "Z" {
			t.Fatalf("chZ=%+v, want 1 row Y->Z at Seq 2", chZ)
		}
		if err := pub.PublishStateDomainChanges(chZ); err != nil {
			t.Fatal(err)
		}

		// Step 3: Snapshot S immediately after Z.
		snapS := s2.Snapshot()
		mAfterZ := s2.DomainChangeJournalMark()

		// Step 4: Write W and request discarded preview 1 starting at m0 (< mZStart).
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m0, 4); err != nil {
			t.Fatal(err)
		}
		// Step 5: Write U and request discarded preview 2 from m0!
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("U")); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(m0, 5); err != nil {
			t.Fatal(err)
		}
		return s2, disk, addr, r1, b1Hash, b2Hash, snapS, mAfterZ, m0
	}

	t.Run("partial_rollback_preserves_Z_and_seq_3", func(t *testing.T) {
		s2, disk, addr, r1, b1Hash, b2Hash, snapS, mAfterZ, _ := setup(t)
		s2.RevertToSnapshot(snapS)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, mAfterZ, 6); err != nil {
			t.Fatal(err)
		}
		if len(spy.changes) != 1 {
			t.Fatalf("final flush len=%d, want 1", len(spy.changes))
		}
		ch := spy.changes[0]
		if ch.Seq != 3 || !ch.PrevExists || string(ch.Prev) != "Z" || !ch.NextExists || string(ch.Next) != "V" {
			t.Fatalf("final flush=(seq=%d prev=%q/%v next=%q/%v), want seq=3 Z->V",
				ch.Seq, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 10})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		if vAt3, ok3, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.AccountResourceAux, []byte("K"), 3, 10); err != nil || !ok3 || string(vAt3) != "Z" {
			t.Fatalf("AsOf(tx=3)=(%q,%v,%v), want Z", vAt3, ok3, err)
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 10},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})

	t.Run("forward_collection_after_earlier_preview_preserves_seq", func(t *testing.T) {
		s2, _, addr, _, _, _, _, mAfterZ, _ := setup(t)
		if s2.changeSet.collectedOverlay == nil || s2.changeSet.collectedOverlay.seq != 2 || s2.changeSet.collectedOverlay.validAtMark != mAfterZ {
			t.Fatalf("earlier preview corrupted collectedOverlay: %+v (want seq=2 validAtMark=%d)", s2.changeSet.collectedOverlay, mAfterZ)
		}
		chFwd, err := s2.collectDomainChangesSince(mAfterZ, 6)
		if err != nil {
			t.Fatal(err)
		}
		if len(chFwd) != 1 {
			t.Fatalf("forward collection len=%d, want 1", len(chFwd))
		}
		if chFwd[0].Owner != addr || chFwd[0].Seq != 3 || string(chFwd[0].Prev) != "Z" || string(chFwd[0].Next) != "U" {
			t.Fatalf("forward collection=(seq=%d prev=%q next=%q), want seq=3 Z->U", chFwd[0].Seq, chFwd[0].Prev, chFwd[0].Next)
		}
	})
}

// Round-15 R14-P2-05: DomainChangeStage.FlushOrdinal MUST reject a mark m1
// strictly inside an unaccepted pending preview [m0, m2) (with distinct owners
// A in [m0, m1) and B in [m1, m2)) so A is never silently dropped.
func TestRound15_R14P205_StageRejectsPartialPrefixSkipOfPendingPreviewWithDistinctOwners(t *testing.T) {
	addrA := testAddr(0xd1)
	addrB := testAddr(0xd2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	mSeed := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 200)
	if err := s1.FlushDomainChangesSince(mSeed, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
	})
	if err != nil {
		t.Fatal(err)
	}

	m0 := stage.JournalMark()
	s2.AddBalance(addrA, 10)
	m1 := stage.JournalMark()
	s2.AddBalance(addrB, 20)
	m2 := stage.JournalMark()
	if !(m0 < m1 && m1 < m2) {
		t.Fatalf("expected strict marks m0 < m1 < m2, got %d, %d, %d", m0, m1, m2)
	}
	// Preview [m0, m2).
	chPrev, err := s2.collectDomainChangesSince(m0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(chPrev) != 2 {
		t.Fatalf("preview len=%d, want 2 (A and B)", len(chPrev))
	}
	// Attempting FlushOrdinal(m1, 0) strictly inside [m0, m2) MUST fail closed!
	if err := stage.FlushOrdinal(m1, 0); err == nil {
		t.Fatal("expected FlushOrdinal(m1) skipping [m0,m1) prefix of pending preview [m0,m2) to fail closed")
	}
	if s2.changeSet.journalMark != m0 || len(stage.pending) != 0 {
		t.Fatalf("rejected FlushOrdinal mutated capture state: journalMark=%d pending=%d (want %d, 0)",
			s2.changeSet.journalMark, len(stage.pending), m0)
	}
	// FlushFinal from m0 publishes BOTH A and B contiguously!
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if s2.changeSet.seq != 2 {
		t.Fatalf("expected contiguous final seq 2 covering A and B, got %d", s2.changeSet.seq)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-15 R14-P2-06: Discarding a synthetic-owner preview before AddBalance,
// SetCode, or AddAllowanceFinalReward and then calling FlushFinal from m0 MUST
// emit AccountLatest: absent -> updated (never fabricating synthetic envelope E
// as Prev, which would create a nonexistent account on unwind), while an
// accepted/promoted synthetic prefix still emits E -> updated.
func TestRound15_R14P206_DiscardedSyntheticPreviewDoesNotFabricateAccountBeforeImage(t *testing.T) {
	for _, mutKind := range []string{"AddBalance", "SetCode", "AddAllowanceFinalReward"} {
		t.Run(mutKind, func(t *testing.T) {
			addr := testAddr(0xd3)
			other := testAddr(0xd4)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, _ := New(tcommon.Hash{}, db)
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(other, corepb.AccountType_Normal)
			if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
				t.Fatal(err)
			}
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			acc := types.NewAccount(addr, corepb.AccountType_Contract)
			coreBytes, _ := acc.MarshalStorageCoreV4(addr)
			envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
			liveReader := testTransactionVersionedReader{
				{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
			}

			s2, _ := New(r1, db)
			stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
				BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 3,
			})
			if err != nil {
				t.Fatal(err)
			}
			m0 := stage.JournalMark()

			// Materialize synthetic gen-0 owner via KV-only write under live reader, detach.
			s2.SetTransactionVersionedValueReader(liveReader, 2)
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
				t.Fatal(err)
			}
			s2.SetTransactionVersionedValueReader(nil, 0)

			// Preview and DISCARD rows.
			if _, err := s2.collectDomainChangesSince(m0, 2); err != nil {
				t.Fatal(err)
			}

			// Mutate account explicitly after discarded preview!
			switch mutKind {
			case "AddBalance":
				s2.AddBalance(addr, 1)
			case "SetCode":
				s2.SetCode(addr, []byte{0x60, 0x00, 0x00})
			case "AddAllowanceFinalReward":
				s2.AddAllowanceFinalReward(addr, 7)
			}

			// CollectFinal / FlushFinal from m0 discards preview and MUST emit absent->updated!
			spy := &spyDomainChangePublisher{}
			stage.publisher = spy
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			sawAcc := false
			for _, ch := range spy.changes {
				if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
					sawAcc = true
					if ch.PrevExists || !ch.NextExists {
						t.Fatalf("%s emitted AccountLatest prev=%v next=%v, want absent->updated", mutKind, ch.PrevExists, ch.NextExists)
					}
				}
			}
			if !sawAcc {
				t.Fatalf("%s missing AccountLatest row", mutKind)
			}
			if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
				t.Fatal(err)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 3})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 3},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
			if _, okAcc, err := rawdb.ReadStateAccountLatest(disk, addr); err != nil || okAcc {
				t.Fatalf("post-unwind addr=(ok=%v,err=%v), want absent (unwind must not fabricate synthetic E)", okAcc, err)
			}
		})
	}

	t.Run("accepted_synthetic_prefix_before_AddBalance_preserves_E_to_updated", func(t *testing.T) {
		addr := testAddr(0xdd)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(testAddr(0xde), corepb.AccountType_Normal)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		acc := types.NewAccount(addr, corepb.AccountType_Contract)
		coreBytes, _ := acc.MarshalStorageCoreV4(addr)
		envGen0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreBytes, EmptyKVRoot, 0, tcommon.Hash{})
		liveReader := testTransactionVersionedReader{
			{Kind: TransactionAccessAccount, Address: addr}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envGen0}}},
		}

		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 3)
		m0 := s2.DomainChangeJournalMark()
		s2.SetTransactionVersionedValueReader(liveReader, 2)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
			t.Fatal(err)
		}
		s2.SetTransactionVersionedValueReader(nil, 0)
		ch1, err := s2.collectDomainChangesSince(m0, 2)
		if err != nil {
			t.Fatal(err)
		}
		var synthEnv []byte
		for _, ch := range ch1 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.NextExists {
				synthEnv = bytes.Clone(ch.Next)
			}
		}
		if len(synthEnv) == 0 {
			t.Fatal("missing Tx1 synthetic envelope E")
		}
		// Advance forward to m1 (promoting Tx1 synthetic E into collectedOverlay!) and mutate balance.
		m1 := s2.DomainChangeJournalMark()
		s2.AddBalance(addr, 1)
		ch2, err := s2.collectDomainChangesSince(m1, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawAcc := false
		for _, ch := range ch2 {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				sawAcc = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, synthEnv) || !ch.NextExists {
					t.Fatalf("promoted Tx2 AccountLatest prev=(%v eqE=%v) next=%v, want E->updated",
						ch.PrevExists, bytes.Equal(ch.Prev, synthEnv), ch.NextExists)
				}
			}
		}
		if !sawAcc {
			t.Fatal("promoted Tx2 missing AccountLatest E->updated row")
		}
	})
}

// Round-15 R14-P2-07: If synthetic owner A is examined while still material in
// preview 1 and then re-dirtied (last KV deleted + evicted) BEFORE preview 1 is
// promoted, promoting preview 1 MUST NOT retire A's newer dirty revision, so
// the next collection emits A's AccountLatest and KVLatest disappearances.
func TestRound15_R14P207_OverlayPromotionRetainsReDirtiedSyntheticCandidate(t *testing.T) {
	addrA := testAddr(0xd5)
	addrB := testAddr(0xd6)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 10)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	accA := types.NewAccount(addrA, corepb.AccountType_Contract)
	coreA, _ := accA.MarshalStorageCoreV4(addrA)
	envA0 := appendStateAccountV2Fields(nil, StateAccountVersion, coreA, EmptyKVRoot, 0, tcommon.Hash{})
	liveA := testTransactionVersionedReader{
		{Kind: TransactionAccessAccount, Address: addrA}: {{txIndex: 1, value: TransactionWriteValue{Exists: true, Value: envA0}}},
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
	pub := defaultStateDomainChangeRunner(disk)

	// Step 1: Genuinely publish synthetic owner A with sole KV Q=W.
	mTx1 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveA, 2)
	if err := s2.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("Q"), []byte("W")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	if err := s2.FlushDomainChangesSince(mTx1, 2); err != nil {
		t.Fatal(err)
	}

	// Step 2: Bind empty reader, hydrate A, detach (marks A dirty rev 1 while still material).
	s2.SetTransactionVersionedValueReader(testTransactionVersionedReader{}, 3)
	_ = s2.AccountExists(addrA)
	s2.SetTransactionVersionedValueReader(nil, 0)
	rev1, okRev1 := s2.changeSet.dirtySyntheticOwners[addrA]
	if !okRev1 || rev1 == 0 {
		t.Fatalf("expected addrA marked dirty after hydrate+detach, got rev=%d ok=%v", rev1, okRev1)
	}

	// Step 3: Mutate unrelated B and independently collect (records A at rev1 in pendingProcessedDirtySynth).
	mTx2 := s2.DomainChangeJournalMark()
	s2.AddBalance(addrB, 5)
	chB, err := s2.collectDomainChangesSince(mTx2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.PublishStateDomainChanges(chB); err != nil {
		t.Fatal(err)
	}

	// Step 4: BEFORE promotion, bind live reader, delete A's last Q, detach -> re-dirties A (rev2 > rev1) and evicts wrapper!
	mTx3 := s2.DomainChangeJournalMark()
	s2.SetTransactionVersionedValueReader(liveA, 4)
	if err := s2.DeleteAccountKV(addrA, kvdomains.AccountResourceAux, []byte("Q")); err != nil {
		t.Fatal(err)
	}
	s2.SetTransactionVersionedValueReader(nil, 0)
	if s2.stateObjects[addrA] != nil {
		t.Fatalf("expected evicted A wrapper, got %+v", s2.stateObjects[addrA])
	}
	rev2, okRev2 := s2.changeSet.dirtySyntheticOwners[addrA]
	if !okRev2 || rev2 <= rev1 {
		t.Fatalf("expected strictly newer dirty rev for A: rev1=%d rev2=%d ok=%v", rev1, rev2, okRev2)
	}

	// Step 5: Collect next interval (promotes Step 3 without retiring A's rev2!) -> MUST emit A's account AND Q disappearances!
	chA, err := s2.collectDomainChangesSince(mTx3, 4)
	if err != nil {
		t.Fatal(err)
	}
	sawAccDel, sawQDel := false, false
	for _, ch := range chA {
		if ch.Owner != addrA {
			continue
		}
		if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.PrevExists && !ch.NextExists {
			sawAccDel = true
		}
		if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Generation == 0 && ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
			if ch.PrevExists && string(ch.Prev) == "W" && !ch.NextExists {
				sawQDel = true
			}
		}
	}
	if !sawAccDel || !sawQDel {
		t.Fatalf("re-dirtied synthetic disappearance lost on promotion: sawAccDel=%v sawQDel=%v changes=%+v", sawAccDel, sawQDel, chA)
	}
	if err := pub.PublishStateDomainChanges(chA); err != nil {
		t.Fatal(err)
	}
	s2.finishDomainChangeFlush()

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
		t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
	}
}

// Round-15 R14-P2-08: Reverting a snapshot taken BEFORE DomainChangeStage.FlushOrdinal
// MUST clamp journalMark/flushedJournalMark and fail closed on FlushFinal,
// CollectFinal, and FlushOrdinal until capture/stage is reconstructed (and the
// old stage remains invalidated even after a new stage is constructed), while
// reverting an unaccepted preview without FlushOrdinal does NOT invalidate stage.
func TestRound15_R14P208_SnapshotRollbackAcrossStagedAcceptanceFailsClosed(t *testing.T) {
	addrA := testAddr(0xd7)
	addrB := testAddr(0xd8)
	addrC := testAddr(0xd9)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	mSeed := s1.DomainChangeJournalMark()
	for _, a := range []tcommon.Address{addrA, addrB, addrC} {
		s1.CreateAccount(a, corepb.AccountType_Normal)
		s1.AddBalance(a, 100)
	}
	if err := s1.FlushDomainChangesSince(mSeed, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Stage A, take snapshot S.
	m0 := stage.JournalMark()
	s2.AddBalance(addrA, 10)
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	mAfterA := stage.JournalMark()
	snapS := s2.Snapshot()

	// Control: reverting an UNACCEPTED preview does NOT invalidate stage!
	s2.AddBalance(addrB, 5)
	if _, err := s2.collectDomainChangesSince(mAfterA, 3); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snapS)
	if s2.changeSet.revertedPastAccepted {
		t.Fatal("reverting an unaccepted preview must not latch revertedPastAccepted")
	}
	snapS2 := s2.Snapshot()

	// Now mutate B, request earlier throwaway preview, and accept B via FlushOrdinal!
	s2.AddBalance(addrB, 20)
	if _, err := s2.collectDomainChangesSince(m0, 3); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushOrdinal(mAfterA, 1); err != nil {
		t.Fatal(err)
	}

	// Revert S2 across accepted FlushOrdinal!
	s2.RevertToSnapshot(snapS2)
	if !s2.changeSet.revertedPastAccepted || s2.changeSet.journalMark != mAfterA {
		t.Fatalf("expected revertedPastAccepted=true and clamped journalMark=%d, got (%v, %d)",
			mAfterA, s2.changeSet.revertedPastAccepted, s2.changeSet.journalMark)
	}

	// Mutate C (restoring journal length to pre-revert length) -> stage MUST fail closed!
	s2.AddBalance(addrC, 30)
	if err := stage.FlushFinal(); err == nil {
		t.Fatal("expected FlushFinal after rollback across accepted FlushOrdinal to fail closed")
	}
	if _, _, _, _, err := stage.CollectFinal(); err == nil {
		t.Fatal("expected CollectFinal after rollback across accepted FlushOrdinal to fail closed")
	}
	if err := stage.FlushOrdinal(mAfterA, 2); err == nil {
		t.Fatal("expected FlushOrdinal after rollback across accepted FlushOrdinal to fail closed")
	}

	// Reconstructing a fresh stage resets capture cleanly while keeping old stage permanently invalidated.
	newStage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err == nil {
		t.Fatal("old stage must remain invalidated after capture reconstruction")
	}
	if err := newStage.FlushFinal(); err != nil {
		t.Fatalf("reconstructed stage FlushFinal failed: %v", err)
	}
}

// Round-15 R14-P3-01 & R14-P3-02: Repeatedly previewing 2 entries back after N
// consecutive single-entry independent collections MUST do strictly O(N) total
// journal scans, O(N) rewound frames, and O(N) rewound map entries (never
// O(N^2) full-overlay cloning), and markFlushedSyntheticOwnerDirty MUST count
// each actual map probe (including overlay miss + syntheticOwnersDel probe).
func TestRound15_R14P301_RepeatedShortEarlierPreviewsAreLinearAndProbeCountersExact(t *testing.T) {
	const nSteps = 120
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	addrs := make([]tcommon.Address, nSteps)
	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	mSeed := s1.DomainChangeJournalMark()
	for i := 0; i < nSteps; i++ {
		var a tcommon.Address
		a[0] = 0x41
		a[18] = 0xda
		a[19] = byte(i >> 8)
		a[20] = byte(i + 1)
		addrs[i] = a
		s1.CreateAccount(a, corepb.AccountType_Contract)
	}
	if err := s1.FlushDomainChangesSince(mSeed, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2+nSteps*2))

	// N consecutive single-entry independent collections populating N distinct KV keys.
	for i, a := range addrs {
		mStep := s2.DomainChangeJournalMark()
		if err := s2.SetAccountKV(a, kvdomains.AccountResourceAux, []byte("K"), []byte(fmt.Sprintf("v-%03d", i))); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.collectDomainChangesSince(mStep, uint64(2+i)); err != nil {
			t.Fatal(err)
		}
	}
	endMark := s2.DomainChangeJournalMark()
	previewMark := endMark - 2

	s2.changeSet.journalScanEntries = 0
	s2.changeSet.overlayTempRewindFrames = 0
	s2.changeSet.overlayTempRewindEntries = 0

	for i := 0; i < nSteps; i++ {
		ch, err := s2.collectDomainChangesSince(previewMark, uint64(2+nSteps+i))
		if err != nil {
			t.Fatal(err)
		}
		if len(ch) != 2 {
			t.Fatalf("preview %d len=%d, want 2", i, len(ch))
		}
	}
	// Exact linear O(N) work across all N repeated 2-entry earlier previews!
	if s2.changeSet.journalScanEntries != uint64(2*nSteps) {
		t.Fatalf("journalScanEntries=%d, want exact %d", s2.changeSet.journalScanEntries, 2*nSteps)
	}
	if s2.changeSet.overlayTempRewindFrames != uint64(2*nSteps) {
		t.Fatalf("overlayTempRewindFrames=%d, want exact %d (O(N), not O(N^2))", s2.changeSet.overlayTempRewindFrames, 2*nSteps)
	}
	if s2.changeSet.overlayTempRewindEntries != uint64(2*nSteps) {
		t.Fatalf("overlayTempRewindEntries=%d, want exact %d (O(N), not O(N^2))", s2.changeSet.overlayTempRewindEntries, 2*nSteps)
	}
	if curOv := s2.changeSet.collectedOverlay; curOv == nil || len(curOv.frames) != nSteps || curOv.validAtMark != endMark || curOv.seq != uint64(nSteps) {
		t.Fatalf("collectedOverlay damaged after N earlier previews: %+v (want %d frames, validAtMark=%d, seq=%d)",
			curOv, nSteps, endMark, nSteps)
	}
	// Verify restoreTempRewoundOverlay restored tail overlay maps bit-for-bit by
	// mutating the last key and collecting forward from endMark.
	lastAddr := addrs[nSteps-1]
	if err := s2.SetAccountKV(lastAddr, kvdomains.AccountResourceAux, []byte("K"), []byte("v-final")); err != nil {
		t.Fatal(err)
	}
	chAfter, err := s2.collectDomainChangesSince(endMark, uint64(2+nSteps*2))
	if err != nil {
		t.Fatal(err)
	}
	if len(chAfter) != 1 {
		t.Fatalf("post-preview forward collection len=%d, want 1", len(chAfter))
	}
	wantPrev := fmt.Sprintf("v-%03d", nSteps-1)
	if chAfter[0].Seq != uint64(nSteps+1) || !chAfter[0].PrevExists || string(chAfter[0].Prev) != wantPrev || !chAfter[0].NextExists || string(chAfter[0].Next) != "v-final" {
		t.Fatalf("post-preview forward row=(seq=%d prev=%q/%v next=%q/%v), want seq=%d %q->v-final",
			chAfter[0].Seq, chAfter[0].Prev, chAfter[0].PrevExists, chAfter[0].Next, chAfter[0].NextExists, nSteps+1, wantPrev)
	}

	// R14-P3-02 probe-counter verification: overlay miss + syntheticOwnersDel probe
	// MUST perform and count TWO distinct map probes (not one).
	probeA := testAddr(0xdb)
	probeB := testAddr(0xdc)
	s2.changeSet.hasPendingCollected = false
	s2.changeSet.collectedOverlay.syntheticOwners = map[tcommon.Address]flushedSyntheticOwnerState{
		probeA: {gen: 0},
	}
	s2.changeSet.collectedOverlay.syntheticOwnersDel = map[tcommon.Address]struct{}{
		probeB: {},
	}
	s2.changeSet.synthDirtyLookupVisits = 0
	s2.markFlushedSyntheticOwnerDirty(probeB)
	if s2.changeSet.synthDirtyLookupVisits != 2 {
		t.Fatalf("overlay miss + syntheticOwnersDel hit counted %d probes, want 2", s2.changeSet.synthDirtyLookupVisits)
	}
}
