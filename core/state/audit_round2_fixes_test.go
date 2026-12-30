package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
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
// cross-tx replacements.
func TestStorageOverlayClearPreservesTxHistory(t *testing.T) {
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
	if err := s2.WriteLegacyTVMStorageRow(addr, rowDel, tcommon.Hash{}, nil); err != nil {
		t.Fatal(err)
	}
	if err := s2.WriteLegacyTVMStorageRow(addr, rowRep, vC, nil); err != nil {
		t.Fatal(err)
	}
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, rowNoop[:], vA[:]); err != nil {
		t.Fatal(err)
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
// FinalizeTransaction().
func TestSetStateZeroOverDirtyPhysicalRowPreservesZeroExistence(t *testing.T) {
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

	s.SetState(addr, slot, tcommon.Hash{})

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

// Round-3 R2-10 & R2-11 (STATE-04/05/07):
// - ResetAccountKV and V0->V1->V0 metadata transitions invalidate reused TVMStorage cache.
func TestTVMStorageDirtyReadAndResetV0V1V0Invalidation(t *testing.T) {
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

	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if got, exists, _, err := store.Read(s, addr, slot); err != nil || !exists || got != vA {
		t.Fatalf("dirty Read=(%x,%v,%v), want (%x,true,nil)", got, exists, err, vA)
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

// Round-4 P2-03, P2-04 (STATE-05/14):
// - ReplaceContractStorageForOverride(optimize=true) followed by SetState(K, B) returns B in GetStateStrict.
// - SetContract(nil) -> Snapshot -> SetAccountKV(ContractMetadata, N) -> Revert -> Commit deletes ABI.
func TestOverrideSetStateGenericMetaRevert(t *testing.T) {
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
		if toW, hits := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit before db2 write, got toW=%d hits=%d", len(toW), hits)
		}

		// db2 prepares & writes slotB, CLOSES before recordFlushed, then completes recordFlushed!
		toW2, hits2, coord2, seq2 := db2.storagePreimages.prepareFlush([]StoragePreimageRecord{recB}, true)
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
		if toW, _ := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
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
		toW, hits := db.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true)
		if len(toW) != 0 || hits != 1 {
			t.Fatalf("expected active dedup hit on second flush, got toWrite=%d hits=%d", len(toW), hits)
		}
	})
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

		toW1, hits1, coord1, seq1 := db1.storagePreimages.prepareFlush([]StoragePreimageRecord{recA}, true)
		toW2, hits2, coord2, seq2 := db2.storagePreimages.prepareFlush([]StoragePreimageRecord{recB}, true)

		// Exact adversarial interleaving: D1 begin -> D2 begin -> D2 writes B ->
		// D1 writes A (disk now holds A) -> D1 finishes recordFlushed -> D2 finishes recordFlushed!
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
		if toWCheck, _ := db2.storagePreimages.previewFlush([]StoragePreimageRecord{recB}, true); len(toWCheck) != 1 {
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
		if toW, _ := lateDB.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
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
		if toW, hits := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit before detached flush, got toW=%d hits=%d", len(toW), hits)
		}

		// Detached closed cache flushes colliding slotB -> MUST resolve live coordinator & evict db1!
		if err := detachedCache.flushRecords(disk, []StoragePreimageRecord{recB}, true); err != nil {
			t.Fatal(err)
		}
		if toW, _ := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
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
		if toW, hits := db.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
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
		if toW, hits := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 0 || hits != 1 {
			t.Fatalf("expected db1 cache hit for slotA before Fold, got toW=%d hits=%d", len(toW), hits)
		}

		// Fold captured commit directly onto disk -> writes slotB AND evicts db1's cache!
		if _, err := captured.Fold(disk); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKey[:]); err != nil || !ok || got != slotB {
			t.Fatalf("disk preimage after CapturedCommit.Fold=(%x,%v,%v), want slotB", got, ok, err)
		}
		if toW, _ := db1.storagePreimages.previewFlush([]StoragePreimageRecord{recA}, true); len(toW) != 1 {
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
		if toW, hits := db.storagePreimages.previewFlush([]StoragePreimageRecord{rec}, true); len(toW) != 0 || hits != 1 {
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
		if _, stillDirty := obj.dirtyStorage[sampleCleared]; stillDirty {
			t.Fatal("expected cleared legacy logical slot removed from obj.dirtyStorage")
		}
		if _, stillCached := obj.storage[sampleCleared]; stillCached {
			t.Fatal("expected cleared legacy logical slot removed from obj.storage")
		}
		sampleLeg := LegacyStorageRowKey(addr, sampleCleared, meta)
		if gotLeg, okLeg, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, sampleLeg[:]); err != nil || okLeg {
			t.Fatalf("cleared legacy physical row=(%x,%v,%v), want absent", gotLeg, okLeg, err)
		}
		sampleOpt := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, sampleCleared)
		if gotOpt, okOpt, err := s2.GetAccountKV(addr, kvdomains.ContractStorage, sampleOpt); err != nil || !okOpt || !bytes.Equal(gotOpt, tcommon.Hash{31: 0xee}.Bytes()) {
			t.Fatalf("cleared slot opt row=(%x,%v,%v), want 0xee", gotOpt, okOpt, err)
		}
		if got := s2.GetState(addr, sampleCleared); got != (tcommon.Hash{31: 0xee}) {
			t.Fatalf("logical GetState after 48B opt override=%x, want 0xee", got)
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
func TestRound12_R11P206_FailedDurableAccountReadFailsClosed(t *testing.T) {
	addr := testAddr(0xe2)
	injectedErr := errors.New("injected durable AccountLatest read failure")
	accKey := rawdb.StateAccountLatestCommitmentKey(addr)

	baseDisk := ethrawdb.NewMemoryDatabase()
	var armed atomic.Bool
	faultDisk := &failOnKeyGetDB{Database: baseDisk, failKey: accKey, armed: &armed, err: injectedErr}
	db := NewDatabase(faultDisk)
	t.Cleanup(func() { _ = db.Close() })

	s, _ := New(tcommon.Hash{}, db)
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
		wrongEnv := appendStateAccountV3Fields(nil, StateAccountVersion, wrongCore, EmptyKVRoot, 0, tcommon.Hash{})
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

}

// Round-12 R11-P3-02: Deterministic linear O(N) work verification across all
// three former quadratic paths:
//   - (a) N copied pending resets each with a buffered preimage -> single O(N) preimage pass on detach
//   - (b) N owners staged then all reset within one collection -> single O(N) discardFilterVisits pass
//   - (c) 1 completed flush followed by N independently marked collections -> exact O(1)-per-step shadow overlay
func TestRound12_R11P302_LinearUnbindPreimageBatchDiscardAndIndependentCollections(t *testing.T) {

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

// ============================================================================
// Round-14 Discriminating Regressions (R13-P1-01..04, R13-P2-01..07, R13-P3-01)
// ============================================================================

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

	// R15-P2-04 / R15-P3-04: Implicit BeginDomainChangeStage with surviving
	// journal entries MUST fail closed; explicit BeginDomainChangeStageFromMark(..., 0)
	// reconstructs capture cleanly from mark 0, keeps the old stage permanently
	// invalidated, publishes exact surviving A and new C (omitting reverted B)
	// with contiguous Seq, and passes Commit + MuHash rebuild + unwind!
	if _, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	}); err == nil {
		t.Fatal("expected implicit BeginDomainChangeStage with surviving journal entries after rollback past accepted mark to fail closed")
	}
	newStage, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err == nil {
		t.Fatal("old stage must remain invalidated after capture reconstruction")
	}
	spyRecon := &spyDomainChangePublisher{}
	newStage.publisher = spyRecon
	if err := newStage.FlushFinal(); err != nil {
		t.Fatalf("reconstructed stage FlushFinal failed: %v", err)
	}
	sawA, sawB, sawC := false, false, false
	if len(spyRecon.changes) != 2 {
		t.Fatalf("reconstructed FlushFinal emitted %d rows, want exact 2 (A and C): %+v", len(spyRecon.changes), spyRecon.changes)
	}
	for idx, ch := range spyRecon.changes {
		if ch.Seq != uint64(idx+1) {
			t.Fatalf("reconstructed row %d seq=%d, want contiguous %d", idx, ch.Seq, idx+1)
		}
		if ch.FlatDomain != rawdb.StateFlatDomainAccountLatest || !ch.PrevExists || !ch.NextExists {
			t.Fatalf("reconstructed row %d unexpected domain/existence: %+v", idx, ch)
		}
		var prevSA, nextSA StateAccountV3
		if err := decodeStateAccountV3Into(ch.Prev, &prevSA); err != nil {
			t.Fatal(err)
		}
		if err := decodeStateAccountV3Into(ch.Next, &nextSA); err != nil {
			t.Fatal(err)
		}
		prevAcc, err := types.UnmarshalAccountStorageCoreV4(prevSA.AccountProto, ch.Owner)
		if err != nil {
			t.Fatal(err)
		}
		nextAcc, err := types.UnmarshalAccountStorageCoreV4(nextSA.AccountProto, ch.Owner)
		if err != nil {
			t.Fatal(err)
		}
		switch ch.Owner {
		case addrA:
			sawA = true
			if prevAcc.Balance() != 100 || nextAcc.Balance() != 110 {
				t.Fatalf("reconstructed A balance=%d->%d, want 100->110", prevAcc.Balance(), nextAcc.Balance())
			}
		case addrB:
			sawB = true
		case addrC:
			sawC = true
			if prevAcc.Balance() != 100 || nextAcc.Balance() != 130 {
				t.Fatalf("reconstructed C balance=%d->%d, want 100->130", prevAcc.Balance(), nextAcc.Balance())
			}
		default:
			t.Fatalf("reconstructed unexpected owner %s", ch.Owner.Hex())
		}
	}
	if !sawA || sawB || !sawC {
		t.Fatalf("reconstructed owners sawA=%v sawB=%v sawC=%v, want (true,false,true)", sawA, sawB, sawC)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spyRecon.changes); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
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

	// R14-P3-02 / R15-P3-04 probe-counter verification: recheck collectedOverlay
	// immediately before installing probe fixtures; overlay miss + syntheticOwnersDel
	// probe MUST perform and count TWO distinct map probes (not one).
	if s2.changeSet.collectedOverlay == nil {
		t.Fatal("collectedOverlay unexpectedly nil before probe-counter fixture")
	}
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

// Round-16 R15-P2-03: After previewing [m0, m2) (covering A and B) and then
// issuing a narrowed suffix preview [m1, m2) (covering only B), stage.FlushOrdinal(m1, 0)
// MUST still fail closed so A cannot be silently dropped, while stage.FlushFinal()
// publishes both A and B cleanly.
func TestRound16_R15P203_NarrowedSuffixPreviewCannotBypassPartialPrefixRejection(t *testing.T) {
	addrA := testAddr(0xf3)
	addrB := testAddr(0xf4)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	mSeed := s1.DomainChangeJournalMark()
	for _, a := range []tcommon.Address{addrA, addrB} {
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
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}

	m0 := stage.JournalMark()
	s2.AddBalance(addrA, 10)
	m1 := stage.JournalMark()
	s2.AddBalance(addrB, 20)

	// Preview [m0, m2) covering both A and B.
	chFull, err := s2.collectDomainChangesSince(m0, 2)
	if err != nil {
		t.Fatal(err)
	}
	if len(chFull) != 2 {
		t.Fatalf("full preview len=%d, want 2", len(chFull))
	}

	// Narrowed suffix preview [m1, m2) covering only B without any further mutation.
	chSuffix, err := s2.collectDomainChangesSince(m1, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(chSuffix) != 1 || chSuffix[0].Owner != addrB {
		t.Fatalf("suffix preview=%+v, want single addrB row", chSuffix)
	}

	// FlushOrdinal(m1, 0) MUST still fail closed instead of dropping A!
	if err := stage.FlushOrdinal(m1, 0); err == nil {
		t.Fatal("narrowed suffix preview bypassed partial-prefix rejection on FlushOrdinal(m1, 0)")
	}

	// FlushFinal from m0 MUST succeed and publish BOTH A and B with contiguous Seq 1, 2.
	spy := &spyDomainChangePublisher{}
	stage.publisher = spy
	if err := stage.FlushFinal(); err != nil {
		t.Fatalf("FlushFinal failed: %v", err)
	}
	if len(spy.changes) != 2 {
		t.Fatalf("FlushFinal emitted %d rows, want 2 (A and B): %+v", len(spy.changes), spy.changes)
	}
	sawA, sawB := false, false
	for idx, ch := range spy.changes {
		if ch.Seq != uint64(idx+1) {
			t.Fatalf("row %d seq=%d, want %d", idx, ch.Seq, idx+1)
		}
		if ch.Owner == addrA {
			sawA = true
		}
		if ch.Owner == addrB {
			sawB = true
		}
	}
	if !sawA || !sawB {
		t.Fatalf("FlushFinal missing owners: sawA=%v sawB=%v", sawA, sawB)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
		t.Fatal(err)
	}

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
}

// Round-16 R15-P2-04: Snapshot rollback across an accepted flush MUST fail
// closed on stage methods, direct FlushPendingDomainChanges, direct
// FlushDomainChangesSince, CommitWithStatsOptions, and implicit
// BeginDomainChangeStage with surviving journal entries; explicit
// BeginDomainChangeStageFromMark(..., 0) recaptures Q: X->Y cleanly.
func TestRound16_R15P204_RollbackInvalidationBlocksDirectFlushCommitAndImplicitStage(t *testing.T) {
	addr := testAddr(0xf5)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	// Block 1: Seed durable Q="X" on addr.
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
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	m0 := stage.JournalMark()
	snapS := s2.Snapshot()

	// Write Q="Y" and accept via FlushOrdinal, then revert snapS across accepted mark!
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushOrdinal(m0, 0); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snapS)

	// Re-write Q="Y" after rollback.
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
		t.Fatal(err)
	}

	// ALL direct publication, commit, stage, and implicit-stage paths MUST fail closed!
	if err := stage.FlushFinal(); err == nil {
		t.Fatal("expected invalidated stage.FlushFinal to fail closed")
	}
	if err := s2.FlushPendingDomainChanges(4); err == nil {
		t.Fatal("expected direct FlushPendingDomainChanges after rollback past accepted mark to fail closed")
	}
	if err := s2.FlushDomainChangesSince(0, 4); err == nil {
		t.Fatal("expected direct FlushDomainChangesSince after rollback past accepted mark to fail closed")
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("expected CommitWithStatsOptions after rollback past accepted mark to fail closed")
	}
	if _, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}); err == nil {
		t.Fatal("expected implicit BeginDomainChangeStage with surviving journal entries to fail closed")
	}

	// Explicit reconstruction from mark 0 recaptures exact Q: X->Y (not suppressed Y->Y)!
	newStage, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	spy := &spyDomainChangePublisher{}
	newStage.publisher = spy
	if err := newStage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	sawQXY := false
	for _, ch := range spy.changes {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Generation == 0 &&
			ch.Domain == kvdomains.AccountResourceAux && bytes.Equal(ch.Key, []byte("Q")) {
			if !ch.PrevExists || string(ch.Prev) != "X" || !ch.NextExists || string(ch.Next) != "Y" {
				t.Fatalf("reconstructed Q=(%q,%v)->(%q,%v), want X->Y", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			sawQXY = true
		}
	}
	if !sawQXY {
		t.Fatalf("reconstructed stage missing Q: X->Y in %+v", spy.changes)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
		t.Fatal(err)
	}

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
	if val, okQ, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("Q")); err != nil || !okQ || string(val) != "X" {
		t.Fatalf("post-unwind Q=(%q,%v,%v), want X", val, okQ, err)
	}
}

// Round-16 R15-P2-05: captureEpoch MUST be monotonic on StateDB across commit
// teardown so retaining Stage A from block 1 can never reactivate and consume
// Stage B's journal on block 2.
func TestRound16_R15P205_MonotonicCaptureEpochPreventsStaleStageReactivationAfterCommit(t *testing.T) {
	addrA := testAddr(0xf6)
	addrB := testAddr(0xf7)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s, _ := New(tcommon.Hash{}, db)
	stageA, err := s.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 1, BlockHash: b1Hash, BeginTxNum: 1, EndTxNum: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	epochA := stageA.captureEpoch
	s.CreateAccount(addrA, corepb.AccountType_Normal)
	s.AddBalance(addrA, 10)
	if err := stageA.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatal(err)
	}

	// Begin Stage B on the SAME reused StateDB for block 2.
	stageB, err := s.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 3, EndTxNum: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	if stageB.captureEpoch <= epochA {
		t.Fatalf("expected strictly monotonic captureEpoch after commit: stageA=%d stageB=%d", epochA, stageB.captureEpoch)
	}

	// Mutate addrB under Stage B.
	s.CreateAccount(addrB, corepb.AccountType_Normal)
	s.AddBalance(addrB, 25)

	// Retained Stage A MUST fail closed on CollectFinal, FlushFinal, and FlushOrdinal without disturbing Stage B!
	if _, _, _, _, err := stageA.CollectFinal(); err == nil {
		t.Fatal("stale stageA.CollectFinal reactivated after commit")
	}
	if err := stageA.FlushFinal(); err == nil {
		t.Fatal("stale stageA.FlushFinal reactivated after commit")
	}
	if err := stageA.FlushOrdinal(0, 0); err == nil {
		t.Fatal("stale stageA.FlushOrdinal reactivated after commit")
	}

	// Stage B MUST still collect and publish addrB intact with its own tx range!
	spyB := &spyDomainChangePublisher{}
	stageB.publisher = spyB
	if err := stageB.FlushFinal(); err != nil {
		t.Fatalf("stageB.FlushFinal failed: %v", err)
	}
	if len(spyB.changes) != 1 || spyB.changes[0].Owner != addrB || spyB.changes[0].TxNum != 4 {
		t.Fatalf("stageB changes=%+v, want single addrB row at txNum 4", spyB.changes)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spyB.changes); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 4},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 2},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-16 R15-P3-02: Copied published state operations MUST stay O(N)/O(1)
// across all three previously quadratic workloads: copying N synthetic owners
// with pending KVs, updating N inherited keys on one synthetic owner, and
// touching N copied explicit generation owners when syntheticCount == 0.
func TestRound16_R15P302_CopiedPublishedStateOperationsAreLinearAndConstantTime(t *testing.T) {
	runExplicitOwnersWorkload := func(t *testing.T, n int) uint64 {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		addrs := make([]tcommon.Address, n)
		s1, _ := New(tcommon.Hash{}, db)
		for i := 0; i < n; i++ {
			var a tcommon.Address
			a[0] = 0x41
			a[18] = 0xfc
			a[19] = byte(i >> 8)
			a[20] = byte(i + 1)
			addrs[i] = a
			s1.CreateAccount(a, corepb.AccountType_Contract)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// ResetAccountKV on all N durable contracts -> N flushed explicit generation rows, 0 synthetic owners.
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 10)
		m0 := s2.DomainChangeJournalMark()
		for _, a := range addrs {
			if err := s2.ResetAccountKV(a); err != nil {
				t.Fatal(err)
			}
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if cp.copiedPublished == nil || len(cp.copiedPublished.gens) != n || cp.copiedPublished.syntheticCount != 0 {
			t.Fatalf("expected %d copied explicit gens and 0 syntheticCount, got %+v", n, cp.copiedPublished)
		}
		if cp.hasCopiedSyntheticOwners() {
			t.Fatal("hasCopiedSyntheticOwners must be false in O(1) when syntheticCount == 0")
		}

		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 10)
		cp.changeSet.synthDirtyLookupVisits = 0
		cp.changeSet.copiedSynthOwnerChecks = 0
		mTouch := cp.DomainChangeJournalMark()
		for _, a := range addrs {
			cp.AddBalance(a, 1)
			cp.markFlushedSyntheticOwnerDirty(a)
		}
		if err := cp.FlushDomainChangesSince(mTouch, 3); err != nil {
			t.Fatal(err)
		}
		if cp.changeSet.synthDirtyLookupVisits != 0 {
			t.Fatalf("expected 0 synthetic map lookups when syntheticCount==0, got %d", cp.changeSet.synthDirtyLookupVisits)
		}
		if cp.changeSet.copiedSynthOwnerChecks == 0 {
			t.Fatal("expected positive copiedSynthOwnerChecks during flush")
		}
		return cp.changeSet.copiedSynthOwnerChecks
	}

	t.Run("N_copied_explicit_owners_without_synthetic_has_O1_synthetic_check_across_sizes", func(t *testing.T) {
		checks40 := runExplicitOwnersWorkload(t, 40)
		checks160 := runExplicitOwnersWorkload(t, 160)
		// 4x owners MUST produce <=5x O(1) checks (never 16x quadratic scans)!
		if checks160 > checks40*5 {
			t.Fatalf("hasCopiedSyntheticOwners scaled super-linearly: checks(40)=%d checks(160)=%d", checks40, checks160)
		}
	})

	// R17-P3-03 / R17-P3-04(C): Clearing all N (or N-1 leaving 1 live) inherited
	// copied storage slots followed by N metadata flushes MUST NOT rescan
	// tombstoned inherited slots quadratically (O(N^2)).
	runCopiedSlotTombstoneWorkload := func(t *testing.T, n int, leaveOneLive bool) uint64 {
		t.Helper()
		addr := testAddr(0xd4)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}
		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaV1)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Flush N logical slots on source and copy.
		s2, _ := New(r1, db)
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(n+10))
		m0 := s2.DomainChangeJournalMark()
		slots := make([]tcommon.Hash, n)
		for i := 0; i < n; i++ {
			slots[i] = tcommon.Hash{30: byte(i >> 8), 31: byte(i + 1)}
			s2.SetState(addr, slots[i], tcommon.Hash{31: 0xaa})
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if cp.copiedPublished == nil || len(cp.copiedPublished.storageSlots) != n {
			t.Fatalf("expected %d copied storage slots, got %+v", n, cp.copiedPublished)
		}

		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(n+10))
		cp.changeSet.seq = s2.changeSet.seq
		mClear := cp.DomainChangeJournalMark()
		clearCount := n
		if leaveOneLive {
			clearCount = n - 1
		}
		for i := 0; i < clearCount; i++ {
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slots[i])
			val := tcommon.Hash{31: 0xbb}
			if err := cp.SetAccountKV(addr, kvdomains.ContractStorage, optK, val[:]); err != nil {
				t.Fatal(err)
			}
		}
		if err := cp.FlushDomainChangesSince(mClear, 3); err != nil {
			t.Fatal(err)
		}
		// Immutable copiedPublished must still retain all N original slots for rollback!
		if len(cp.copiedPublished.storageSlots) != n {
			t.Fatalf("copiedPublished.storageSlots mutated during clear: len=%d, want %d", len(cp.copiedPublished.storageSlots), n)
		}

		// Now perform N metadata flushes on the SAME generation and count EVERY
		// secondary-index visit (pre-filter).
		cp.changeSet.flushedSlotSecondaryVisits = 0
		for i := 0; i < n; i++ {
			mMeta := cp.DomainChangeJournalMark()
			cp.SetContract(addr, &contractpb.SmartContract{
				ContractAddress:            addr.Bytes(),
				TrxHash:                    bytes.Repeat([]byte{0x44}, 32),
				Version:                    1,
				ConsumeUserResourcePercent: int64(10 + (i % 80)),
			})
			if err := cp.FlushDomainChangesSince(mMeta, uint64(4+i)); err != nil {
				t.Fatal(err)
			}
		}
		return cp.changeSet.flushedSlotSecondaryVisits
	}

	t.Run("R17P303_cleared_copied_storage_slots_do_not_rescan_quadratically", func(t *testing.T) {
		full40 := runCopiedSlotTombstoneWorkload(t, 40, false)
		full160 := runCopiedSlotTombstoneWorkload(t, 160, false)
		if full40 != 0 || full160 != 0 {
			t.Fatalf("fully cleared copied slots rescanned on metadata flushes: visits(40)=%d visits(160)=%d, want 0", full40, full160)
		}
		part40 := runCopiedSlotTombstoneWorkload(t, 40, true)
		part160 := runCopiedSlotTombstoneWorkload(t, 160, true)
		if part40 != 40 || part160 != 160 {
			t.Fatalf("partially cleared (1 live) copied slots scaled super-linearly: visits(40)=%d visits(160)=%d, want exact 40 and 160", part40, part160)
		}
	})

	// Round-19 R18-P3-03 (High-Priority #6): Measure COMPLETE work
	// (flushedSlotSecondaryVisits + dirtyStorageScanVisits) across N individual
	// opt-clear flushes on N inherited slots, sparse compaction (N-1 clears
	// leaving 1 live slot + metadata flushes), and unfolded overlay deletions.
	runIndividualClearWorkload := func(t *testing.T, n int, leaveOneLive, unfoldedOverlay bool) (secVisits, dirtyVisits uint64, finalCap int) {
		t.Helper()
		addr := testAddr(0xd9)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x45}, 32), Version: 1}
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
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(3*n+20))
		m0 := s2.DomainChangeJournalMark()
		slots := make([]tcommon.Hash, n)
		for i := 0; i < n; i++ {
			slots[i] = tcommon.Hash{30: byte(i >> 8), 31: byte(i + 1)}
			s2.SetState(addr, slots[i], tcommon.Hash{31: 0xaa})
		}
		if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(3*n+20))
		cp.changeSet.seq = s2.changeSet.seq
		cp.changeSet.flushedSlotSecondaryVisits = 0
		cp.changeSet.dirtyStorageScanVisits = 0
		cp.changeSet.checkpointWorkVisits = 0
		cp.changeSet.v0AliasVisits = 0
		cp.changeSet.pendingSlotRestages = 0

		clearCount := n
		if leaveOneLive {
			clearCount = n - 1
		}
		txNum := uint64(3)
		for i := 0; i < clearCount; i++ {
			mClear := cp.DomainChangeJournalMark()
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slots[i])
			val := tcommon.Hash{31: 0xbb}
			if err := cp.SetAccountKV(addr, kvdomains.ContractStorage, optK, val[:]); err != nil {
				t.Fatal(err)
			}
			if unfoldedOverlay {
				if _, err := cp.collectDomainChangesSince(mClear, txNum); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := cp.FlushDomainChangesSince(mClear, txNum); err != nil {
					t.Fatal(err)
				}
			}
			txNum++
		}
		ag := flushedAddrGenKey{addr: addr, gen: 0}
		if unfoldedOverlay {
			// Run N metadata previews on the unfolded overlay after N-1 clears.
			for i := 0; i < n; i++ {
				mMeta := cp.DomainChangeJournalMark()
				cp.SetContract(addr, &contractpb.SmartContract{
					ContractAddress:            addr.Bytes(),
					TrxHash:                    bytes.Repeat([]byte{0x45}, 32),
					Version:                    1,
					ConsumeUserResourcePercent: int64(10 + (i % 80)),
				})
				if _, err := cp.collectDomainChangesSince(mMeta, txNum); err != nil {
					t.Fatal(err)
				}
				txNum++
			}
			if cp.changeSet.collectedOverlay != nil {
				finalCap = cp.changeSet.collectedOverlay.storageSlotsByAGCap[ag]
			}
		} else if leaveOneLive {
			finalCap = cp.changeSet.flushedStorageSlotCount(ag)
			for i := 0; i < n; i++ {
				mMeta := cp.DomainChangeJournalMark()
				cp.SetContract(addr, &contractpb.SmartContract{
					ContractAddress:            addr.Bytes(),
					TrxHash:                    bytes.Repeat([]byte{0x45}, 32),
					Version:                    1,
					ConsumeUserResourcePercent: int64(10 + (i % 80)),
				})
				if err := cp.FlushDomainChangesSince(mMeta, txNum); err != nil {
					t.Fatal(err)
				}
				txNum++
			}
		}
		return cp.changeSet.flushedSlotSecondaryVisits + cp.changeSet.checkpointWorkVisits + cp.changeSet.v0AliasVisits + cp.changeSet.pendingSlotRestages, cp.changeSet.dirtyStorageScanVisits, finalCap
	}

	t.Run("R18P303_individual_clear_flushes_sparse_compaction_and_unfolded_overlay_stay_linear", func(t *testing.T) {
		sec40, dirty40, _ := runIndividualClearWorkload(t, 40, false, false)
		sec160, dirty160, _ := runIndividualClearWorkload(t, 160, false, false)
		tot40 := sec40 + dirty40
		tot160 := sec160 + dirty160
		if tot40 == 0 || tot160 > tot40*5 || tot160 > 160*16 {
			t.Fatalf("N individual clear flushes (incl. checkpoint/v0/restage work) scaled super-linearly: N=40 (sec=%d dirty=%d tot=%d) N=160 (sec=%d dirty=%d tot=%d)",
				sec40, dirty40, tot40, sec160, dirty160, tot160)
		}

		spSec40, spDirty40, cap40 := runIndividualClearWorkload(t, 40, true, false)
		spSec160, spDirty160, cap160 := runIndividualClearWorkload(t, 160, true, false)
		spTot40 := spSec40 + spDirty40
		spTot160 := spSec160 + spDirty160
		if cap40 >= 16 || cap160 >= 16 {
			t.Fatalf("sparse surviving flushedStorageSlotsByAddrGen not compacted: cap(40)=%d cap(160)=%d, want < 16", cap40, cap160)
		}
		if spTot160 > spTot40*5 || spTot160 > 160*16 {
			t.Fatalf("sparse individual clear + metadata flushes scaled super-linearly: N=40 (tot=%d) N=160 (tot=%d)", spTot40, spTot160)
		}

		ovSec40, ovDirty40, ovCap40 := runIndividualClearWorkload(t, 40, true, true)
		ovSec160, ovDirty160, ovCap160 := runIndividualClearWorkload(t, 160, true, true)
		ovTot40 := ovSec40 + ovDirty40
		ovTot160 := ovSec160 + ovDirty160
		if ovCap40 >= 16 || ovCap160 >= 16 {
			t.Fatalf("unfolded overlay storageSlotsByAG not compacted: cap(40)=%d cap(160)=%d, want < 16", ovCap40, ovCap160)
		}
		if ovTot160 > ovTot40*5 || ovTot160 > 160*16 {
			t.Fatalf("unfolded overlay individual clears + metadata previews scaled super-linearly: N=40 (tot=%d) N=160 (tot=%d)", ovTot40, ovTot160)
		}
	})
}

// Round-17 R16-P2-02: Rollback invalidation MUST survive direct implicit
// BeginDomainChangeJournalCapture when surviving journal entries remain, AND
// MUST block both Copy() and CopyBlockExecutionBase() until explicitly
// reconstructed.
func TestRound17_R16P202_RollbackInvalidationSurvivesDirectInitAndBlocksCopies(t *testing.T) {
	setupRolledBack := func(t *testing.T, addr tcommon.Address) (ethdb.Database, *StateDB, tcommon.Hash) {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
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
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snapS := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapS)
		return disk, s2, r1
	}

	t.Run("A_direct_BeginDomainChangeJournalCapture_preserves_invalidation", func(t *testing.T) {
		addr := testAddr(0xbb)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, s2, r1 := setupRolledBack(t, addr)

		// Rewrite Q=Y, then call direct implicit BeginDomainChangeJournalCapture.
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("Q"), []byte("Y")); err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		if err := s2.FlushPendingDomainChanges(4); err == nil {
			t.Fatal("direct BeginDomainChangeJournalCapture bypassed rollback invalidation on FlushPendingDomainChanges")
		}
		if err := s2.FlushDomainChangesSince(0, 4); err == nil {
			t.Fatal("direct BeginDomainChangeJournalCapture bypassed rollback invalidation on FlushDomainChangesSince")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("direct BeginDomainChangeJournalCapture bypassed rollback invalidation on Commit")
		}

		// Explicit reconstruction from mark 0 succeeds and emits exact Q: X->Y!
		if err := s2.BeginDomainChangeJournalCaptureFromMark(disk, 2, b2Hash, 2, 5, 0); err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		if err := s2.publishDomainChangesSince(spy, 0, 4); err != nil {
			t.Fatal(err)
		}
		sawXY := false
		for _, ch := range spy.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVLatest && bytes.Equal(ch.Key, []byte("Q")) {
				sawXY = ch.PrevExists && string(ch.Prev) == "X" && ch.NextExists && string(ch.Next) == "Y"
			}
		}
		if !sawXY {
			t.Fatalf("explicit reconstruction missing Q: X->Y in %+v", spy.changes)
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}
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
	})

	t.Run("B_Copy_and_CopyBlockExecutionBase_blocked_after_rollback", func(t *testing.T) {
		addr := testAddr(0xbc)
		_, s2, _ := setupRolledBack(t, addr)
		if _, err := s2.Copy(); err == nil {
			t.Fatal("expected Copy() from rollback-invalidated StateDB to fail closed")
		}
		if _, err := s2.CopyBlockExecutionBase(); err == nil {
			t.Fatal("expected CopyBlockExecutionBase() from rollback-invalidated StateDB to fail closed")
		}
	})
}

// Round-17 R16-P2-03: After BeginDomainChangeStageFromMark(..., 0) with
// surviving prefix A in [0, 1), obtaining m := newStage.JournalMark() and
// calling FlushOrdinal(m, ...) MUST fail closed instead of skipping A, while
// replaying from mark 0 clears the reconstruction prefix and resumes ordinary
// FlushOrdinal execution for subsequent transactions.
func TestRound17_R16P203_ReconstructedStageRejectsOrdinalSkippingSurvivingPrefix(t *testing.T) {
	addrA := testAddr(0xbd)
	addrB := testAddr(0xbe)
	addrC := testAddr(0xbf)
	addrD := testAddr(0xc0)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	mSeed := s1.DomainChangeJournalMark()
	for _, a := range []tcommon.Address{addrA, addrB, addrC, addrD} {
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
	stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	})
	if err != nil {
		t.Fatal(err)
	}
	// A accepted, snapshot S, B accepted, revert S across B!
	s2.AddBalance(addrA, 10)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	mAfterA := stage1.JournalMark()
	snapS := s2.Snapshot()
	s2.AddBalance(addrB, 20)
	if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snapS)

	// Reconstruct from mark 0 BEFORE writing C.
	newStage, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	mBeforeC := newStage.JournalMark()
	if mBeforeC != mAfterA || mBeforeC == 0 {
		t.Fatalf("unexpected journalMark after surviving A: got %d want %d (>0)", mBeforeC, mAfterA)
	}
	s2.AddBalance(addrC, 30)

	// Calling FlushOrdinal(mBeforeC, 1) MUST fail closed so surviving A cannot be skipped!
	if err := newStage.FlushOrdinal(mBeforeC, 1); err == nil {
		t.Fatal("reconstructed stage allowed FlushOrdinal(mBeforeC) skipping surviving prefix A")
	}

	// Replaying from mark 0 succeeds, publishes A & C, and clears the prefix guard.
	if err := newStage.FlushOrdinal(0, 0); err != nil {
		t.Fatalf("FlushOrdinal(0, 0) replay failed: %v", err)
	}

	// Subsequent ordinary transaction D using JournalMark() + FlushOrdinal MUST now succeed!
	mBeforeD := newStage.JournalMark()
	s2.AddBalance(addrD, 40)
	if err := newStage.FlushOrdinal(mBeforeD, 1); err != nil {
		t.Fatalf("ordinary post-replay FlushOrdinal(D) failed: %v", err)
	}

	spy := &spyDomainChangePublisher{}
	newStage.publisher = spy
	if err := newStage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if len(spy.changes) != 3 {
		t.Fatalf("reconstructed FlushFinal emitted %d rows, want 3 (A, C, D): %+v", len(spy.changes), spy.changes)
	}
	wantBal := map[tcommon.Address]int64{addrA: 110, addrC: 130, addrD: 140}
	wantTxNum := map[tcommon.Address]uint64{addrA: 2, addrC: 2, addrD: 3}
	saw := map[tcommon.Address]bool{}
	for idx, ch := range spy.changes {
		if ch.Seq != uint64(idx+1) {
			t.Fatalf("row %d seq=%d, want contiguous %d", idx, ch.Seq, idx+1)
		}
		if ch.FlatDomain != rawdb.StateFlatDomainAccountLatest || !ch.PrevExists || !ch.NextExists {
			t.Fatalf("row %d unexpected change kind/flags: %+v", idx, ch)
		}
		if wantTx, ok := wantTxNum[ch.Owner]; !ok || ch.TxNum != wantTx {
			t.Fatalf("row %d owner=%x txNum=%d, want %d", idx, ch.Owner, ch.TxNum, wantTx)
		}
		prevFields, err := splitStateAccountV3(ch.Prev)
		if err != nil {
			t.Fatalf("decode prev account %x: %v", ch.Owner, err)
		}
		prevAcc, err := types.UnmarshalAccountStorageCoreV4(prevFields.accountProto, ch.Owner)
		if err != nil || prevAcc == nil {
			t.Fatalf("decode prev account core for %x failed: acc=%v err=%v", ch.Owner, prevAcc, err)
		}
		if prevAcc.Balance() != 100 {
			t.Fatalf("prev balance for %x = %d, want 100", ch.Owner, prevAcc.Balance())
		}
		nextFields, err := splitStateAccountV3(ch.Next)
		if err != nil {
			t.Fatalf("decode next account %x: %v", ch.Owner, err)
		}
		nextAcc, err := types.UnmarshalAccountStorageCoreV4(nextFields.accountProto, ch.Owner)
		if err != nil || nextAcc == nil {
			t.Fatalf("decode next account core for %x failed: acc=%v err=%v", ch.Owner, nextAcc, err)
		}
		if nextAcc.Balance() != wantBal[ch.Owner] {
			t.Fatalf("next balance for %x = %d, want %d", ch.Owner, nextAcc.Balance(), wantBal[ch.Owner])
		}
		saw[ch.Owner] = true
	}
	if !saw[addrA] || saw[addrB] || !saw[addrC] || !saw[addrD] {
		t.Fatalf("reconstructed owners=%+v, want A, C, D (not B)", saw)
	}
	if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
		t.Fatal(err)
	}

	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-18 R17-P1-01 (High-Priority #1): After accepted Create+Delete ->
// FlushOrdinal -> RevertToSnapshot, invalidated local flushed* generations
// MUST NOT contaminate unbound CreateAccount, bound CreateAccount, or fresh
// gen-0 ApplyTransactionWriteSet performed BEFORE explicit reconstruction.
func TestRound18_R17P101_InvalidatedAcceptedGenerationDoesNotContaminatePreReconstructionReplacement(t *testing.T) {
	setupRolledBackCreateDelete := func(t *testing.T, addr, other tcommon.Address) (ethdb.Database, *StateDB, tcommon.Hash) {
		t.Helper()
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
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap0 := s2.Snapshot()
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		s2.DeleteAccount(addr)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		// Revert across accepted ordinal: addr is absent again and capture is invalidated.
		s2.RevertToSnapshot(snap0)
		if !s2.domainCaptureRevertedPastAccepted {
			t.Fatal("expected rollback invalidation latch after reverting across accepted Create+Delete")
		}
		return disk, s2, r1
	}

	t.Run("A_unbound_CreateAccount_before_reconstruction_uses_gen0", func(t *testing.T) {
		addr := testAddr(0xd5)
		other := testAddr(0xd6)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, s2, r1 := setupRolledBackCreateDelete(t, addr, other)

		// Replace BEFORE reconstructing capture!
		s2.CreateAccount(addr, corepb.AccountType_Contract)
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("R"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if obj := s2.stateObjects[addr]; obj == nil || obj.accountKVGeneration != 0 {
			t.Fatalf("pre-reconstruction unbound CreateAccount got obj=%+v, want gen 0", obj)
		}

		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		stage2.publisher = spy
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		for _, ch := range spy.changes {
			if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVGeneration {
				t.Fatalf("unexpected spurious KVGeneration row for fresh gen-0 account: %+v", ch)
			}
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if val, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("R")); err != nil || !ok || string(val) != "V" {
			t.Fatalf("R@0=(%q,%v,%v), want (V,true)", val, ok, err)
		}
		if val1, ok1, err := rawdb.ReadStateKVLatest(disk, addr, 1, kvdomains.AccountResourceAux, []byte("R")); err != nil || ok1 {
			t.Fatalf("spurious R@1 persisted: (%q,%v,%v)", val1, ok1, err)
		}
		if genRow, okG, err := rawdb.ReadStateKVGeneration(disk, addr); err != nil || okG {
			t.Fatalf("spurious KVGeneration row persisted: (%d,%v,%v)", genRow, okG, err)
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
	})

}

// Round-18 R17-P2-02 (High-Priority #3): Outstanding reconstructed prefix MUST
// live at StateDB level and fail closed on direct CommitWithStatsOptions,
// second implicit BeginDomainChangeStage, second implicit
// BeginDomainChangeJournalCapture, and nil-writer BeginDomainChangeJournalCaptureFromMark.
func TestRound18_R17P202_PendingReconstructionObligationBlocksCommitImplicitInitAndNilWriter(t *testing.T) {
	addrA := testAddr(0xe1)
	addrB := testAddr(0xe2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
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
	stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	// Surviving A, accepted B, then revert B -> capture invalidated.
	s2.AddBalance(addrA, 10)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	snapAfterA := s2.Snapshot()
	mBeforeB := stage1.JournalMark()
	s2.AddBalance(addrB, 20)
	if err := stage1.FlushOrdinal(mBeforeB, 1); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snapAfterA)

	// Nil-writer BeginDomainChangeJournalCaptureFromMark MUST fail and MUST NOT clear invalidation!
	if err := s2.BeginDomainChangeJournalCaptureFromMark(nil, 2, b2Hash, 2, 5, 0); err == nil {
		t.Fatal("BeginDomainChangeJournalCaptureFromMark(nil, ..., 0) succeeded while invalidated")
	}
	if !s2.domainCaptureRevertedPastAccepted {
		t.Fatal("failed nil-writer FromMark cleared domainCaptureRevertedPastAccepted")
	}

	// Reconstruct legitimately from mark 0 -> domainCaptureReconstructPending becomes true.
	stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !s2.domainCaptureReconstructPending {
		t.Fatal("expected top-level domainCaptureReconstructPending=true")
	}

	// Counterexample A: Direct CommitWithStatsOptions and Copy/CopyBlockExecutionBase MUST fail closed!
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("CommitWithStatsOptions bypassed un-flushed reconstructed prefix")
	}
	if _, err := s2.Copy(); err == nil {
		t.Fatal("Copy bypassed un-flushed reconstructed prefix")
	}
	if _, err := s2.CopyBlockExecutionBase(); err == nil {
		t.Fatal("CopyBlockExecutionBase bypassed un-flushed reconstructed prefix")
	}

	// Counterexample B1: Second implicit BeginDomainChangeStage MUST fail closed!
	if _, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}); err == nil {
		t.Fatal("second implicit BeginDomainChangeStage bypassed un-flushed reconstructed prefix")
	}

	// Counterexample B2: Second implicit BeginDomainChangeJournalCapture MUST preserve obligation
	// so FlushPendingDomainChanges and Commit still fail closed!
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
	if !s2.domainCaptureReconstructPending {
		t.Fatal("implicit BeginDomainChangeJournalCapture cleared domainCaptureReconstructPending")
	}
	if err := s2.FlushPendingDomainChanges(3); err == nil {
		t.Fatal("FlushPendingDomainChanges bypassed un-flushed reconstructed prefix after implicit reinit")
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("CommitWithStatsOptions bypassed un-flushed reconstructed prefix after implicit reinit")
	}
	// Nil-writer FromMark still rejected while reconstructing!
	if err := s2.BeginDomainChangeJournalCaptureFromMark(nil, 2, b2Hash, 2, 5, 0); err == nil {
		t.Fatal("nil-writer FromMark cleared pending reconstruction obligation")
	}

	// Properly reconstruct via FromMark(..., 0), flush A via FlushFinal, commit, and unwind!
	_ = stage2
	stage3, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage3.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if s2.domainCaptureReconstructPending {
		t.Fatal("FlushFinal covering startMark=0 did not clear domainCaptureReconstructPending")
	}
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
}

// Round-18 R17-P2-03: Reconstructing at startMark == revertedToMark MUST fail
// closed when an earlier surviving ordinal was only buffered in stage1.pending
// (never published via FlushFinal/CollectFinal), while still allowing nonzero
// startMark == revertedToMark when the earlier prefix WAS legitimately published.
func TestRound18_R17P203_ReconstructionCannotSkipUnpublishedBufferedStagePrefix(t *testing.T) {
	setupParent := func(t *testing.T, addrA, addrB, addrC tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		for _, a := range []tcommon.Address{addrA, addrB, addrC} {
			s1.CreateAccount(a, corepb.AccountType_Normal)
			s1.AddBalance(a, 100)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("unpublished_stage1_pending_rejects_startMark_mAfterA", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0xe3), testAddr(0xe4), testAddr(0xe5)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupParent(t, addrA, addrB, addrC)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Buffer A into stage1.pending (NOT published via FlushFinal!).
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()
		if mAfterA == 0 {
			t.Fatal("expected nonzero mAfterA")
		}
		// Buffer B and revert to snapAfterA.
		s2.AddBalance(addrB, 20)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Reconstructing at startMark == mAfterA MUST FAIL because A is unpublished!
		if _, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA); err == nil {
			t.Fatalf("BeginDomainChangeStageFromMark(..., mAfterA=%d) succeeded despite unpublished buffered A at mark 0", mAfterA)
		}

		// Reconstructing from mark 0 captures BOTH A and C and unwinds cleanly!
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrC, 30)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
	})

	// Round-19 R18-P1-02 (High-Priority #2): End-to-end DEFAULT packed stage
	// publisher nonzero continuation with ZERO spy replacement and ZERO manual
	// seq repair, plus row-publisher continuation, format-mismatch rejection,
	// and synthetic-owner baseline preservation across nonzero continuations.
	t.Run("published_prefix_default_packed_publisher_nonzero_continuation", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0xe6), testAddr(0xe7), testAddr(0xe8)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupParent(t, addrA, addrB, addrC)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Genuinely publish A via DEFAULT packed stage1.FlushFinal()!
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()

		// Buffer B and revert to snapAfterA.
		s2.AddBalance(addrB, 20)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Continuing packed block with a row-only publisher MUST be rejected!
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA, rowCfg); err == nil {
			t.Fatal("expected row-based continuation of packed block to fail closed")
		}
		// Continuing with wrong block identity MUST be rejected!
		if _, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 3, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA); err == nil {
			t.Fatal("expected mismatched-block nonzero continuation to fail closed")
		}

		// Default packed stage2 from mAfterA with ZERO manual seq repair or spy!
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA)
		if err != nil {
			t.Fatalf("default packed continuation from mAfterA=%d failed: %v", mAfterA, err)
		}
		s2.AddBalance(addrC, 30)
		if err := stage2.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
		reopened, _ := New(r1, db)
		if reopened.GetBalance(addrA) != 100 || reopened.GetBalance(addrB) != 100 || reopened.GetBalance(addrC) != 100 {
			t.Fatalf("post-unwind balances=(%d,%d,%d), want (100,100,100)",
				reopened.GetBalance(addrA), reopened.GetBalance(addrB), reopened.GetBalance(addrC))
		}
	})

	t.Run("published_prefix_row_publisher_auto_preserves_seq_and_rejects_packed_switch", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0x86), testAddr(0x87), testAddr(0x88)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupParent(t, addrA, addrB, addrC)

		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStageWithConfig(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()

		s2.AddBalance(addrB, 20)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Switching row-published prefix to packed publisher MUST fail closed.
		if _, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA); err == nil {
			t.Fatal("expected packed continuation of row-published prefix to fail closed")
		}
		// Continuing with row-only config MUST preserve seq automatically (no manual seq repair!).
		stage2, err := s2.BeginDomainChangeStageFromMarkWithConfig(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA, rowCfg)
		if err != nil {
			t.Fatalf("row continuation from mAfterA=%d failed: %v", mAfterA, err)
		}
		s2.AddBalance(addrC, 30)
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
	})

}

// Round-18 R17-P2-04: Mutations performed while capture is invalidated MUST
// remain fully replayable on reconstruction: (A) scalar AddBalance and
// DeleteAccount after SetDomainChangeSetWriterRange(nil, ...) retain full
// account/generation journal entries; (B) AddAllowanceFinalReward retains its
// no-journal pre-image across BeginDomainChangeJournalCaptureFromMark /
// BeginDomainChangeStageFromMark (even when journal.length() == 0).
func TestRound18_R17P204_InvalidatedCapturePreservesReplayableScalarDeletionAndNoJournalInputs(t *testing.T) {
	t.Run("A_disabled_writer_scalar_and_delete_during_invalidation_replay_cleanly", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0xe9), testAddr(0xea), testAddr(0xeb)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		for _, a := range []tcommon.Address{addrA, addrB, addrC} {
			s1.CreateAccount(a, corepb.AccountType_Normal)
			s1.AddBalance(a, 100)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 5)
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		// Revert across accepted ordinal while keeping surviving journal entry on A.
		s2.AddBalance(addrA, 15)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Disable writer via SetDomainChangeSetWriterRange(nil, ...) while invalidated,
		// then perform scalar AddBalance(B, 10) AND DeleteAccount(C)!
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
		s2.AddBalance(addrB, 10)
		s2.DeleteAccount(addrC)

		// Reconstruct from mark 0, flush, commit, and unwind back to exact r1!
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		stage2.publisher = spy
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		sawA, sawB, sawCAcc, sawCGen := false, false, false, false
		for _, ch := range spy.changes {
			switch ch.Owner {
			case addrA:
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.PrevExists && ch.NextExists {
					sawA = true
				}
			case addrB:
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.PrevExists && ch.NextExists {
					sawB = true
				}
			case addrC:
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.PrevExists && !ch.NextExists {
					sawCAcc = true
				}
				if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && !ch.PrevExists && ch.NextExists {
					sawCGen = true
				}
			}
		}
		if !sawA || !sawB || !sawCAcc || !sawCGen {
			t.Fatalf("reconstructed flush dropped disabled-writer mutations: A=%v B=%v CAcc=%v CGen=%v changes=%+v", sawA, sawB, sawCAcc, sawCGen, spy.changes)
		}
		if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
			t.Fatal(err)
		}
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
	})

	t.Run("B_AddAllowanceFinalReward_during_invalidation_preserved_across_reconstruction", func(t *testing.T) {
		for _, emptyJournal := range []bool{false, true} {
			sub := "with_surviving_journal"
			if emptyJournal {
				sub = "empty_journal_only_reward"
			}
			t.Run(sub, func(t *testing.T) {
				addrA := testAddr(0xec)
				addrB := testAddr(0xed)
				b1Hash := tcommon.Hash{31: 1}
				b2Hash := tcommon.Hash{31: 2}
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, _ := New(tcommon.Hash{}, db)
				s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
				m1 := s1.DomainChangeJournalMark()
				s1.CreateAccount(addrA, corepb.AccountType_Normal)
				s1.AddBalance(addrA, 100)
				s1.CreateAccount(addrB, corepb.AccountType_Normal)
				s1.AddBalance(addrB, 100)
				if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
					t.Fatal(err)
				}
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, _ := New(r1, db)
				stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
					BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
				})
				if err != nil {
					t.Fatal(err)
				}
				var snap int
				if emptyJournal {
					snap = s2.Snapshot()
					s2.AddBalance(addrB, 20)
					if err := stage1.FlushOrdinal(0, 0); err != nil {
						t.Fatal(err)
					}
				} else {
					s2.AddBalance(addrB, 10)
					if err := stage1.FlushOrdinal(0, 0); err != nil {
						t.Fatal(err)
					}
					snap = s2.Snapshot()
					mB2 := stage1.JournalMark()
					s2.AddBalance(addrB, 20)
					if err := stage1.FlushOrdinal(mB2, 1); err != nil {
						t.Fatal(err)
					}
				}
				s2.RevertToSnapshot(snap)

				// Apply block-final no-journal reward while invalidated!
				s2.AddAllowanceFinalReward(addrA, 50)
				if len(s2.domainChangeNoJournalAccounts) != 1 {
					t.Fatalf("expected 1 no-journal reward touch, got %d", len(s2.domainChangeNoJournalAccounts))
				}

				// Explicit reconstruction MUST retain the no-journal reward touch!
				stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
					BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
				}, 0)
				if err != nil {
					t.Fatal(err)
				}
				if !s2.domainCaptureReconstructPending {
					t.Fatal("expected domainCaptureReconstructPending=true for surviving no-journal reward")
				}
				// Direct Commit before flushing reward MUST fail closed!
				if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
					t.Fatal("CommitWithStatsOptions allowed before flushing surviving no-journal reward")
				}
				if err := stage2.FlushFinal(); err != nil {
					t.Fatal(err)
				}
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
				// Verify A's allowance unwound back to 0!
				reopened, _ := New(r1, db)
				if gotAllow := reopened.GetAllowance(addrA); gotAllow != 0 {
					t.Fatalf("post-unwind allowance(A)=%d, want 0", gotAllow)
				}
			})
		}
	})

	t.Run("C_no_journal_kv_touch_preserved_across_reconstruction", func(t *testing.T) {
		addrA := testAddr(0x8b)
		addrB := testAddr(0x8c)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap0 := s2.Snapshot()
		s2.AddBalance(addrB, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap0)

		// SetAccountKVFinal while invalidated and journal.length() == 0!
		if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("NK"), []byte("NV")); err != nil {
			t.Fatal(err)
		}
		if len(s2.domainChangeNoJournalKVs) != 1 {
			t.Fatalf("expected 1 no-journal KV touch, got %d", len(s2.domainChangeNoJournalKVs))
		}
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
		reopened, _ := New(r1, db)
		if val, ok, err := reopened.GetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("NK")); err != nil || ok {
			t.Fatalf("post-unwind NK=(%q,%v,%v), want absent", val, ok, err)
		}
	})
}

// Round-18 R17-P3-04(E): Concurrent Copy() / CopyBlockExecutionBase() calls from
// one populated source with published metadata MUST NOT mutate source fields
// (verified under -race) and MUST record snapshot work solely on each copy.
func TestRound18_R17P304E_ConcurrentCopyFromPopulatedSourceIsRaceFree(t *testing.T) {
	addr := testAddr(0xf3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 4)
	m0 := s2.DomainChangeJournalMark()
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("V")); err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, tcommon.Hash{31: 1}, tcommon.Hash{31: 2})
	if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
		t.Fatal(err)
	}
	s2.copiedPublishedSnapshotWork = 0

	const workers = 8
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		useExec := i%2 == 1
		go func(execCopy bool) {
			defer wg.Done()
			var (
				cp  *StateDB
				err error
			)
			if execCopy {
				cp, err = s2.CopyBlockExecutionBase()
			} else {
				cp, err = s2.Copy()
			}
			if err != nil {
				errs <- err
				return
			}
			if cp.copiedPublishedSnapshotWork == 0 {
				errs <- fmt.Errorf("expected positive cp.copiedPublishedSnapshotWork")
				return
			}
			if cp.copiedPublished == nil || len(cp.copiedPublished.physicalKV) == 0 {
				errs <- fmt.Errorf("missing copiedPublished physicalKV on concurrent copy")
				return
			}
		}(useExec)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if s2.copiedPublishedSnapshotWork != 0 {
		t.Fatalf("concurrent Copy mutated source copiedPublishedSnapshotWork=%d, want 0", s2.copiedPublishedSnapshotWork)
	}
}

// Round-19 R18-P2-01 (High-Priority #3): Buffered stage ordinals MUST represent
// an independent publication obligation: Commit and implicit stage replacement
// fail closed while unpublished buffered rows exist; explicit FlushFinal,
// CollectFinal ownership transfer, or valid FromMark reconstruction discharges it.
func TestRound19_R18P201_BufferedOrdinalBlocksCommitAndImplicitStageReplacement(t *testing.T) {
	setupParent := func(t *testing.T, addrA, addrB tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("buffered_ordinal_blocks_commit_and_implicit_replacement_until_reconstructed_or_published", func(t *testing.T) {
		addrA, addrB := testAddr(0x71), testAddr(0x72)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupParent(t, addrA, addrB)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 10)
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrB, 20)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Reconstruct from mark 0 and buffer A via stage2.FlushOrdinal(0, 0).
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}

		// Commit MUST fail closed while stage2 holds unpublished buffered A!
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("CommitWithStatsOptions succeeded despite unpublished buffered stage2 ordinal")
		}
		// Implicit replacement stage MUST fail closed!
		if _, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}); err == nil {
			t.Fatal("BeginDomainChangeStage succeeded despite unpublished buffered stage2 ordinal")
		}

		// Direct implicit capture reset abandons stage2: Commit, Copy, direct Flush,
		// and implicit BeginDomainChangeStage MUST ALL still fail closed!
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("Commit succeeded after implicit BeginDomainChangeJournalCapture abandoned buffered stage2")
		}
		if _, err := s2.Copy(); err == nil {
			t.Fatal("Copy succeeded with abandoned unpublished stage2")
		}
		if _, err := s2.CopyBlockExecutionBase(); err == nil {
			t.Fatal("CopyBlockExecutionBase succeeded with abandoned unpublished stage2")
		}
		if err := s2.FlushPendingDomainChanges(5); err == nil {
			t.Fatal("FlushPendingDomainChanges succeeded with abandoned unpublished stage2")
		}

		// Explicit reconstruction from mark 0 + FlushFinal discharges the obligation cleanly.
		stage3, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatalf("explicit reconstruction from 0 failed: %v", err)
		}
		if err := stage3.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
	})

	t.Run("CollectFinal_discharges_unpublished_stage_obligation", func(t *testing.T) {
		addrA, addrB := testAddr(0x73), testAddr(0x74)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupParent(t, addrA, addrB)

		s2, _ := New(r1, db)
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 15)
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("Commit succeeded before CollectFinal")
		}
		changes, cfg, release, ok, err := stage.CollectFinal()
		if err != nil || !ok || len(changes) != 1 {
			t.Fatalf("CollectFinal=(len=%d ok=%v err=%v), want 1/true/nil", len(changes), ok, err)
		}
		if err := NewStateDomainChangeRunner(disk, cfg).PublishStateDomainChangeBlock(changes); err != nil {
			t.Fatal(err)
		}
		if release != nil {
			release()
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatalf("Commit failed after CollectFinal: %v", err)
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
	})
}

// Round-19 R18-P2-03 (High-Priority #4) + R18-P3-04: Rollback MUST discard
// no-journal touches whose underlying account/KV state was restored by journal
// undo (never manufacturing a false 110->100 before-image), retain unrelated
// surviving touches, and execute in O(1) when no touch lies past rollback target.
func TestRound19_R18P203_NoJournalRollbackSurvivalAndO1FastPath(t *testing.T) {
	setupAB := func(t *testing.T, addrA, addrB tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("same_account_journal_rollback_discards_superseded_reward_touch", func(t *testing.T) {
		addrA, addrB := testAddr(0x79), testAddr(0x7a)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupAB(t, addrA, addrB)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap0 := s2.Snapshot()
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.AddAllowanceFinalReward(addrA, 50)
		// Reverting to snap0 restores A to balance=100, allowance=0 -> reward touch MUST be dropped!
		s2.RevertToSnapshot(snap0)
		if len(s2.domainChangeNoJournalAccounts) != 0 {
			t.Fatalf("expected superseded reward touch dropped on rollback, got %d", len(s2.domainChangeNoJournalAccounts))
		}
		if s2.GetBalance(addrA) != 100 || s2.GetAllowance(addrA) != 0 {
			t.Fatalf("unexpected post-revert state bal=%d allow=%d", s2.GetBalance(addrA), s2.GetAllowance(addrA))
		}

		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		spy := &spyDomainChangePublisher{}
		stage2.publisher = spy
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		if len(spy.changes) != 0 {
			t.Fatalf("reconstructed FlushFinal emitted false account transition after same-account rollback: %+v", spy.changes)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 || r2 != r1 {
			t.Fatalf("MuHash=%s r2=%s err=%v want r1=%s", rebuilt.Hex(), r2.Hex(), err, r1.Hex())
		}
	})

	t.Run("same_key_kv_and_reset_rollback_discard_superseded_no_journal_kv_touches", func(t *testing.T) {
		addrA, addrB := testAddr(0x7b), testAddr(0x7c)
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupAB(t, addrA, addrB)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap0 := s2.Snapshot()
		if err := s2.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("V1")); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("V2")); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap0)
		if len(s2.domainChangeNoJournalKVs) != 0 {
			t.Fatalf("expected superseded no-journal KV touch dropped, got %d", len(s2.domainChangeNoJournalKVs))
		}
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		// Now test ResetAccountKV wiping a post-reset SetAccountKVFinal on a different key.
		snap1 := s2.Snapshot()
		if err := s2.ResetAccountKV(addrA); err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("K2"), []byte("V3")); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap1)
		if len(s2.domainChangeNoJournalKVs) != 0 {
			t.Fatalf("expected post-reset no-journal KV touch dropped on kvResetChange revert, got %d", len(s2.domainChangeNoJournalKVs))
		}
	})

	t.Run("unrelated_account_rollback_preserves_reward_and_O1_fast_path_skips_scans", func(t *testing.T) {
		addrA, addrB := testAddr(0x7d), testAddr(0x7e)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupAB(t, addrA, addrB)

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap0 := s2.Snapshot()
		s2.AddBalance(addrB, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.AddAllowanceFinalReward(addrA, 50)
		// Only B is reverted; A's reward MUST survive with position clamped to 0!
		s2.RevertToSnapshot(snap0)
		if len(s2.domainChangeNoJournalAccounts) != 1 || s2.domainChangeNoJournalAccounts[0].journalPos != 0 {
			t.Fatalf("unrelated rollback lost or mis-clamped surviving reward touch: %+v", s2.domainChangeNoJournalAccounts)
		}

		// R18-P3-04: Accumulate 160 no-journal touches at stable mark 0, then
		// take and revert 160 snapshots at mark 0 -> ZERO suffix scans!
		s2.noJournalRevertVisits = 0
		for i := 0; i < 160; i++ {
			s2.AddAllowanceFinalReward(addrA, 1)
			if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("k%d", i)), []byte("v")); err != nil {
				t.Fatal(err)
			}
		}
		for i := 0; i < 160; i++ {
			sn := s2.Snapshot()
			s2.RevertToSnapshot(sn)
		}
		if s2.noJournalRevertVisits != 0 {
			t.Fatalf("R18-P3-04: empty rollbacks at tail journalPos performed %d no-journal scans, want 0", s2.noJournalRevertVisits)
		}

		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
	})
}

type failingDomainChangeBlockPublisher struct {
	err error
}

func (f failingDomainChangeBlockPublisher) PublishStateDomainChanges([]*rawdb.StateDomainChange) error {
	return f.err
}

func (f failingDomainChangeBlockPublisher) PublishStateDomainChangeBlock([]*rawdb.StateDomainChange) error {
	return f.err
}

// Round-19 R18-P2-04: Stage collection MUST retain no-journal replay inputs
// (AddAllowanceFinalReward and SetAccountKVFinal) until FlushFinal/CollectFinal
// succeeds so a failed final publish followed by FromMark(0) reconstruction
// never commits no-journal mutations without history.
func TestRound19_R18P204_FailedStageFinalPublishPreservesNoJournalInputsForReconstruction(t *testing.T) {
	addrA := testAddr(0x7f)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, _ := New(tcommon.Hash{}, db)
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, _ := New(r1, db)
	stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	stage1.publisher = failingDomainChangeBlockPublisher{err: fmt.Errorf("injected publish failure")}

	// Apply ONLY no-journal mutations (journal.length() == 0)!
	s2.AddAllowanceFinalReward(addrA, 50)
	if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("FK"), []byte("FV")); err != nil {
		t.Fatal(err)
	}
	if s2.journal.length() != 0 {
		t.Fatalf("expected journal length 0, got %d", s2.journal.length())
	}
	if err := stage1.FlushFinal(); err == nil {
		t.Fatal("expected injected FlushFinal error")
	}
	// Commit MUST stay blocked because FlushFinal failed while stage1 owns unpublished rows!
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("Commit succeeded after failed FlushFinal")
	}
	// Reconstruct via BeginDomainChangeStageFromMark(..., 0) with default publisher.
	stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, 0)
	if err != nil {
		t.Fatalf("reconstruction after failed FlushFinal errored: %v", err)
	}
	if len(s2.domainChangeNoJournalAccounts) != 1 || len(s2.domainChangeNoJournalKVs) != 1 {
		t.Fatalf("expected retained no-journal touches restored: acc=%d kv=%d",
			len(s2.domainChangeNoJournalAccounts), len(s2.domainChangeNoJournalKVs))
	}
	if err := stage2.FlushFinal(); err != nil {
		t.Fatal(err)
	}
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
	reopened, _ := New(r1, db)
	if reopened.GetAllowance(addrA) != 0 {
		t.Fatalf("post-unwind allowance=%d, want 0", reopened.GetAllowance(addrA))
	}
	if val, ok, err := reopened.GetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("FK")); err != nil || ok {
		t.Fatalf("post-unwind FK=(%q,%v,%v), want absent", val, ok, err)
	}
}

// Round-19 R18-P2-05: Disabled-writer scalar mutations during invalidation MUST
// NOT coalesce across an outer snapshot into an earlier published account entry,
// and explicit FromMark reconstruction MUST reject unreplayable lightweight
// *accountScalarChange entries recorded while capture was disabled.
func TestRound19_R18P205_DisabledWriterScalarDoesNotCoalesceAcrossPublishedBoundaryAndRejectsUnreplayableScalar(t *testing.T) {
	t.Run("disabled_writer_during_invalidation_respects_published_boundary", func(t *testing.T) {
		addrA, addrB := testAddr(0x80), testAddr(0x81)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		// Outer snapshot survives at mark 0!
		_ = s2.Snapshot()
		s2.AddBalance(addrA, 10) // 100 -> 110 at journal pos 0
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		snapAfterA := s2.Snapshot()
		mAfterA := stage1.JournalMark()

		// Buffer B and revert to snapAfterA (outer snap at 0 survives!).
		s2.AddBalance(addrB, 20)
		if err := stage1.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snapAfterA)

		// Disable writer while invalidated, then mutate A (110 -> 120)!
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
		s2.AddBalance(addrA, 10)
		if s2.DomainChangeJournalMark() <= mAfterA {
			t.Fatalf("AddBalance(A) coalesced across published boundary mAfterA=%d (journalLen=%d)", mAfterA, s2.DomainChangeJournalMark())
		}

		// Reconstruct from legitimately published mAfterA and finish with default packed publisher!
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, mAfterA)
		if err != nil {
			t.Fatalf("FromMark(mAfterA=%d) failed: %v", mAfterA, err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		// Verify both A:100->110 (tx 2) and A:110->120 (tx 5) exist in AsOf queries and unwind!
		asOf2, ok2, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addrA, 2, 5)
		if err != nil || !ok2 {
			t.Fatalf("AsOf(tx2) AccountLatest(A) ok=%v err=%v", ok2, err)
		}
		f2, err := splitStateAccountV3(asOf2)
		if err != nil {
			t.Fatal(err)
		}
		acc2, err := types.UnmarshalAccountStorageCoreV4(f2.accountProto, addrA)
		if err != nil || acc2 == nil || acc2.Balance() != 110 {
			t.Fatalf("AsOf(tx2) balance(A)=%v err=%v, want 110", acc2, err)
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
	})

	t.Run("ordinary_disabled_capture_scalar_entry_rejected_by_FromMark", func(t *testing.T) {
		addrA := testAddr(0x82)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, _ := New(tcommon.Hash{}, db)
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, _ := New(r1, db)
		s2.AddBalance(addrA, 10) // capture never enabled -> *accountScalarChange
		if len(s2.journal.entries) != 1 {
			t.Fatalf("expected 1 journal entry after disabled-capture AddBalance, got %d", len(s2.journal.entries))
		}
		if _, isScalar := s2.journal.entries[0].(*accountScalarChange); !isScalar {
			t.Fatalf("expected lightweight *accountScalarChange with disabled capture, got %T", s2.journal.entries[0])
		}
		if err := s2.BeginDomainChangeJournalCaptureFromMark(disk, 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("BeginDomainChangeJournalCaptureFromMark succeeded over unreplayable *accountScalarChange")
		}
	})
}

// Round-19 R18-P3-01: A package-level raw preview collectDomainChangesSince(0, ...)
// performed while capture is invalidated by rollback across an unpublished
// stage ordinal MUST NOT consult reverted unpublished flushedKVGenerations and
// suppress the surviving KVGeneration absent->0 transition.
func TestRound19_R18P301_PostRollbackPreviewIgnoresInvalidatedUnpublishedKVGeneration(t *testing.T) {
	addr := testAddr(0x83)
	other := testAddr(0x84)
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
	stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	snap0 := s2.Snapshot()
	s2.CreateAccount(addr, corepb.AccountType_Contract)
	s2.DeleteAccount(addr)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snap0)
	if !s2.domainCaptureRevertedPastAccepted || !s2.domainCaptureHasUnpublishedStage {
		t.Fatalf("expected rollback-invalidated unpublished stage, got rev=%v unpub=%v",
			s2.domainCaptureRevertedPastAccepted, s2.domainCaptureHasUnpublishedStage)
	}

	// Repeat CreateAccount + DeleteAccount BEFORE reconstruction and inspect raw preview!
	s2.CreateAccount(addr, corepb.AccountType_Contract)
	s2.DeleteAccount(addr)
	preview, err := s2.collectDomainChangesSince(0, 3)
	if err != nil {
		t.Fatal(err)
	}
	sawGen0 := false
	for _, ch := range preview {
		if ch.Owner == addr && ch.FlatDomain == rawdb.StateFlatDomainKVGeneration {
			if sawGen0 {
				t.Fatalf("duplicate KVGeneration in post-rollback preview: %+v", ch)
			}
			if ch.PrevExists || !ch.NextExists || len(ch.Next) != 8 || binary.BigEndian.Uint64(ch.Next) != 0 {
				t.Fatalf("post-rollback preview KVGeneration=(%x,%v)->(%x,%v), want absent->0",
					ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
			}
			sawGen0 = true
		}
	}
	if !sawGen0 {
		t.Fatalf("post-rollback raw preview suppressed required KVGeneration absent->0 row: %+v", preview)
	}
}

// Round-20 R19-P1-02: Direct row publication (FlushDomainChangesSince) MUST be
// rejected while a same-epoch active stage holds buffered rows OR after a packed
// block checkpoint was published; swapping stage.publisher to an incompatible
// format MUST also be rejected by FlushFinal and CollectFinal.
func TestRound20_R19P102_DirectPublishRejectedDuringActiveStageOrPackedCheckpoint(t *testing.T) {
	addrA := testAddr(0xb3)
	addrB := testAddr(0xb4)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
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
	stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addrA, 10)
	if err := stage.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	mAfterA := stage.JournalMark()

	// Same-epoch direct FlushDomainChangesSince while stage holds buffered ordinal MUST fail!
	s2.AddBalance(addrB, 20)
	if err := s2.FlushDomainChangesSince(mAfterA, 3); err == nil {
		t.Fatal("R19-P1-02: direct FlushDomainChangesSince succeeded while same-epoch active stage held buffered rows")
	}

	// Publish stage normally (packed block).
	if err := stage.FlushOrdinal(mAfterA, 1); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mAfterPack := stage.JournalMark()

	// Direct FlushDomainChangesSince after packed FlushFinal MUST fail (no row/pack mixing)!
	s2.AddBalance(addrA, 5)
	if err := s2.FlushDomainChangesSince(mAfterPack, 4); err == nil {
		t.Fatal("R19-P1-02: direct FlushDomainChangesSince succeeded after packed block publication")
	}

	// Swapping stage.publisher from packed runner to row-only runner MUST fail in BOTH FlushFinal & CollectFinal;
	// swapping to a custom non-runner spy MUST fail in FlushFinal and return ok=false in CollectFinal!
	stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, mAfterPack)
	if err != nil {
		t.Fatal(err)
	}
	rowOnlyCfg := DefaultStateDomainChangePublicationConfig()
	rowOnlyCfg.WriteBlock = nil
	stage2.publisher = NewStateDomainChangeRunner(disk, rowOnlyCfg)
	if err := stage2.FlushFinal(); err == nil {
		t.Fatal("R19-P1-02: FlushFinal succeeded after swapping packed stage publisher to row-only runner")
	}
	if _, _, _, _, err := stage2.CollectFinal(); err == nil {
		t.Fatal("R19-P1-02: CollectFinal succeeded after swapping packed stage publisher to row-only runner")
	}
	stage2.publisher = &spyDomainChangePublisher{}
	if err := stage2.FlushFinal(); err == nil {
		t.Fatal("R19-P1-02: FlushFinal succeeded after swapping packed stage publisher to row-only spy")
	}
	if _, _, _, okCollect, err := stage2.CollectFinal(); err != nil || okCollect {
		t.Fatalf("R19-P1-02: CollectFinal with non-runner spy returned ok=%v err=%v, want (false, nil)", okCollect, err)
	}
	// Restoring compatible packed publisher allows clean completion and unwind!
	stage2.publisher = NewStateDomainChangeRunner(disk, DefaultStateDomainChangePublicationConfig())
	if err := stage2.FlushFinal(); err != nil {
		t.Fatalf("restored packed publisher FlushFinal failed: %v", err)
	}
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
}

// Round-20 R19-P1-03: Genuine zero-mark publications (e.g., AddAllowanceFinalReward
// or SetAccountKVFinal with journal.length()==0) MUST continue from their saved
// checkpoint on FromMark(0) across packed FlushFinal, packed CollectFinal, and
// row-based publication without resetting seq to 0 or dropping the published prefix.
func TestRound20_R19P103_ZeroMarkPublishedCheckpointContinuesCleanly(t *testing.T) {
	for _, tc := range []struct {
		name        string
		noJournalKV bool
		rowMode     bool
		useCollect  bool
		emptySuffix bool
	}{
		{name: "packed_FlushFinal_reward_nonempty_suffix", noJournalKV: false, rowMode: false, useCollect: false, emptySuffix: false},
		{name: "packed_FlushFinal_reward_empty_suffix", noJournalKV: false, rowMode: false, useCollect: false, emptySuffix: true},
		{name: "packed_FlushFinal_kv_nonempty_suffix", noJournalKV: true, rowMode: false, useCollect: false, emptySuffix: false},
		{name: "packed_CollectFinal_reward_nonempty_suffix", noJournalKV: false, rowMode: false, useCollect: true, emptySuffix: false},
		{name: "row_mode_reward_nonempty_suffix", noJournalKV: false, rowMode: true, useCollect: false, emptySuffix: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addrA := testAddr(0xb5)
			addrB := testAddr(0xb6)
			addrC := testAddr(0xb7)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			for _, a := range []tcommon.Address{addrA, addrB, addrC} {
				s1.CreateAccount(a, corepb.AccountType_Normal)
				s1.AddBalance(a, 100)
			}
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
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
			cfg := DefaultStateDomainChangePublicationConfig()
			if tc.rowMode {
				cfg.WriteBlock = nil
			}
			stage1, err := s2.BeginDomainChangeStageWithConfig(disk, txRange, cfg)
			if err != nil {
				t.Fatal(err)
			}
			if tc.noJournalKV {
				if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("final-k"), []byte("final-v")); err != nil {
					t.Fatal(err)
				}
			} else {
				s2.AddAllowanceFinalReward(addrA, 50)
			}
			if s2.journal.length() != 0 {
				t.Fatalf("expected journal length 0 after no-journal mutation, got %d", s2.journal.length())
			}
			if err := stage1.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if tc.useCollect {
				changes, pubCfg, release, ok, err := stage1.CollectFinal()
				if err != nil || !ok || len(changes) == 0 {
					t.Fatalf("CollectFinal=(%d,%v,%v), want nonempty ok", len(changes), ok, err)
				}
				if err := NewStateDomainChangeRunner(disk, pubCfg).PublishStateDomainChangeBlock(changes); err != nil {
					if release != nil {
						release()
					}
					t.Fatal(err)
				}
				if release != nil {
					release()
				}
			} else {
				if err := stage1.FlushFinal(); err != nil {
					t.Fatal(err)
				}
			}
			if !s2.domainPublishCheckpoint.valid || s2.domainPublishCheckpoint.publishedMark != 0 || !s2.domainPublishCheckpoint.hasWrittenRows || s2.domainPublishCheckpoint.publishedSeq != 1 {
				t.Fatalf("expected valid zero-mark written checkpoint with publishedSeq=1, got %+v", s2.domainPublishCheckpoint)
			}

			// Buffer B on a continued stage, then revert back to snap0 (mark 0)!
			snap0 := s2.Snapshot()
			stageBuf, err := s2.BeginDomainChangeStageFromMarkWithConfig(disk, txRange, 0, cfg)
			if err != nil {
				t.Fatalf("stageBuf FromMark(0) failed: %v", err)
			}
			s2.AddBalance(addrB, 25)
			if err := stageBuf.FlushOrdinal(0, 1); err != nil {
				t.Fatal(err)
			}
			s2.RevertToSnapshot(snap0)

			// Reconstruct from mark 0 (MUST continue zero-mark checkpoint at exact seq=1, NOT reset seq=0)!
			stage2, err := s2.BeginDomainChangeStageFromMarkWithConfig(disk, txRange, 0, cfg)
			if err != nil {
				t.Fatalf("R19-P1-03: reconstruction FromMark(0) after zero-mark publication failed: %v", err)
			}
			if s2.changeSet.seq != 1 {
				t.Fatalf("R19-P1-03: zero-mark continuation seq=%d, want exact 1", s2.changeSet.seq)
			}
			wantSeq := uint64(1)
			if !tc.emptySuffix {
				s2.AddBalance(addrC, 30)
				if err := stage2.FlushOrdinal(0, 1); err != nil {
					t.Fatal(err)
				}
				wantSeq = 2
			}
			if err := stage2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			if s2.changeSet.seq != wantSeq {
				t.Fatalf("R19-P1-03: post-FlushFinal seq=%d, want exact %d", s2.changeSet.seq, wantSeq)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
			if err != nil {
				t.Fatal(err)
			}
			var persistedSeqs []uint64
			var persistedTxNums []uint64
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 6, func(ch *rawdb.StateDomainChange) (bool, error) {
				persistedSeqs = append(persistedSeqs, ch.Seq)
				persistedTxNums = append(persistedTxNums, ch.TxNum)
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if uint64(len(persistedSeqs)) != wantSeq {
				t.Fatalf("R19-P1-03: persisted row count=%d, want exact %d (seqs=%v txNums=%v)", len(persistedSeqs), wantSeq, persistedSeqs, persistedTxNums)
			}
			for i := uint64(0); i < wantSeq; i++ {
				if persistedSeqs[i] != i+1 {
					t.Fatalf("R19-P1-03: persistedSeqs[%d]=%d, want %d (all=%v)", i, persistedSeqs[i], i+1, persistedSeqs)
				}
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("R19-P1-03: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-20 R19-P1-04: Reverting below a written publish checkpoint MUST block
// replaying from mark 0 onto the SAME writer (preventing stale higher-seq rows
// from corrupting unwind), while allowing reconstruction onto a FRESH writer;
// replaying from mark 0 over published no-journal mutations is rejected even on
// a fresh writer.
func TestRound20_R19P104_RevertBelowWrittenCheckpointRejectsSameWriterReplayAndAllowsFreshWriter(t *testing.T) {
	for _, rowMode := range []bool{true, false} {
		modeName := "packed"
		if rowMode {
			modeName = "row"
		}
		t.Run(modeName, func(t *testing.T) {
			addrA := testAddr(0xb8)
			addrB := testAddr(0xb9)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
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
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
			cfg := DefaultStateDomainChangePublicationConfig()
			if rowMode {
				cfg.WriteBlock = nil
			}
			snap0 := s2.Snapshot()
			batch1 := disk.NewBatch()
			stage1, err := s2.BeginDomainChangeStageWithConfig(batch1, txRange, cfg)
			if err != nil {
				t.Fatal(err)
			}
			// Tx1 (seq 1): A 100->110; Tx2 (seq 2): A 110->120.
			s2.AddBalance(addrA, 10)
			if err := stage1.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			m1b := stage1.JournalMark()
			s2.AddBalance(addrA, 10)
			if err := stage1.FlushOrdinal(m1b, 1); err != nil {
				t.Fatal(err)
			}
			if err := stage1.FlushFinal(); err != nil {
				t.Fatal(err)
			}

			// Replaying from mark 0 onto the SAME batch1 even before rollback MUST fail!
			if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(batch1, txRange, 0, cfg); err == nil {
				t.Fatalf("%s: FromMark(0) onto same writer with surviving positive checkpoint succeeded", modeName)
			}

			// Revert to snap0 (crossing below the written checkpoint)!
			s2.RevertToSnapshot(snap0)

			// Reconstructing from mark 0 onto the SAME batch1 MUST fail closed!
			if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(batch1, txRange, 0, cfg); err == nil {
				t.Fatalf("R19-P1-04 (%s): FromMark(0) succeeded onto stale writer after revert below checkpoint", modeName)
			}
			if _, err := s2.BeginDomainChangeStageWithConfig(batch1, txRange, cfg); err == nil {
				t.Fatalf("R19-P1-04 (%s): implicit BeginDomainChangeStage succeeded onto stale writer after revert below checkpoint", modeName)
			}

			// Reconstructing onto a FRESH batch2 succeeds, commits cleanly, and unwinds to exact r1!
			batch2 := disk.NewBatch()
			stage2, err := s2.BeginDomainChangeStageFromMarkWithConfig(batch2, txRange, 0, cfg)
			if err != nil {
				t.Fatalf("R19-P1-04 (%s): FromMark(0) onto fresh writer failed: %v", modeName, err)
			}
			s2.AddBalance(addrB, 30)
			if err := stage2.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
			if err != nil {
				t.Fatal(err)
			}
			if err := batch2.Write(); err != nil {
				t.Fatal(err)
			}
			var b2Rows int
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 6, func(ch *rawdb.StateDomainChange) (bool, error) {
				b2Rows++
				if ch.Seq != 1 || ch.Owner != addrB {
					t.Fatalf("R19-P1-04 (%s): unexpected block-2 row: seq=%d owner=%s", modeName, ch.Seq, ch.Owner.Hex())
				}
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if b2Rows != 1 {
				t.Fatalf("R19-P1-04 (%s): persisted block-2 row count=%d, want 1", modeName, b2Rows)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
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

	t.Run("replay_from_mark_0_across_published_no_journal_rejected_even_on_fresh_writer", func(t *testing.T) {
		addrA := testAddr(0xba)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
		batch1 := disk.NewBatch()
		stage1, err := s2.BeginDomainChangeStage(batch1, txRange)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 10)
		s2.AddAllowanceFinalReward(addrA, 50)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		// Replay from mark 0 across positive-mark checkpoint that already drained a no-journal touch MUST fail!
		batch2 := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStageFromMark(batch2, txRange, 0); err == nil {
			t.Fatal("R19-P1-04: FromMark(0) succeeded across published no-journal mutations even though no-journal before-image was already drained")
		}
	})
}

// Round-20 R19-P2-01: (A) Implicit same-block BeginDomainChangeStage after a
// written checkpoint MUST be rejected, and implicit BeginDomainChangeJournalCapture
// MUST preserve seq/flushed* and guard unfinished/packed checkpoints; (B) both
// empty and nonempty CollectFinal() MUST finalize the stage handle so subsequent
// FlushOrdinal/FlushFinal/CollectFinal calls fail closed.
func TestRound20_R19P201_ImplicitSameBlockRestartBlockedAndCollectFinalIsTerminal(t *testing.T) {
	addrA := testAddr(0xbb)
	addrB := testAddr(0xbc)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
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
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
	stage1, err := s2.BeginDomainChangeStage(disk, txRange)
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addrA, 10)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mAfterA := stage1.JournalMark()

	// Part A: Implicit same-block BeginDomainChangeStage MUST fail!
	if _, err := s2.BeginDomainChangeStage(disk, txRange); err == nil {
		t.Fatal("R19-P2-01(A): implicit same-block BeginDomainChangeStage succeeded after written checkpoint")
	}

	// Part B (empty CollectFinal): Continue from mAfterA with no mutations, call CollectFinal(),
	// verify checkpoint survives AND stage2 handle is finalized so subsequent ops fail closed!
	stage2, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mAfterA)
	if err != nil {
		t.Fatal(err)
	}
	emptyChanges, _, releaseEmpty, ok, err := stage2.CollectFinal()
	if err != nil || !ok || len(emptyChanges) != 0 {
		t.Fatalf("empty CollectFinal=(%d,%v,%v), want (0,true,nil)", len(emptyChanges), ok, err)
	}
	if releaseEmpty != nil {
		releaseEmpty()
	}
	if !s2.domainPublishCheckpoint.valid || !s2.domainPublishCheckpoint.hasWrittenRows {
		t.Fatal("R19-P2-01(B): empty CollectFinal unexpectedly cleared surviving checkpoint")
	}
	s2.AddBalance(addrB, 20)
	if err := stage2.FlushOrdinal(mAfterA, 1); err == nil {
		t.Fatal("R19-P2-01(B): finalized stage2 accepted FlushOrdinal after empty CollectFinal")
	}
	if err := stage2.FlushFinal(); err == nil {
		t.Fatal("R19-P2-01(B): finalized stage2 accepted FlushFinal after empty CollectFinal")
	}
	if _, _, _, _, err := stage2.CollectFinal(); err == nil {
		t.Fatal("R19-P2-01(B): finalized stage2 accepted second CollectFinal")
	}

	// Part B (nonempty CollectFinal): Continue via stage3, collect, verify stage3 is terminal too!
	stage3, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mAfterA)
	if err != nil {
		t.Fatal(err)
	}
	if err := stage3.FlushOrdinal(mAfterA, 1); err != nil {
		t.Fatal(err)
	}
	allChanges, pubCfg3, release3, ok, err := stage3.CollectFinal()
	if err != nil || !ok || len(allChanges) != 2 {
		t.Fatalf("nonempty CollectFinal=(%d,%v,%v), want (2,true,nil)", len(allChanges), ok, err)
	}
	if err := stage3.FlushFinal(); err == nil {
		t.Fatal("R19-P2-01(B): finalized stage3 accepted FlushFinal after nonempty CollectFinal")
	}
	if err := NewStateDomainChangeRunner(disk, pubCfg3).PublishStateDomainChangeBlock(allChanges); err != nil {
		if release3 != nil {
			release3()
		}
		t.Fatal(err)
	}
	if release3 != nil {
		release3()
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-20 R19-P2-02: Continuation MUST reject narrowing beginTxNum past the
// published prefix, reject endTxNum < lastPublishedTxNum, and reject decreasing
// txNum in both FlushOrdinal and direct FlushDomainChangesSince.
func TestRound20_R19P202_ContinuationEnforcesTxRangeBoundsAndMonotonicTxNum(t *testing.T) {
	addrA := testAddr(0xbd)
	addrB := testAddr(0xbe)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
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
	stage1, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addrA, 10)
	if err := stage1.FlushOrdinal(0, 1); err != nil { // txNum = 3 (begin 2 + ordinal 1)
		t.Fatal(err)
	}
	if err := stage1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mAfterA := stage1.JournalMark()

	// Narrowing beginTxNum from 2 to 3 MUST fail!
	if _, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 3, EndTxNum: 5,
	}, mAfterA); err == nil {
		t.Fatal("R19-P2-02: continuation allowed beginTxNum=3 excluding published beginTxNum=2")
	}
	// Shrinking endTxNum below lastPublishedTxNum=3 MUST fail!
	if _, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 2,
	}, mAfterA); err == nil {
		t.Fatal("R19-P2-02: continuation allowed endTxNum=2 < lastPublishedTxNum=3")
	}

	// Valid range [2, 5], but attempting ordinal 0 (txNum=2 < lastPublishedTxNum=3) MUST fail!
	stage2, err := s2.BeginDomainChangeStageFromMark(disk, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, mAfterA)
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addrB, 20)
	if err := stage2.FlushOrdinal(mAfterA, 0); err == nil {
		t.Fatal("R19-P2-02: FlushOrdinal allowed decreasing txNum=2 < published txNum=3")
	}
	// Monotonic ordinal 2 (txNum=4 >= 3) succeeds!
	if err := stage2.FlushOrdinal(mAfterA, 2); err != nil {
		t.Fatalf("monotonic FlushOrdinal(ordinal=2) failed: %v", err)
	}
	// Decreasing ordinal 1 (txNum=3 < pending txNum=4) MUST fail!
	mAfterB := stage2.JournalMark()
	s2.AddBalance(addrB, 5)
	if err := stage2.FlushOrdinal(mAfterB, 1); err == nil {
		t.Fatal("R19-P2-02: FlushOrdinal allowed decreasing txNum=3 < pending txNum=4")
	}
	if err := stage2.FlushOrdinal(mAfterB, 3); err != nil {
		t.Fatalf("monotonic FlushOrdinal(ordinal=3) failed: %v", err)
	}
	if err := stage2.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	// Verify published TxNum=3 row is discoverable via IterateStateDomainChangesByTxRange(disk, 3, 3)!
	foundTx3 := 0
	if err := rawdb.IterateStateDomainChangesByTxRange(disk, 3, 3, func(ch *rawdb.StateDomainChange) (bool, error) {
		if ch.Owner == addrA {
			foundTx3++
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if foundTx3 != 1 {
		t.Fatalf("expected 1 block-2 row for A at txNum=3 via tx-range index, got %d", foundTx3)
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
}

// Round-20 R19-P2-03: (A) Reverting an accountChange while an independent
// no-journal KV write survives MUST keep obj.dirty == true so Commit and
// CopyBlockExecutionBase persist the KV; (B) reverting a codeChange or
// kvResetChange while a subsequent AddAllowanceFinalReward survives MUST rebase
// the surviving touch's prevLatest envelope with the restored codeHash / gen.
func TestRound20_R19P203_SurvivingNoJournalReconcilesDirtyFlagAndRebasesEnvelopeOnCodeOrResetUndo(t *testing.T) {
	t.Run("A_account_rollback_with_surviving_KV_preserves_dirty_flag_for_commit_and_copy", func(t *testing.T) {
		addr := testAddr(0xbf)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap := s2.Snapshot()
		s2.AddBalance(addr, 10)
		if err := s2.SetAccountKVFinal(addr, kvdomains.AccountResourceAux, []byte("keep-k"), []byte("keep-v")); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)

		obj := s2.stateObjects[addr]
		if obj == nil || !obj.dirty {
			t.Fatalf("R19-P2-03(A): expected obj.dirty==true with surviving no-journal KV after accountChange revert, got %+v", obj)
		}
		if execCopy, err := s2.CopyBlockExecutionBase(); err != nil {
			t.Fatal(err)
		} else if got, ok, err := execCopy.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("keep-k")); err != nil || !ok || string(got) != "keep-v" {
			t.Fatalf("R19-P2-03(A): CopyBlockExecutionBase lost surviving KV: (%q,%v,%v)", got, ok, err)
		}
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
		if err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.AccountResourceAux, []byte("keep-k")); err != nil || !ok || string(got) != "keep-v" {
			t.Fatalf("R19-P2-03(A): Commit dropped surviving KV: (%q,%v,%v)", got, ok, err)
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
	})

	for _, undoKind := range []string{"codeChange", "kvResetChange"} {
		t.Run("B_surviving_reward_rebases_envelope_after_"+undoKind+"_undo", func(t *testing.T) {
			addr := testAddr(0xc0)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			initCode := []byte{0x60, 0x01}
			wantCodeHash := tcommon.Keccak256(initCode)

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetCode(addr, initCode)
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
			stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
				BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
			})
			if err != nil {
				t.Fatal(err)
			}
			snap := s2.Snapshot()
			if undoKind == "codeChange" {
				s2.SetCode(addr, []byte{0x60, 0x02, 0x03})
			} else {
				if err := s2.ResetAccountKV(addr); err != nil {
					t.Fatal(err)
				}
			}
			s2.AddAllowanceFinalReward(addr, 50)
			s2.RevertToSnapshot(snap)

			if undoKind == "codeChange" {
				// SetCode does NOT journal accountChange, so the no-journal reward survives
				// and its prevLatest envelope MUST rebase codeHash back to wantCodeHash.
				if gotAllow := s2.GetAllowance(addr); gotAllow != 50 {
					t.Fatalf("R19-P2-03(B codeChange): surviving allowance=%d, want 50", gotAllow)
				}
				if gotCode := s2.GetCode(addr); !bytes.Equal(gotCode, initCode) {
					t.Fatalf("R19-P2-03(B codeChange): restored code=%x, want %x", gotCode, initCode)
				}
			} else {
				// ResetAccountKV journals accountChange before kvResetChange, so reverting
				// ResetAccountKV restores the pre-reset account (allowance=0) and drops the
				// superseded reward touch consistently.
				if gotAllow := s2.GetAllowance(addr); gotAllow != 0 {
					t.Fatalf("R19-P2-03(B kvResetChange): expected allowance=0 after accountChange revert, got %d", gotAllow)
				}
				if len(s2.domainChangeNoJournalAccounts) != 0 {
					t.Fatalf("R19-P2-03(B kvResetChange): expected superseded reward touch dropped, got %d", len(s2.domainChangeNoJournalAccounts))
				}
			}

			if err := stage.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
			if err != nil {
				t.Fatal(err)
			}
			var b2Rows []*rawdb.StateDomainChange
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 4, func(ch *rawdb.StateDomainChange) (bool, error) {
				b2Rows = append(b2Rows, ch)
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if undoKind == "codeChange" {
				if r2 == r1 {
					t.Fatal("R19-P2-03(B codeChange): surviving reward did not advance commitment root")
				}
				if len(b2Rows) != 1 || b2Rows[0].FlatDomain != rawdb.StateFlatDomainAccountLatest || !b2Rows[0].PrevExists {
					t.Fatalf("R19-P2-03(B codeChange): expected 1 AccountLatest before-image row, got %+v", b2Rows)
				}
				prevFields, err := splitStateAccountV3(b2Rows[0].Prev)
				if err != nil || !bytes.Equal(prevFields.codeHash, wantCodeHash[:]) {
					t.Fatalf("R19-P2-03(B codeChange): prev envelope codeHash=%x err=%v, want %x", prevFields.codeHash, err, wantCodeHash)
				}
				rawLatest, okLatest, err := rawdb.ReadStateAccountLatest(disk, addr)
				if err != nil || !okLatest {
					t.Fatalf("R19-P2-03(B codeChange): committed AccountLatest missing: ok=%v err=%v", okLatest, err)
				}
				nextFields, err := splitStateAccountV3(rawLatest)
				if err != nil || !bytes.Equal(nextFields.codeHash, wantCodeHash[:]) {
					t.Fatalf("R19-P2-03(B codeChange): committed envelope codeHash=%x err=%v, want %x", nextFields.codeHash, err, wantCodeHash)
				}
				sCheck, err := New(r2, db)
				if err != nil {
					t.Fatal(err)
				}
				if got := sCheck.GetAllowance(addr); got != 50 {
					t.Fatalf("R19-P2-03(B codeChange): committed allowance=%d, want 50", got)
				}
			} else {
				if r2 != r1 {
					t.Fatalf("R19-P2-03(B kvResetChange): unexpected root change after full revert: r2=%s r1=%s", r2.Hex(), r1.Hex())
				}
				if len(b2Rows) != 0 {
					t.Fatalf("R19-P2-03(B kvResetChange): expected 0 block-2 rows after full revert, got %d", len(b2Rows))
				}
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
				t.Fatalf("R19-P2-03(B %s): unwind=%s err=%v want=%s", undoKind, uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-20 R19-P2-04: A zero-net stage ordinal that cancelled a no-journal
// mutation via a journaled write MUST still retain the no-journal input and
// mark domainCaptureHasUnpublishedStage so reverting the journaled cancellation
// and reconstructing from mark 0 preserves the surviving no-journal transition.
func TestRound20_R19P204_ZeroNetOrdinalRetainsNoJournalInputsForRollbackAndReconstruction(t *testing.T) {
	for _, tc := range []struct {
		name     string
		kvMode   bool
		doRevert bool
	}{
		{name: "reward_zero_net_then_revert_cancellation", kvMode: false, doRevert: true},
		{name: "reward_zero_net_no_revert_reconstruct", kvMode: false, doRevert: false},
		{name: "kv_zero_net_then_revert_cancellation", kvMode: true, doRevert: true},
		{name: "kv_zero_net_no_revert_reconstruct", kvMode: true, doRevert: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			addr := testAddr(0xc1)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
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

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4}
			stage1, err := s2.BeginDomainChangeStage(disk, txRange)
			if err != nil {
				t.Fatal(err)
			}
			var snap int
			if tc.kvMode {
				if err := s2.SetAccountKVFinal(addr, kvdomains.AccountResourceAux, []byte("z-k"), []byte("z-v")); err != nil {
					t.Fatal(err)
				}
				snap = s2.Snapshot()
				if err := s2.DeleteAccountKV(addr, kvdomains.AccountResourceAux, []byte("z-k")); err != nil {
					t.Fatal(err)
				}
			} else {
				s2.AddAllowanceFinalReward(addr, 50)
				snap = s2.Snapshot()
				s2.SetAllowance(addr, 0)
			}
			// Zero-net ordinal flush: emits 0 rows, MUST still retain no-journal touch!
			if err := stage1.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if !s2.domainCaptureHasUnpublishedStage {
				t.Fatal("R19-P2-04: zero-net ordinal with no-journal touch did not mark domainCaptureHasUnpublishedStage")
			}
			if tc.doRevert {
				s2.RevertToSnapshot(snap)
			}
			stage2, err := s2.BeginDomainChangeStageFromMark(disk, txRange, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 4})
			if err != nil {
				t.Fatal(err)
			}
			if tc.doRevert && r2 == r1 {
				t.Fatal("R19-P2-04: reverted cancellation lost surviving no-journal mutation")
			}
			if !tc.doRevert && r2 != r1 {
				t.Fatalf("R19-P2-04: non-reverted net-zero mutation altered root: r2=%s r1=%s", r2.Hex(), r1.Hex())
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
				t.Fatalf("R19-P2-04: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-20 R19-P2-05: (A) SetDomainChangeSetWriterRange(nil) MUST preserve
// unflushed post-checkpoint no-journal touches when a valid checkpoint exists;
// (B) unreplayable disabled-capture DeleteAccount, SelfDestruct,
// AddAllowanceFinalReward, and SetAccountKVFinal MUST be rejected by FromMark,
// and reverting a disabled-capture DeleteAccount MUST clear the block.
func TestRound20_R19P205_NilWriterPreservesPostCheckpointFinalTouchesAndRejectsUnreplayableDisabledOps(t *testing.T) {
	t.Run("A_nil_writer_preserves_post_checkpoint_final_touches", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0xc2), testAddr(0xc3), testAddr(0xc4)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		for _, a := range []tcommon.Address{addrA, addrB, addrC} {
			s1.CreateAccount(a, corepb.AccountType_Normal)
			s1.AddBalance(a, 100)
		}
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
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
		stage1, err := s2.BeginDomainChangeStage(disk, txRange)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		mAfterA := stage1.JournalMark()

		// Record post-checkpoint final touches, then call SetDomainChangeSetWriterRange(nil)!
		s2.AddAllowanceFinalReward(addrB, 50)
		if err := s2.SetAccountKVFinal(addrC, kvdomains.AccountResourceAux, []byte("post-k"), []byte("post-v")); err != nil {
			t.Fatal(err)
		}
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

		stage2, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mAfterA)
		if err != nil {
			t.Fatalf("R19-P2-05(A): FromMark(mAfterA) failed: %v", err)
		}
		if err := stage2.FlushOrdinal(mAfterA, 1); err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
			t.Fatalf("R19-P2-05(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
			t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
		}
	})

	for _, op := range []string{"DeleteAccount", "SelfDestruct", "AddAllowanceFinalReward", "SetAccountKVFinal"} {
		t.Run("B_disabled_capture_"+op+"_rejected_by_FromMark", func(t *testing.T) {
			addr := testAddr(0xc5)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.AddBalance(addr, 100)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			snap := s2.Snapshot()
			switch op {
			case "DeleteAccount":
				s2.DeleteAccount(addr)
			case "SelfDestruct":
				s2.SelfDestruct(addr)
			case "AddAllowanceFinalReward":
				s2.AddAllowanceFinalReward(addr, 50)
			case "SetAccountKVFinal":
				if err := s2.SetAccountKVFinal(addr, kvdomains.AccountResourceAux, []byte("dk"), []byte("dv")); err != nil {
					t.Fatal(err)
				}
			}
			if err := s2.BeginDomainChangeJournalCaptureFromMark(disk, 2, b2Hash, 2, 5, 0); err == nil {
				t.Fatalf("R19-P2-05(B): FromMark(0) succeeded across unreplayable disabled-capture %s", op)
			}
			if op == "DeleteAccount" || op == "SelfDestruct" {
				// Reverting the unreplayable disabled-capture deletion MUST clear the guard!
				s2.RevertToSnapshot(snap)
				if err := s2.BeginDomainChangeJournalCaptureFromMark(disk, 2, b2Hash, 2, 5, 0); err != nil {
					t.Fatalf("R19-P2-05(B): FromMark(0) still blocked after reverting disabled-capture %s: %v", op, err)
				}
			}
		})
	}
}

// Round-20 R19-P3-01: Post-rollback raw previews (collectDomainChangesSince)
// MUST exclude invalidated unpublished local flushedKVByAddrGen AND
// flushedStorageSlotsByAddrGen so ResetAccountKV and layout transitions never
// emit false inverse rows for rolled-back unpublished stage writes.
func TestRound20_R19P301_PostRollbackRawPreviewExcludesInvalidatedLocalBulkKVAndSlots(t *testing.T) {
	t.Run("bulk_KV_reset_excludes_reverted_unpublished_stage_KV", func(t *testing.T) {
		addr := testAddr(0xc6)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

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
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap := s2.Snapshot()
		if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("K"), []byte("V")); err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)

		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		preview, err := s2.collectDomainChangesSince(0, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawGenBump := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.AccountResourceAux && string(ch.Key) == "K" {
				t.Fatalf("R19-P3-01: post-rollback raw preview leaked false KV inverse for rolled-back unpublished stage write: %+v", ch)
			}
			if ch.FlatDomain == rawdb.StateFlatDomainKVGeneration && ch.Owner == addr && !ch.PrevExists && ch.NextExists && len(ch.Next) == 8 && binary.BigEndian.Uint64(ch.Next) == 1 {
				sawGenBump = true
			}
		}
		if !sawGenBump {
			t.Fatalf("R19-P3-01: positive control failed — expected KVGeneration absent->1 in ResetAccountKV preview, got %+v", preview)
		}
	})

	t.Run("bulk_storage_slots_layout_change_excludes_reverted_unpublished_stage_slots", func(t *testing.T) {
		addr := testAddr(0xc7)
		slot := tcommon.Hash{31: 0x33}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 0}
		metaV1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaV0)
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
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 4,
		})
		if err != nil {
			t.Fatal(err)
		}
		snap := s2.Snapshot()
		s2.SetState(addr, slot, tcommon.Hash{31: 0xaa})
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap)

		s2.SetContract(addr, metaV1)
		preview, err := s2.collectDomainChangesSince(0, 3)
		if err != nil {
			t.Fatal(err)
		}
		sawMetaUpdate := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage {
				t.Fatalf("R19-P3-01: post-rollback raw preview leaked false ContractStorage inverse for rolled-back unpublished slot: %+v", ch)
			}
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractMetadata && ch.PrevExists && ch.NextExists && !bytes.Equal(ch.Prev, ch.Next) {
				sawMetaUpdate = true
			}
		}
		if !sawMetaUpdate {
			t.Fatalf("R19-P3-01: positive control failed — expected ContractMetadata update in layout-change preview, got %+v", preview)
		}
	})
}

// Round-20 R19-P3-03, R19-P3-04, and R19-P3-05:
//
//	(A) R19-P3-03: N individual row flushes on a copied StateDB with K inherited
//	    published keys MUST do O(N) incremental checkpoint work (never O(N*(K+N))).
//	(B) R19-P3-04: Clearing N colliding V0 logical aliases on a single legacy
//	    row in worst-case descending order MUST emit exact Go logical
//	    dirty-storage commit winner values (bytes.Compare; TVM execution uses
//	    vm/legacy_storage.go) on every flush, perform O(N log N) v0AliasVisits,
//	    and perform 0 pendingSlotRestages on clear flushes.
//	(C) R19-P3-05: Overlay rewind (permanent and temp-rewind/restore) and
//	    purgeOverlayAddrGen MUST compact/reset storageSlotsByAGCap so sparse
//	    surviving slot maps never retain stale O(N) capacity hints.
func TestRound20_R19P303_R19P304_R19P305_LinearCheckpointV0HeapAndOverlayRewindCompaction(t *testing.T) {
	t.Run("A_R19P303_incremental_checkpoint_work_is_linear_on_populated_copy", func(t *testing.T) {
		run := func(t *testing.T, n int) uint64 {
			t.Helper()
			addr := testAddr(0xca)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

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
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2*n+10))
			m0 := s2.DomainChangeJournalMark()
			for i := 0; i < n; i++ {
				if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("base-%04d", i)), []byte("v0")); err != nil {
					t.Fatal(err)
				}
			}
			if err := s2.FlushDomainChangesSince(m0, 2); err != nil {
				t.Fatal(err)
			}
			cp, err := s2.Copy()
			if err != nil {
				t.Fatal(err)
			}
			cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(2*n+10))
			cp.changeSet.seq = s2.changeSet.seq
			cp.changeSet.checkpointWorkVisits = 0
			for i := 0; i < n; i++ {
				mTx := cp.DomainChangeJournalMark()
				if err := cp.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("upd-%04d", i)), []byte("v1")); err != nil {
					t.Fatal(err)
				}
				if err := cp.FlushDomainChangesSince(mTx, uint64(3+i)); err != nil {
					t.Fatal(err)
				}
			}
			return cp.changeSet.checkpointWorkVisits
		}
		w40 := run(t, 40)
		w160 := run(t, 160)
		if w40 == 0 || w160 > w40*5 || w160 > 160*4 {
			t.Fatalf("R19-P3-03: incremental checkpoint work scaled super-linearly: N=40 (%d) N=160 (%d)", w40, w160)
		}
	})

	t.Run("B_R19P304_V0_colliding_alias_descending_clears_exact_winner_and_subquadratic", func(t *testing.T) {
		run := func(t *testing.T, n int) (v0Visits, restages uint64) {
			t.Helper()
			addr := testAddr(0xcb)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			// V0 contract (Version=0, hashSlot=false): slots sharing bytes [16:] collide on ONE 32-byte rowKey!
			metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x55}, 32), Version: 0}
			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addr, corepb.AccountType_Contract)
			s1.SetContract(addr, metaV0)
			addrHash, _, _ := s1.resolveStorageLayout(addr)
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
			s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, uint64(n+10))
			mInit := s2.DomainChangeJournalMark()
			slots := make([]tcommon.Hash, n)
			vals := make([]tcommon.Hash, n)
			for i := 0; i < n; i++ {
				binary.BigEndian.PutUint32(slots[i][12:16], uint32(i+1))
				slots[i][31] = 0x42 // identical lower 16 bytes -> all N slots collide on one V0 row!
				binary.BigEndian.PutUint32(vals[i][28:32], uint32(0x1000+i))
				s2.SetState(addr, slots[i], vals[i])
			}
			rowKey := s2.LegacyTVMStorageRowKey(addr, slots[0])
			if err := s2.FlushDomainChangesSince(mInit, 2); err != nil {
				t.Fatal(err)
			}
			// Reset counters after initial N-slot flush; now clear N-1 slots in WORST-CASE descending order!
			s2.changeSet.v0AliasVisits = 0
			s2.changeSet.pendingSlotRestages = 0
			txNum := uint64(3)
			for i := n - 1; i >= 1; i-- {
				mClear := s2.DomainChangeJournalMark()
				optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slots[i])
				optVal := tcommon.Hash{31: 0xee}
				if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK, optVal[:]); err != nil {
					t.Fatal(err)
				}
				spy := &spyDomainChangePublisher{}
				if err := s2.publishDomainChangesSince(spy, mClear, txNum); err != nil {
					t.Fatal(err)
				}
				if err := defaultStateDomainChangeRunner(disk).PublishStateDomainChanges(spy.changes); err != nil {
					t.Fatal(err)
				}
				// Verify exact Go logical dirty-storage commit winner handoff
				// (bytes.Compare order; TVM execution uses vm/legacy_storage.go): vals[i] -> vals[i-1]!
				sawRow := false
				for _, ch := range spy.changes {
					if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractStorage && bytes.Equal(ch.Key, rowKey[:]) {
						sawRow = true
						if !ch.PrevExists || !bytes.Equal(ch.Prev, vals[i][:]) || !ch.NextExists || !bytes.Equal(ch.Next, vals[i-1][:]) {
							t.Fatalf("clear i=%d V0 winner=(%x,%v)->(%x,%v), want %x->%x",
								i, ch.Prev, ch.PrevExists, ch.Next, ch.NextExists, vals[i], vals[i-1])
						}
					}
				}
				if !sawRow {
					t.Fatalf("clear i=%d missing colliding V0 legacy row transition %x->%x", i, vals[i], vals[i-1])
				}
				txNum++
			}
			v0Visits = s2.changeSet.v0AliasVisits
			restages = s2.changeSet.pendingSlotRestages

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: txNum})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: txNum},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			return v0Visits, restages
		}
		v40, r40 := run(t, 40)
		v160, r160 := run(t, 160)
		if r40 != 0 || r160 != 0 {
			t.Fatalf("R19-P3-04: clear flushes performed redundant pendingSlotRestages: N=40 (%d) N=160 (%d), want 0", r40, r160)
		}
		// O(N log N) scaling: for 4x N, ratio <= ~6x (quadratic would be 16x!).
		if v40 == 0 || v160 > v40*7 {
			t.Fatalf("R19-P3-04: V0 alias clear visits scaled super-O(N log N): N=40 (%d) N=160 (%d)", v40, v160)
		}
	})

	t.Run("C_R19P305_overlay_rewind_restore_and_purge_compact_storageSlotsByAGCap", func(t *testing.T) {
		addr := testAddr(0xcc)
		ag := flushedAddrGenKey{addr: addr, gen: 0}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		ov := &domainChangeCollectedOverlay{}
		const total = 160

		// Frame 1: insert 1 anchor slot; Frame 2: insert 159 more slots (grows cap to 160).
		f1 := collectedOverlayFrame{startMark: 0, endMark: 1, prevValidAtMark: 0}
		anchor := flushedStorageSlotKey{addr: addr, gen: 0, slot: tcommon.Hash{31: 1}}
		applyOvSlotEntry(ov, ovSlotUndo{key: anchor, hadVal: true, prevRow: tcommon.Hash{31: 1}}, nil)
		f1.slotUndo = append(f1.slotUndo, ovSlotUndo{key: anchor, hadVal: false})
		ov.validAtMark = 1
		ov.frames = append(ov.frames, f1)

		f2 := collectedOverlayFrame{startMark: 1, endMark: 2, prevValidAtMark: 1}
		for i := 2; i <= total; i++ {
			sk := flushedStorageSlotKey{addr: addr, gen: 0, slot: tcommon.Hash{30: byte(i >> 8), 31: byte(i)}}
			applyOvSlotEntry(ov, ovSlotUndo{key: sk, hadVal: true, prevRow: sk.slot}, nil)
			f2.slotUndo = append(f2.slotUndo, ovSlotUndo{key: sk, hadVal: false})
		}
		ov.validAtMark = 2
		ov.frames = append(ov.frames, f2)
		if ov.storageSlotsByAGCap[ag] != total {
			t.Fatalf("expected capHint=%d before rewind, got %d", total, ov.storageSlotsByAGCap[ag])
		}

		// Temporary rewind of Frame 2 leaves 1 anchor slot -> MUST compact storageSlotsByAGCap < 16!
		saved, _ := s.tempRewindOverlayToMark(ov, 1)
		if len(saved) != 1 {
			t.Fatalf("R19-P3-05: expected 1 temp-rewound frame, got %d", len(saved))
		}
		if len(ov.storageSlotsByAG[ag]) != 1 {
			t.Fatalf("R19-P3-05: expected 1 anchor slot after tempRewind, got %d", len(ov.storageSlotsByAG[ag]))
		}
		if _, ok := ov.storageSlotsByAG[ag][anchor]; !ok {
			t.Fatal("R19-P3-05: anchor slot missing after tempRewind")
		}
		if capAfterTemp := ov.storageSlotsByAGCap[ag]; capAfterTemp >= 16 {
			t.Fatalf("R19-P3-05: tempRewindOverlayToMark left stale storageSlotsByAGCap=%d for 1 live slot, want < 16", capAfterTemp)
		}

		// Restore temp-rewound Frame 2 -> MUST restore all 160 slots and capHint==total!
		var restoreVisits uint64
		restoreTempRewoundOverlay(ov, saved, &restoreVisits)
		if ov.validAtMark != 2 || len(ov.storageSlotsByAG[ag]) != total || ov.storageSlotsByAGCap[ag] != total {
			t.Fatalf("R19-P3-05: restoreTempRewoundOverlay state=(mark=%d,len=%d,cap=%d), want (2,%d,%d)",
				ov.validAtMark, len(ov.storageSlotsByAG[ag]), ov.storageSlotsByAGCap[ag], total, total)
		}

		// Permanent rewind of Frame 2 leaves 1 anchor slot -> MUST return non-nil ov and compact storageSlotsByAGCap < 16!
		var visits uint64
		ov, _ = rewindOverlayToMark(ov, 1, nil, &visits)
		if ov == nil {
			t.Fatal("R19-P3-05: rewindOverlayToMark returned nil when anchor Frame 1 survived")
		}
		if len(ov.storageSlotsByAG[ag]) != 1 {
			t.Fatalf("expected 1 surviving anchor slot after rewind, got %d", len(ov.storageSlotsByAG[ag]))
		}
		if capAfterRewind := ov.storageSlotsByAGCap[ag]; capAfterRewind >= 16 {
			t.Fatalf("R19-P3-05: rewindOverlayToMark left stale storageSlotsByAGCap=%d for 1 live slot, want < 16", capAfterRewind)
		}
		if visits == 0 {
			t.Fatal("R19-P3-05: expected rewind compaction to account slot visits")
		}

		// Fold compacted overlay into StateDB flushed* arena -> live slot count for ag MUST be 1!
		s.foldCollectedOverlayIntoFlushed(ov)
		if gotCount := s.changeSet.flushedStorageSlotCount(ag); gotCount != 1 {
			t.Fatalf("R19-P3-05: foldCollectedOverlayIntoFlushed produced count=%d, want 1", gotCount)
		}
		if !s.changeSet.hasFlushedStorageSlotInAddrGen(ag, anchor) {
			t.Fatal("R19-P3-05: anchor slot missing after foldCollectedOverlayIntoFlushed")
		}

		// Re-grow to 160 slots, then purgeOverlayAddrGen -> MUST clear storageSlotsByAGCap[ag]!
		for i := 2; i <= total; i++ {
			sk := flushedStorageSlotKey{addr: addr, gen: 0, slot: tcommon.Hash{30: byte(i >> 8), 31: byte(i)}}
			applyOvSlotEntry(ov, ovSlotUndo{key: sk, hadVal: true, prevRow: sk.slot}, nil)
		}
		var purgeFrame collectedOverlayFrame
		purgeOverlayAddrGen(ov, &purgeFrame, ag, false)
		if _, exists := ov.storageSlotsByAGCap[ag]; exists {
			t.Fatalf("R19-P3-05: purgeOverlayAddrGen leaked stale storageSlotsByAGCap[%+v]=%d", ag, ov.storageSlotsByAGCap[ag])
		}
	})
}

// Round-21 R20-P1-01: Sticky StateDB-level domainCapturePublishedNoJournal MUST
// block FromMark(0) replay (even on a fresh writer) both after a no-journal
// publish checkpoint is invalidated by rollback AND after a zero-net finalized
// publication drained no-journal touches.
func TestRound21_R20P101_PublishedNoJournalBlocksReplayAfterInvalidationOrZeroNetFinal(t *testing.T) {
	t.Run("A_invalidated_checkpoint_after_published_no_journal_blocks_fresh_writer_replay", func(t *testing.T) {
		addrA := testAddr(0xd0)
		addrB := testAddr(0xd1)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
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
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		batch1 := disk.NewBatch()
		stage1, err := s2.BeginDomainChangeStage(batch1, txRange)
		if err != nil {
			t.Fatal(err)
		}
		// Step 1: Record no-journal reward at mark 0, then snapshot at mark 0, then journaled write on B.
		s2.AddAllowanceFinalReward(addrA, 50)
		snap0 := s2.Snapshot()
		s2.AddBalance(addrB, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		// Step 2: Revert to snap0 -> invalidates checkpoint while leaving A's reward (50) alive without replay inputs!
		s2.RevertToSnapshot(snap0)
		if gotAllow := s2.GetAllowance(addrA); gotAllow != 50 {
			t.Fatalf("expected surviving reward allowance=50 after snap0 revert, got %d", gotAllow)
		}
		if s2.domainPublishCheckpoint.valid {
			t.Fatal("expected publish checkpoint invalidated after reverting below positive publishedMark")
		}
		if !s2.domainCapturePublishedNoJournal {
			t.Fatal("R20-P1-01(A): expected sticky domainCapturePublishedNoJournal=true after no-journal publication")
		}
		// Step 3: Fresh-writer FromMark(0) MUST be rejected because A's reward can no longer be replayed!
		batch2 := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStageFromMark(batch2, txRange, 0); err == nil {
			t.Fatal("R20-P1-01(A): BeginDomainChangeStageFromMark(0) succeeded onto fresh writer after invalidated no-journal checkpoint")
		}
		if err := s2.BeginDomainChangeJournalCaptureFromMark(batch2, 2, b2Hash, 2, 6, 0); err == nil {
			t.Fatal("R20-P1-01(A): BeginDomainChangeJournalCaptureFromMark(0) succeeded onto fresh writer after invalidated no-journal checkpoint")
		}
	})

	t.Run("B_zero_net_finalized_no_journal_blocks_mark0_replay_and_allows_continuation", func(t *testing.T) {
		addrA := testAddr(0xd2)
		addrB := testAddr(0xd3)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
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
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		stage1, err := s2.BeginDomainChangeStage(disk, txRange)
		if err != nil {
			t.Fatal(err)
		}
		// Zero-net sequence: no-journal reward (+50) cancelled by journaled SetAllowance(0), then finalized.
		s2.AddAllowanceFinalReward(addrA, 50)
		s2.SetAllowance(addrA, 0)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if len(stage1.pending) != 0 {
			t.Fatalf("R20-P1-01(B): expected 0 pending rows for net-zero reward+SetAllowance(0), got %d", len(stage1.pending))
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		mAfterZeroNet := stage1.JournalMark()
		if mAfterZeroNet == 0 {
			t.Fatal("expected positive journal mark after SetAllowance(0)")
		}
		if !s2.domainPublishCheckpoint.valid || s2.domainPublishCheckpoint.hasWrittenRows || s2.domainPublishCheckpoint.publishedMark != mAfterZeroNet || s2.domainPublishCheckpoint.publishedSeq != 0 {
			t.Fatalf("R20-P1-01(B): expected zero-row checkpoint at mark=%d with hasWrittenRows=false seq=0, got %+v", mAfterZeroNet, s2.domainPublishCheckpoint)
		}
		if !s2.domainCapturePublishedNoJournal {
			t.Fatal("R20-P1-01(B): zero-net FlushFinal did not latch domainCapturePublishedNoJournal")
		}
		// Replaying from mark 0 (even on a fresh writer) MUST fail closed!
		batchFresh := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStageFromMark(batchFresh, txRange, 0); err == nil {
			t.Fatal("R20-P1-01(B): FromMark(0) succeeded after zero-net finalized no-journal publication")
		}
		// Continuing cleanly from mAfterZeroNet succeeds, commits, and unwinds to exact r1!
		stage2, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mAfterZeroNet)
		if err != nil {
			t.Fatalf("R20-P1-01(B): continuation from mAfterZeroNet=%d failed: %v", mAfterZeroNet, err)
		}
		s2.AddBalance(addrB, 25)
		if err := stage2.FlushOrdinal(mAfterZeroNet, 1); err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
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

// Round-21 R20-P1-02: Stale published writers MUST persist in a per-StateDB set
// keyed by blockNum across fresh-writer recovery, multiple rollbacks, blockHash
// switches, and failed mid-publication runner writes (both row & packed modes).
func TestRound21_R20P102_StaleWriterPersistsAcrossFreshRecoveryMultipleRollbacksHashChangeAndPartialFailure(t *testing.T) {
	t.Run("A_multi_rollback_fresh_recovery_and_same_block_hash_switch", func(t *testing.T) {
		addrA := testAddr(0xd4)
		addrB := testAddr(0xd5)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		b2AltHash := tcommon.Hash{31: 0x22}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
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
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		txRangeAltHash := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2AltHash, BeginTxNum: 2, EndTxNum: 6}
		snap0 := s2.Snapshot()

		// Step 1: Publish on W1, then revert to snap0 -> W1 is stale for block 2.
		w1 := disk.NewBatch()
		stage1, err := s2.BeginDomainChangeStage(w1, txRange)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		m1a := stage1.JournalMark()
		s2.AddBalance(addrA, 10)
		if err := stage1.FlushOrdinal(m1a, 1); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		s2.RevertToSnapshot(snap0)

		// Step 2: Take a FRESH snapshot before mutating B on W2 (snap0 was consumed by the 1st revert!).
		w2 := disk.NewBatch()
		stage2, err := s2.BeginDomainChangeStageFromMark(w2, txRange, 0)
		if err != nil {
			t.Fatalf("fresh recovery onto W2 failed: %v", err)
		}
		snapBeforeW2 := s2.Snapshot()
		s2.AddBalance(addrB, 30)
		if err := stage2.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage2.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		// W1 MUST STILL be rejected even after W2 succeeded!
		if _, err := s2.BeginDomainChangeStageFromMark(w1, txRange, stage2.JournalMark()); err == nil {
			t.Fatal("R20-P1-02(A): stale W1 was allowed after fresh recovery onto W2")
		}

		// Step 3: Real second rollback to snapBeforeW2 -> invalidates W2's checkpoint, restores B=100,
		// and BOTH W1 and W2 MUST be rejected, including under alternate blockHash!
		s2.RevertToSnapshot(snapBeforeW2)
		if s2.domainPublishCheckpoint.valid {
			t.Fatal("R20-P1-02(A): second rollback did not invalidate W2 checkpoint")
		}
		if gotB := s2.GetBalance(addrB); gotB != 100 {
			t.Fatalf("R20-P1-02(A): second rollback did not restore B balance to 100, got %d", gotB)
		}
		if !s2.hasStalePublishedWriter(2, w1) || !s2.hasStalePublishedWriter(2, w2) {
			t.Fatalf("R20-P1-02(A): expected BOTH w1 and w2 stale after second rollback (w1=%v w2=%v)",
				s2.hasStalePublishedWriter(2, w1), s2.hasStalePublishedWriter(2, w2))
		}
		if _, err := s2.BeginDomainChangeStageFromMark(w1, txRange, 0); err == nil {
			t.Fatal("R20-P1-02(A): stale W1 was allowed after second rollback on W2")
		}
		if _, err := s2.BeginDomainChangeStageFromMark(w2, txRange, 0); err == nil {
			t.Fatal("R20-P1-02(A): stale W2 was allowed after second rollback on W2")
		}
		if _, err := s2.BeginDomainChangeStageFromMark(w1, txRangeAltHash, 0); err == nil {
			t.Fatal("R20-P1-02(A): stale W1 bypassed rejection by switching blockHash at same blockNum")
		}
		if _, err := s2.BeginDomainChangeStage(w2, txRangeAltHash); err == nil {
			t.Fatal("R20-P1-02(A): stale W2 bypassed rejection via BeginDomainChangeStage with alternate blockHash")
		}

		// Step 4: Fresh W3 succeeds (B: 100->140), commits cleanly, and unwinds to exact r1!
		w3 := disk.NewBatch()
		stage3, err := s2.BeginDomainChangeStageFromMark(w3, txRange, 0)
		if err != nil {
			t.Fatalf("fresh recovery onto W3 failed: %v", err)
		}
		s2.AddBalance(addrB, 40)
		if err := stage3.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage3.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
		if err != nil {
			t.Fatal(err)
		}
		if err := w3.Write(); err != nil {
			t.Fatal(err)
		}
		sCheck, err := New(r2, db)
		if err != nil {
			t.Fatal(err)
		}
		if gotB := sCheck.GetBalance(addrB); gotB != 140 {
			t.Fatalf("R20-P1-02(A): committed B balance=%d, want 140 (W2's +30 must have reverted)", gotB)
		}
		var w3Rows int
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 6, func(ch *rawdb.StateDomainChange) (bool, error) {
			w3Rows++
			if ch.Seq != 1 || ch.Owner != addrB {
				t.Fatalf("R20-P1-02(A): unexpected W3 row: seq=%d owner=%s", ch.Seq, ch.Owner.Hex())
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if w3Rows != 1 {
			t.Fatalf("R20-P1-02(A): expected exact 1 persisted W3 row, got %d", w3Rows)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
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

	for _, rowMode := range []bool{true, false} {
		modeName := "packed"
		if rowMode {
			modeName = "row"
		}
		t.Run("B_partial_write_failure_poisons_writer_"+modeName, func(t *testing.T) {
			addrA := testAddr(0xd6)
			addrB := testAddr(0xd7)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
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
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
			var postingCalls int
			baseCfg := DefaultStateDomainChangePublicationConfig()
			failCfg := baseCfg
			if rowMode {
				failCfg.WriteBlock = nil
			}
			failCfg.WritePostingIndex = func(w ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
				postingCalls++
				if postingCalls == 2 {
					return errors.New("injected mid-publication posting failure")
				}
				return baseCfg.WritePostingIndex(w, ch)
			}

			snap0 := s2.Snapshot()
			w1 := disk.NewBatch()
			stage1, err := s2.BeginDomainChangeStageWithConfig(w1, txRange, failCfg)
			if err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addrA, 10)
			s2.AddBalance(addrB, 20)
			if err := stage1.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage1.FlushFinal(); err == nil {
				t.Fatalf("R20-P1-02(B %s): expected FlushFinal error on injected 2nd posting write", modeName)
			}
			// Revert to snap0 -> w1 already contains partial writes and MUST be rejected on reconstruction!
			s2.RevertToSnapshot(snap0)
			healthyCfg := baseCfg
			if rowMode {
				healthyCfg.WriteBlock = nil
			}
			if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(w1, txRange, 0, healthyCfg); err == nil {
				t.Fatalf("R20-P1-02(B %s): partially-written stale writer w1 accepted after rollback", modeName)
			}
			if _, err := s2.BeginDomainChangeStageWithConfig(w1, txRange, healthyCfg); err == nil {
				t.Fatalf("R20-P1-02(B %s): partially-written stale writer w1 accepted via BeginDomainChangeStage", modeName)
			}

			// Fresh w2 succeeds cleanly, commits, and unwinds to exact r1!
			w2 := disk.NewBatch()
			stage2, err := s2.BeginDomainChangeStageFromMarkWithConfig(w2, txRange, 0, healthyCfg)
			if err != nil {
				t.Fatalf("R20-P1-02(B %s): fresh w2 failed: %v", modeName, err)
			}
			s2.AddBalance(addrB, 35)
			if err := stage2.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
			if err != nil {
				t.Fatal(err)
			}
			if err := w2.Write(); err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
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

// Round-21 R20-P1-03: A zero-row stage ordinal that updated flushed physical-KV
// tracking (e.g., durable legacy storage row K: X->Y->X net-zero within a
// row-mode stage ordinal) MUST still mark domainCaptureHasUnpublishedStage so
// direct FlushDomainChangesSince / FlushPendingDomainChanges cannot interleave
// and overwrite the unpublished stage's checkpoint delta.
func TestRound21_R20P103_ZeroRowStageWithPhysicalKVDeltaBlocksDirectPublish(t *testing.T) {
	addr := testAddr(0xd8)
	slotK := tcommon.Hash{31: 0x19}
	valX := tcommon.Hash{31: 0x01}
	valY := tcommon.Hash{31: 0x02}
	valZ := tcommon.Hash{31: 0x03}
	valT := tcommon.Hash{31: 0x04}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta)
	s1.SetState(addr, slotK, valX)
	rowKey := s1.LegacyTVMStorageRowKey(addr, slotK)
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
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil
	stage, err := s2.BeginDomainChangeStageWithConfig(disk, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	// Tx2 (ordinal 0): durable legacy row K: X -> Y -> X (0 emitted rows, but stages X->X physical-KV delta!).
	s2.SetState(addr, slotK, valY)
	s2.SetState(addr, slotK, valX)
	if err := stage.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if len(stage.pending) != 0 {
		t.Fatalf("expected 0 pending rows from net-zero X->Y->X ordinal, got %d", len(stage.pending))
	}
	if !s2.domainCaptureHasUnpublishedStage {
		t.Fatal("R20-P1-03: zero-row stage ordinal with physical-KV delta did not set domainCaptureHasUnpublishedStage")
	}
	mAfterZeroNet := stage.JournalMark()

	// Tx3: K -> Z; direct FlushPendingDomainChanges(3) / FlushDomainChangesSince MUST be rejected!
	s2.SetState(addr, slotK, valZ)
	if err := s2.FlushPendingDomainChanges(3); err == nil {
		t.Fatal("R20-P1-03: direct FlushPendingDomainChanges succeeded while zero-row stage held physical-KV delta")
	}
	if err := s2.FlushDomainChangesSince(mAfterZeroNet, 3); err == nil {
		t.Fatal("R20-P1-03: direct FlushDomainChangesSince succeeded while zero-row stage held physical-KV delta")
	}

	// Continue properly through the stage: Tx3 (X->Z), Tx4 (Z->T), then FlushFinal!
	if err := stage.FlushOrdinal(mAfterZeroNet, 1); err != nil {
		t.Fatal(err)
	}
	mAfterZ := stage.JournalMark()
	s2.SetState(addr, slotK, valT)
	if err := stage.FlushOrdinal(mAfterZ, 2); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}

	// Verify exact AsOf values across every txNum in block 2!
	for _, tc := range []struct {
		txNum uint64
		want  tcommon.Hash
	}{
		{txNum: 2, want: valX},
		{txNum: 3, want: valZ},
		{txNum: 4, want: valT},
		{txNum: 5, want: valT},
	} {
		got, ok, err := rawdb.ReadStateKVAsOfTxNum(disk, addr, 0, kvdomains.ContractStorage, rowKey[:], tc.txNum, 5)
		if err != nil || !ok || !bytes.Equal(got, tc.want[:]) {
			t.Fatalf("R20-P1-03: AsOf(txNum=%d)=(%x,%v,%v), want (%x,true,nil)", tc.txNum, got, ok, err, tc.want)
		}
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

type r21TagWriter struct {
	ethdb.KeyValueWriter
	Tag any
}

type r21MapWriter map[string][]byte

func (m r21MapWriter) Put(key []byte, value []byte) error {
	m[string(key)] = bytes.Clone(value)
	return nil
}

func (m r21MapWriter) Delete(key []byte) error {
	delete(m, string(key))
	return nil
}

type r21FuncWriter struct {
	ethdb.KeyValueWriter
	Hook func()
}

// Round-21 R20-P2-01: compareKVWriters MUST never panic on comparable structs
// holding uncomparable dynamic interface fields (e.g. Tag: []byte{1}), MUST
// compare named map writers by runtime map pointer identity, and MUST fail
// closed (kvWriterUnknown) on uncomparable func/distinct-slice wrappers for
// both stale-writer guards and row continuations.
func TestRound21_R20P201_CompareKVWritersPanicFreeAndFailClosedOnUncomparable(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	b1 := disk.NewBatch()
	b2 := disk.NewBatch()

	tagSlice := []byte{1}
	tagSliceOther := []byte{2}
	tw1 := r21TagWriter{KeyValueWriter: b1, Tag: tagSlice}
	tw1Copy := r21TagWriter{KeyValueWriter: b1, Tag: tagSlice}
	tw1DiffTag := r21TagWriter{KeyValueWriter: b1, Tag: tagSliceOther}
	tw2 := r21TagWriter{KeyValueWriter: b2, Tag: tagSlice}
	if got := compareKVWriters(tw1, tw1Copy); got != kvWriterSame {
		t.Fatalf("R20-P2-01: identical tag writer compare=%v, want kvWriterSame", got)
	}
	if got := compareKVWriters(tw1, tw2); got != kvWriterDifferent {
		t.Fatalf("R20-P2-01: distinct backing tag writers compare=%v, want kvWriterDifferent", got)
	}
	if got := compareKVWriters(tw1, tw1DiffTag); got != kvWriterUnknown {
		t.Fatalf("R20-P2-01: same backing + distinct slice tag compare=%v, want kvWriterUnknown", got)
	}

	mw1 := make(r21MapWriter)
	mw2 := make(r21MapWriter)
	if got := compareKVWriters(mw1, mw1); got != kvWriterSame {
		t.Fatalf("R20-P2-01: same map writer compare=%v, want kvWriterSame", got)
	}
	if got := compareKVWriters(mw1, mw2); got != kvWriterDifferent {
		t.Fatalf("R20-P2-01: distinct map writers compare=%v, want kvWriterDifferent", got)
	}

	fw1 := r21FuncWriter{KeyValueWriter: b1, Hook: func() {}}
	fw2 := r21FuncWriter{KeyValueWriter: b2, Hook: func() {}}
	if got := compareKVWriters(fw1, fw1); got != kvWriterUnknown {
		t.Fatalf("R20-P2-01: func writer compare=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(fw1, fw2); got != kvWriterDifferent {
		t.Fatalf("R20-P2-01: distinct-backing func writers compare=%v, want kvWriterDifferent", got)
	}
	fw1SameBacking := r21FuncWriter{KeyValueWriter: b1, Hook: func() {}}
	if got := compareKVWriters(fw1, fw1SameBacking); got != kvWriterUnknown {
		t.Fatalf("R20-P2-01: same-backing func writers compare=%v, want kvWriterUnknown", got)
	}

	// End-to-end checks: row continuation with Tag: []byte{1} (no panic!), named map writer stale rejection,
	// and fail-closed unknown identity on func writer!
	addr := testAddr(0xdb)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}

	// 1. Tag wrapper with []byte{1}: row continuation succeeds without panicking, and distinct slice tag fails closed!
	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	stTag1, err := s2.BeginDomainChangeStageWithConfig(tw1, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addr, 10)
	if err := stTag1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stTag1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mTag := stTag1.JournalMark()
	if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(tw1DiffTag, txRange, mTag, rowCfg); err == nil {
		t.Fatal("R20-P2-01: row continuation with unknown-identity slice tag succeeded instead of failing closed")
	}
	if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(tw1Copy, txRange, mTag, rowCfg); err != nil {
		t.Fatalf("R20-P2-01: row continuation with identical Tag:[]byte{1} failed: %v", err)
	}

	// 2. Named map writer: same map allows row continuation AND is rejected when stale; distinct map allowed!
	s3, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	snap3 := s3.Snapshot()
	stMap1, err := s3.BeginDomainChangeStageWithConfig(mw1, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	s3.AddBalance(addr, 10)
	if err := stMap1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stMap1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := s3.BeginDomainChangeStageFromMarkWithConfig(mw1, txRange, stMap1.JournalMark(), rowCfg); err != nil {
		t.Fatalf("R20-P2-01: row continuation on same map writer failed: %v", err)
	}
	s3.RevertToSnapshot(snap3)
	if _, err := s3.BeginDomainChangeStageFromMarkWithConfig(mw1, txRange, 0, rowCfg); err == nil {
		t.Fatal("R20-P2-01: stale map writer mw1 bypassed rejection after rollback")
	}
	if _, err := s3.BeginDomainChangeStageFromMarkWithConfig(mw2, txRange, 0, rowCfg); err != nil {
		t.Fatalf("R20-P2-01: fresh distinct map writer mw2 rejected: %v", err)
	}

	// 3. Func writer: row continuation fails closed AND stale rollback rejects same-backing func writer!
	s4, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	snap4 := s4.Snapshot()
	stFunc1, err := s4.BeginDomainChangeStageWithConfig(fw1, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	s4.AddBalance(addr, 10)
	if err := stFunc1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stFunc1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	if _, err := s4.BeginDomainChangeStageFromMarkWithConfig(fw1, txRange, stFunc1.JournalMark(), rowCfg); err == nil {
		t.Fatal("R20-P2-01: row continuation on uncomparable func writer succeeded instead of failing closed")
	}
	s4.RevertToSnapshot(snap4)
	if _, err := s4.BeginDomainChangeStageFromMarkWithConfig(fw1SameBacking, txRange, 0, rowCfg); err == nil {
		t.Fatal("R20-P2-01: stale func writer with same backing bypassed rejection after rollback")
	}
	if _, err := s4.BeginDomainChangeStageFromMarkWithConfig(disk.NewBatch(), txRange, 0, rowCfg); err != nil {
		t.Fatalf("R20-P2-01: fresh distinct batch after stale func writer rejected: %v", err)
	}
}

// Round-21 R20-P2-02: SetDomainChangeSetWriterRange(nil) MUST preserve active
// pre-checkpoint no-journal touches (Part A) AND keep a surviving checkpoint's
// ownership baseline visible throughout writer-disabled intervals including
// Copy() and unbound CreateAccount generation allocation (Part B).
func TestRound21_R20P202_NilWriterPreservesPreCheckpointNoJournalAndPostCheckpointOccupancy(t *testing.T) {
	t.Run("A_pre_checkpoint_no_journal_preserved_across_nil_writer", func(t *testing.T) {
		addr := testAddr(0xdc)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.AddAllowanceFinalReward(addr, 50)
		// Disable writer BEFORE any checkpoint is published -> active no-journal touch MUST survive!
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
		if len(s2.domainChangeNoJournalAccounts) != 1 {
			t.Fatalf("R20-P2-02(A): nil writer dropped pre-checkpoint no-journal reward, len=%d", len(s2.domainChangeNoJournalAccounts))
		}
		stage, err := s2.BeginDomainChangeStageFromMark(disk, txRange, 0)
		if err != nil {
			t.Fatalf("R20-P2-02(A): FromMark(0) failed: %v", err)
		}
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if r2 == r1 {
			t.Fatal("R20-P2-02(A): pre-checkpoint reward was lost across nil writer reset")
		}
		sCheck, err := New(r2, db)
		if err != nil {
			t.Fatal(err)
		}
		if got := sCheck.GetAllowance(addr); got != 50 {
			t.Fatalf("R20-P2-02(A): committed allowance=%d, want 50", got)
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
	})

}

// Round-21 R20-P2-04: Compatibility commit capture (SetDomainChangeSetWriterRange)
// over an existing written checkpoint MUST be rejected at Commit; SetDomainChangeTxNum
// below cp.lastTxNum MUST be rejected; and implicit BeginDomainChangeJournalCapture
// onto a different writer over a row checkpoint MUST fail closed at flush & commit.
func TestRound21_R20P204_CompatCommitCaptureBlockedOverWrittenCheckpointAndTxNumGuarded(t *testing.T) {
	setupBlock1 := func(t *testing.T, addr tcommon.Address) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		b1Hash := tcommon.Hash{31: 1}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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
		return disk, db, r1
	}

	t.Run("A_compat_commit_capture_rejected_over_written_row_checkpoint", func(t *testing.T) {
		addr := testAddr(0xe1)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupBlock1(t, addr)

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.AddBalance(addr, 10)
		if err := s2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		// Switch to compatibility commit capture over written same-block checkpoint!
		s2.SetDomainChangeSetWriterRange(disk, 2, b2Hash, 2, 5)
		s2.AddBalance(addr, 10)
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R20-P2-04(A): compatibility Commit succeeded over written journal checkpoint")
		}
	})

	t.Run("B_SetDomainChangeTxNum_below_checkpoint_lastTxNum_blocked", func(t *testing.T) {
		addr := testAddr(0xe2)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupBlock1(t, addr)

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.AddBalance(addr, 10)
		if err := s2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		mAfter := s2.DomainChangeJournalMark()
		s2.SetDomainChangeTxNum(2) // decreasing below checkpoint lastTxNum=3!
		s2.AddBalance(addr, 10)
		if err := s2.FlushDomainChangesSince(mAfter, 4); err == nil {
			t.Fatal("R20-P2-04(B): FlushDomainChangesSince succeeded after invalid SetDomainChangeTxNum(2) < 3")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R20-P2-04(B): Commit succeeded after invalid SetDomainChangeTxNum(2) < 3")
		}
	})

	t.Run("C_implicit_journal_capture_different_writer_over_row_checkpoint_blocked", func(t *testing.T) {
		addr := testAddr(0xe3)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk, db, r1 := setupBlock1(t, addr)

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		w1 := disk.NewBatch()
		w2 := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(w1, 2, b2Hash, 2, 5)
		s2.AddBalance(addr, 10)
		if err := s2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		mAfter := s2.DomainChangeJournalMark()
		// Implicit restart onto DIFFERENT writer w2 over row checkpoint on w1 MUST latch implicitInitErr!
		s2.BeginDomainChangeJournalCapture(w2, 2, b2Hash, 2, 5)
		s2.AddBalance(addr, 10)
		if err := s2.FlushDomainChangesSince(mAfter, 4); err == nil {
			t.Fatal("R20-P2-04(C): FlushDomainChangesSince succeeded after implicit row-checkpoint writer switch")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R20-P2-04(C): Commit succeeded after implicit row-checkpoint writer switch")
		}
	})
}

// Round-21 R20-P2-05: (A) Real flush marks below the accepted flushedJournalMark
// MUST be rejected (both in stage.FlushOrdinal and direct FlushDomainChangesSince)
// while raw preview collectDomainChangesSince remains permitted; (B) out-of-range
// stage ordinals (txNum > stage.tx.EndTxNum) MUST be rejected before mutating
// state capture range or pending rows.
func TestRound21_R20P205_EarlierFlushMarkRejectedAndOutOfRangeStageOrdinalRejected(t *testing.T) {
	t.Run("A_earlier_flush_mark_rejected_while_raw_preview_allowed", func(t *testing.T) {
		for _, rowMode := range []bool{false, true} {
			modeName := "packed_stage"
			if rowMode {
				modeName = "direct_row"
			}
			t.Run(modeName, func(t *testing.T) {
				addr := testAddr(0xe4)
				b1Hash := tcommon.Hash{31: 1}
				b2Hash := tcommon.Hash{31: 2}
				disk := ethrawdb.NewMemoryDatabase()
				db := NewDatabase(disk)
				t.Cleanup(func() { _ = db.Close() })

				s1, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}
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

				s2, err := New(r1, db)
				if err != nil {
					t.Fatal(err)
				}
				txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
				var mPublished int
				if rowMode {
					s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
					s2.AddBalance(addr, 10) // 100 -> 110
					if err := s2.FlushDomainChangesSince(0, 2); err != nil {
						t.Fatal(err)
					}
					mPublished = s2.DomainChangeJournalMark()
					if err := s2.BeginDomainChangeJournalCaptureFromMark(disk, 2, b2Hash, 2, 5, mPublished); err != nil {
						t.Fatal(err)
					}
					s2.AddBalance(addr, 10) // 110 -> 120
					// Earlier mark 0 < mPublished MUST be rejected for real publication!
					if err := s2.FlushDomainChangesSince(0, 3); err == nil {
						t.Fatal("R20-P2-05(A): direct FlushDomainChangesSince accepted mark 0 < flushedJournalMark")
					}
					// Raw earlier-mark preview MUST remain allowed and stamp requested txNum without mutating accepted seq!
					if preview, err := s2.collectDomainChangesSince(0, 3); err != nil || len(preview) == 0 || preview[0].TxNum != 3 {
						t.Fatalf("R20-P2-05(A): raw preview collectDomainChangesSince(0,3)=(%d,%v), want nonempty txNum=3", len(preview), err)
					}
					if err := s2.FlushDomainChangesSince(mPublished, 3); err != nil {
						t.Fatalf("R20-P2-05(A): valid FlushDomainChangesSince(mPublished,3) failed: %v", err)
					}
				} else {
					stage1, err := s2.BeginDomainChangeStage(disk, txRange)
					if err != nil {
						t.Fatal(err)
					}
					s2.AddBalance(addr, 10) // 100 -> 110
					if err := stage1.FlushOrdinal(0, 0); err != nil {
						t.Fatal(err)
					}
					if err := stage1.FlushFinal(); err != nil {
						t.Fatal(err)
					}
					mPublished = stage1.JournalMark()
					stage2, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mPublished)
					if err != nil {
						t.Fatal(err)
					}
					s2.AddBalance(addr, 10) // 110 -> 120
					if err := stage2.FlushOrdinal(0, 1); err == nil {
						t.Fatal("R20-P2-05(A): stage.FlushOrdinal accepted mark 0 < flushedJournalMark")
					}
					if preview, err := s2.collectDomainChangesSince(0, 3); err != nil || len(preview) == 0 || preview[0].TxNum != 3 {
						t.Fatalf("R20-P2-05(A): raw preview collectDomainChangesSince(0,3)=(%d,%v), want nonempty txNum=3", len(preview), err)
					}
					if err := stage2.FlushOrdinal(mPublished, 1); err != nil {
						t.Fatalf("R20-P2-05(A): valid stage.FlushOrdinal(mPublished,1) failed: %v", err)
					}
					if err := stage2.FlushFinal(); err != nil {
						t.Fatal(err)
					}
				}

				r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
				if err != nil {
					t.Fatal(err)
				}
				var seqs []uint64
				if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
					seqs = append(seqs, ch.Seq)
					return true, nil
				}); err != nil {
					t.Fatal(err)
				}
				if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
					t.Fatalf("R20-P2-05(A %s): persisted seqs=%v, want [1 2]", modeName, seqs)
				}
				// Verify exact AsOf balances: tx2 == 110, tx3 == 120!
				for _, tc := range []struct {
					txNum uint64
					want  int64
				}{
					{txNum: 2, want: 110},
					{txNum: 3, want: 120},
				} {
					rawEnv, okEnv, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, addr, tc.txNum, 5)
					if err != nil || !okEnv {
						t.Fatalf("AsOf(txNum=%d) missing: ok=%v err=%v", tc.txNum, okEnv, err)
					}
					fields, err := splitStateAccountV3(rawEnv)
					if err != nil {
						t.Fatal(err)
					}
					acc, err := types.UnmarshalAccountStorageCoreV4(fields.accountProto, addr)
					if err != nil {
						t.Fatal(err)
					}
					if acc.Balance() != tc.want {
						t.Fatalf("R20-P2-05(A %s): AsOf(txNum=%d) balance=%d, want %d", modeName, tc.txNum, acc.Balance(), tc.want)
					}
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
			})
		}
	})

	t.Run("B_out_of_range_stage_ordinal_rejected_without_mutating_state", func(t *testing.T) {
		addr := testAddr(0xe5)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		stage, err := s2.BeginDomainChangeStage(disk, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		})
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addr, 10)
		// Ordinal 4 -> txNum = 2 + 4 = 6 > EndTxNum (5) -> MUST fail without widening endTxNum or buffering!
		if err := stage.FlushOrdinal(0, 4); err == nil {
			t.Fatal("R20-P2-05(B): FlushOrdinal accepted ordinal=4 (txNum=6 > endTxNum=5)")
		}
		if s2.changeSet.endTxNum != 5 || len(stage.pending) != 0 {
			t.Fatalf("R20-P2-05(B): rejected FlushOrdinal mutated capture state: endTxNum=%d pending=%d", s2.changeSet.endTxNum, len(stage.pending))
		}
		// Valid ordinal 1 (txNum=3 <= 5) succeeds cleanly!
		if err := stage.FlushOrdinal(0, 1); err != nil {
			t.Fatalf("R20-P2-05(B): valid FlushOrdinal(0,1) failed after out-of-range rejection: %v", err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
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
	})
}

// Round-21 R20-P2-06: Continuing a packed block onto a fresh writer W2 with an
// empty suffix MUST republish/return the retained packed prefix onto W2 (for
// both FlushFinal and CollectFinal) so discarding W1 and committing W2 never
// loses block history, and W1 is marked stale once ownership transfers to W2.
func TestRound21_R20P206_EmptyPackedContinuationTransfersPrefixToFreshWriter(t *testing.T) {
	for _, useCollect := range []bool{false, true} {
		subName := "FlushFinal"
		if useCollect {
			subName = "CollectFinal"
		}
		t.Run(subName, func(t *testing.T) {
			addr := testAddr(0xe6)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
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

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
			w1 := disk.NewBatch()
			stage1, err := s2.BeginDomainChangeStage(w1, txRange)
			if err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addr, 10) // 100 -> 110
			if err := stage1.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage1.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			mPublished := stage1.JournalMark()

			// Continue onto fresh w2 with ZERO new changes; Commit BEFORE FlushFinal/CollectFinal MUST be rejected (R21-P2-05)!
			w2 := disk.NewBatch()
			stage2, err := s2.BeginDomainChangeStageFromMark(w2, txRange, mPublished)
			if err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushOrdinal(mPublished, 1); err != nil {
				t.Fatal(err)
			}
			if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
				t.Fatalf("R21-P2-05(%s): Commit succeeded before pending empty-suffix packed transfer executed onto w2", subName)
			}
			if useCollect {
				changes, pubCfg, release, ok, err := stage2.CollectFinal()
				if err != nil || !ok || len(changes) != 1 {
					t.Fatalf("R20-P2-06(CollectFinal): got (len=%d,ok=%v,err=%v), want (1,true,nil)", len(changes), ok, err)
				}
				if err := NewStateDomainChangeRunner(w2, pubCfg).PublishStateDomainChangeBlock(changes); err != nil {
					if release != nil {
						release()
					}
					t.Fatal(err)
				}
				if release != nil {
					release()
				}
			} else {
				if err := stage2.FlushFinal(); err != nil {
					t.Fatalf("R20-P2-06(FlushFinal): %v", err)
				}
			}
			// Superseded w1 MUST now be marked stale for block 2!
			if !s2.hasStalePublishedWriter(2, w1) {
				t.Fatalf("R20-P2-06(%s): superseded writer w1 was not recorded stale after ownership transfer to w2", subName)
			}
			// Discard w1 (do NOT call w1.Write()); commit state and flush ONLY w2 (containing packed block + StateTxRange)!
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := w2.Write(); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
				count++
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if count != 1 {
				t.Fatalf("R20-P2-06(%s): expected 1 persisted block-2 row from w2 after discarding w1, got %d", subName, count)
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
				t.Fatalf("R20-P2-06(%s): unwind=%s err=%v want=%s", subName, uParent.Hex(), err, r1.Hex())
			}
			if rebuiltParent, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuiltParent != r1 {
				t.Fatalf("post-unwind RebuildMuHash=%s err=%v want=%s", rebuiltParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-21 R20-P3-01: applyCurrentPendingToOverlay MUST materialize surviving
// lower-layer storage slots through the rollback-aware effective iterator so
// promoting a post-rollback raw preview never imports rolled-back unpublished
// slots (X) from invalidated local flushedStorageSlotsByAddrGen, across
// promotion, temp rewind, and restore.
func TestRound21_R20P301_OverlaySlotMaterializationExcludesRevertedUnpublishedSlots(t *testing.T) {
	addr := testAddr(0xe7)
	other := testAddr(0xe8)
	slotP := tcommon.Hash{31: 0x11}
	slotY := tcommon.Hash{31: 0x12}
	slotX := tcommon.Hash{31: 0x22}
	valP := tcommon.Hash{31: 0xaa}
	valY := tcommon.Hash{31: 0xad}
	valX := tcommon.Hash{31: 0xbb}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x61}, 32), Version: 1}
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta)
	s1.CreateAccount(other, corepb.AccountType_Normal)
	s1.AddBalance(other, 100)
	addrHash, _, _ := s1.resolveStorageLayout(addr)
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
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
	// Step 1: Publish BOTH slot P and surviving positive-control slot Y for addr.
	stage1, err := s2.BeginDomainChangeStage(disk, txRange)
	if err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, slotP, valP)
	s2.SetState(addr, slotY, valY)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mPub := stage1.JournalMark()
	snapPub := s2.Snapshot()

	// Step 2: Buffer distinct slot X in an unpublished stage, then revert to snapPub!
	stageBuf, err := s2.BeginDomainChangeStageFromMark(disk, txRange, mPub)
	if err != nil {
		t.Fatal(err)
	}
	s2.SetState(addr, slotX, valX)
	if err := stageBuf.FlushOrdinal(mPub, 1); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snapPub)
	if !s2.captureInvalidatedByRollback() {
		t.Fatal("expected rollback invalidation active after reverting unpublished stage")
	}

	// Step 3: Clear P via its optimized physical key, collect raw preview at mPub,
	// then advance to an adjacent preview mark so the first preview promotes into collectedOverlay!
	optP := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slotP)
	optNewVal := tcommon.Hash{31: 0xcc}
	if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optP, optNewVal[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := s2.collectDomainChangesSince(mPub, 3); err != nil {
		t.Fatal(err)
	}
	mNext := s2.journal.length()
	s2.AddBalance(other, 5)
	if _, err := s2.collectDomainChangesSince(mNext, 4); err != nil {
		t.Fatal(err)
	}

	ag := flushedAddrGenKey{addr: addr, gen: 0}
	skX := flushedStorageSlotKey{addr: addr, gen: 0, slot: slotX}
	skP := flushedStorageSlotKey{addr: addr, gen: 0, slot: slotP}
	skY := flushedStorageSlotKey{addr: addr, gen: 0, slot: slotY}
	ov := s2.changeSet.collectedOverlay
	if ov == nil {
		t.Fatal("R20-P3-01: expected promoted collectedOverlay after adjacent preview")
	}
	effectiveSlots := func(curOv *domainChangeCollectedOverlay) map[flushedStorageSlotKey]struct{} {
		res := make(map[flushedStorageSlotKey]struct{})
		if err := s2.forEachEffectiveFlushedStorageSlotInAddrGen(curOv, ag, func(sk flushedStorageSlotKey, _ tcommon.Hash) error {
			res[sk] = struct{}{}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return res
	}
	checkMembership := func(phase string, curOv *domainChangeCollectedOverlay, wantP, wantX, wantY bool) {
		t.Helper()
		eff := effectiveSlots(curOv)
		_, gotP := eff[skP]
		_, gotX := eff[skX]
		_, gotY := eff[skY]
		if gotP != wantP || gotX != wantX || gotY != wantY {
			t.Fatalf("R20-P3-01 (%s): effective slots (P=%v,X=%v,Y=%v), want (%v,%v,%v)", phase, gotP, gotX, gotY, wantP, wantX, wantY)
		}
		if curOv != nil {
			if _, cleared := curOv.storageSlotsCleared[ag]; cleared {
				_, inPrimP := curOv.storageSlots[skP]
				_, inPrimX := curOv.storageSlots[skX]
				_, inPrimY := curOv.storageSlots[skY]
				_, inSecP := curOv.storageSlotsByAG[ag][skP]
				_, inSecX := curOv.storageSlotsByAG[ag][skX]
				_, inSecY := curOv.storageSlotsByAG[ag][skY]
				if inPrimP != wantP || inPrimX != wantX || inPrimY != wantY || inSecP != wantP || inSecX != wantX || inSecY != wantY {
					t.Fatalf("R20-P3-01 (%s): overlay maps prim=(%v,%v,%v) sec=(%v,%v,%v), want (%v,%v,%v)",
						phase, inPrimP, inPrimX, inPrimY, inSecP, inSecX, inSecY, wantP, wantX, wantY)
				}
			}
		}
	}
	// Promoted: P=absent, X=absent, Y=present (positive control!).
	if _, cleared := ov.storageSlotsCleared[ag]; !cleared {
		t.Fatal("R20-P3-01: expected promoted overlay to materialize lower-layer slots with storageSlotsCleared[ag] present")
	}
	checkMembership("promoted", ov, false, false, true)

	// Temp-rewound to mPub: len(saved) > 0, P=present, X=absent, Y=present!
	saved, _ := s2.tempRewindOverlayToMark(ov, mPub)
	if len(saved) == 0 {
		t.Fatal("R20-P3-01: expected non-empty temp-rewound frames at mPub")
	}
	checkMembership("rewound", ov, true, false, true)

	// Restored: P=absent, X=absent, Y=present!
	restoreTempRewoundOverlay(ov, saved, nil)
	if _, cleared := ov.storageSlotsCleared[ag]; !cleared {
		t.Fatal("R20-P3-01: expected restored overlay to restore storageSlotsCleared[ag]")
	}
	checkMembership("restored", ov, false, false, true)
}

// Round-21 R20-P3-02: Repeated packed finalizations on a growing block prefix
// MUST retain an owned immutable packed prefix and clone ONLY the new suffix so
// per-FlushFinal checkpoint work scales linearly O(N) instead of O(N^2).
func TestRound21_R20P302_RepeatedPackedFinalizationsCloneOnlyNewSuffixLinearly(t *testing.T) {
	run := func(t *testing.T, n int) uint64 {
		t.Helper()
		addr := testAddr(0xe9)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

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
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: uint64(n + 10)}
		var flushFinalVisits uint64
		mark := 0
		for i := 0; i < n; i++ {
			var stage *DomainChangeStage
			if i == 0 {
				stage, err = s2.BeginDomainChangeStage(disk, txRange)
			} else {
				stage, err = s2.BeginDomainChangeStageFromMark(disk, txRange, mark)
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte(fmt.Sprintf("pk-%04d", i)), []byte("v")); err != nil {
				t.Fatal(err)
			}
			if err := stage.FlushOrdinal(mark, uint64(i)); err != nil {
				t.Fatal(err)
			}
			// Measure strictly FlushFinal's checkpoint delta + packed-suffix cloning work!
			s2.changeSet.checkpointWorkVisits = 0
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			flushFinalVisits += s2.changeSet.checkpointWorkVisits
			mark = stage.JournalMark()
		}
		if len(s2.domainPublishCheckpoint.packedRows) != n {
			t.Fatalf("R20-P3-02: packedRows len=%d, want %d", len(s2.domainPublishCheckpoint.packedRows), n)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: uint64(n + 10)})
		if err != nil {
			t.Fatal(err)
		}
		var seqCount uint64
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, uint64(n+10), func(ch *rawdb.StateDomainChange) (bool, error) {
			seqCount++
			if ch.Seq != seqCount {
				t.Fatalf("R20-P3-02: persisted row seq=%d, want %d", ch.Seq, seqCount)
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if int(seqCount) != n {
			t.Fatalf("R20-P3-02: persisted row count=%d, want %d", seqCount, n)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: uint64(n + 10)},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		return flushFinalVisits
	}
	w40 := run(t, 40)
	w160 := run(t, 160)
	// Quadratic N(N+1)/2 would be ~16x (12,880+ vs 820+); linear O(N) is ~4x!
	if w40 == 0 || w160 > w40*5 || w160 > 160*6 {
		t.Fatalf("R20-P3-02: repeated packed FlushFinal checkpoint work scaled super-linearly: N=40 (%d) N=160 (%d)", w40, w160)
	}
}

// Round-21 R20-P3-03: V0 colliding reverse index MUST (A) compact sparse
// singleton buckets to cap 1 with direct O(1) legacySingleton lookup & drop the
// heap, and (B) bound lazy legacyMaxHeap retention during repeated insert+revert
// loops without requiring intermediate maxLegacySlot queries.
func TestRound21_R20P303_V0SparseSingletonCompactionAndRevertHeapRetentionBounded(t *testing.T) {
	t.Run("A_sparse_singleton_compacts_to_cap1_and_uses_direct_singleton_lookup", func(t *testing.T) {
		const n = 160
		addr := testAddr(0xea)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x71}, 32), Version: 0}
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaV0)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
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
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 500)
		slots := make([]tcommon.Hash, n)
		for i := 0; i < n; i++ {
			binary.BigEndian.PutUint32(slots[i][12:16], uint32(i+1))
			slots[i][31] = 0x5a
			s2.SetState(addr, slots[i], tcommon.Hash{31: byte(i + 1)})
		}
		rowKey := s2.LegacyTVMStorageRowKey(addr, slots[0])
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		obj := s2.stateObjects[addr]
		if obj == nil || obj.dirtyStoragePhysIdx == nil {
			t.Fatal("missing contract stateObject or dirtyStoragePhysIdx after V0 flush")
		}
		idx := obj.dirtyStoragePhysIdx
		if len(idx.legacyByRow[rowKey]) != n || idx.legacyByRowCap[rowKey] != n {
			t.Fatalf("expected initial bucket (len=%d,cap=%d), got (%d,%d)", n, n, len(idx.legacyByRow[rowKey]), idx.legacyByRowCap[rowKey])
		}
		// Warm heap via maxLegacySlot, then clear n-1 slots via optimized physical writes!
		var warmupVisits uint64
		if gotMax, ok := idx.maxLegacySlot(rowKey, &warmupVisits); !ok || gotMax != slots[n-1] {
			t.Fatalf("warmup maxLegacySlot=(%s,%v), want (%s,true)", gotMax.Hex(), ok, slots[n-1].Hex())
		}
		for i := n - 1; i >= 1; i-- {
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slots[i])
			optV := tcommon.Hash{31: 0xef}
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK, optV[:]); err != nil {
				t.Fatal(err)
			}
		}
		if len(idx.legacyByRow[rowKey]) != 1 {
			t.Fatalf("R20-P3-03(A): expected 1 surviving alias, got %d", len(idx.legacyByRow[rowKey]))
		}
		if idx.legacyByRowCap[rowKey] != 1 {
			t.Fatalf("R20-P3-03(A): sparse singleton bucket cap=%d, want 1", idx.legacyByRowCap[rowKey])
		}
		if gotSing, ok := idx.legacySingleton[rowKey]; !ok || gotSing != slots[0] {
			t.Fatalf("R20-P3-03(A): legacySingleton=(%s,%v), want (%s,true)", gotSing.Hex(), ok, slots[0].Hex())
		}
		if len(idx.legacyMaxHeap[rowKey]) != 0 {
			t.Fatalf("R20-P3-03(A): singleton bucket retained non-empty heap len=%d", len(idx.legacyMaxHeap[rowKey]))
		}
		// Repeatedly update & flush the single surviving alias -> O(1) direct singleton lookup every time!
		s2.changeSet.v0AliasVisits = 0
		for i := 0; i < 100; i++ {
			mStep := s2.DomainChangeJournalMark()
			var v tcommon.Hash
			binary.BigEndian.PutUint32(v[28:32], uint32(0x2000+i))
			s2.SetState(addr, slots[0], v)
			if err := s2.FlushDomainChangesSince(mStep, uint64(3+i)); err != nil {
				t.Fatal(err)
			}
			var singleVisits uint64
			if gotMax, ok := idx.maxLegacySlot(rowKey, &singleVisits); !ok || gotMax != slots[0] || singleVisits != 1 {
				t.Fatalf("R20-P3-03(A): singleton lookup i=%d got (%s,%v,visits=%d), want (%s,true,1)", i, gotMax.Hex(), ok, singleVisits, slots[0].Hex())
			}
		}
	})

	t.Run("B_lazy_heap_retention_bounded_during_repeated_revert_loop", func(t *testing.T) {
		addr := testAddr(0xeb)
		b1Hash := tcommon.Hash{31: 1}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x72}, 32), Version: 0}
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaV0)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		b2Hash := tcommon.Hash{31: 2}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 10)
		var slots [3]tcommon.Hash
		for i := 0; i < 3; i++ {
			binary.BigEndian.PutUint32(slots[i][12:16], uint32(i+1))
			slots[i][31] = 0x6b
		}
		s2.SetState(addr, slots[0], tcommon.Hash{31: 1})
		s2.SetState(addr, slots[1], tcommon.Hash{31: 2})
		rowKey := s2.LegacyTVMStorageRowKey(addr, slots[0])
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		obj := s2.stateObjects[addr]
		if obj == nil || obj.dirtyStoragePhysIdx == nil {
			t.Fatal("missing contract stateObject or dirtyStoragePhysIdx after V0 flush")
		}
		idx := obj.dirtyStoragePhysIdx
		// Warm lazy heap with 2 live colliding aliases.
		if gotMax, ok := idx.maxLegacySlot(rowKey, nil); !ok || gotMax != slots[1] {
			t.Fatalf("initial maxLegacySlot=(%s,%v), want (%s,true)", gotMax.Hex(), ok, slots[1].Hex())
		}
		// Repeat 200x insert + revert WITHOUT calling maxLegacySlot in between!
		for i := 0; i < 200; i++ {
			snap := s2.Snapshot()
			s2.SetState(addr, slots[2], tcommon.Hash{31: byte(i + 10)})
			s2.RevertToSnapshot(snap)
		}
		if heapLen, heapCap := len(idx.legacyMaxHeap[rowKey]), cap(idx.legacyMaxHeap[rowKey]); heapLen >= 32 || heapCap >= 32 {
			t.Fatalf("R20-P3-03(B): lazy heap retained (len=%d,cap=%d) across 200 reverts (live=2), want both < 32", heapLen, heapCap)
		}
		if gotMax, ok := idx.maxLegacySlot(rowKey, nil); !ok || gotMax != slots[1] {
			t.Fatalf("R20-P3-03(B): post-revert-loop maxLegacySlot=(%s,%v), want (%s,true)", gotMax.Hex(), ok, slots[1].Hex())
		}
	})

	t.Run("C_R21P301_descending_max_pops_shrink_heap_backing_capacity", func(t *testing.T) {
		const n = 160
		addr := testAddr(0xec)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		metaV0 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x73}, 32), Version: 0}
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, metaV0)
		addrHash, _, _ := s1.resolveStorageLayout(addr)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 500)
		slots := make([]tcommon.Hash, n)
		for i := 0; i < n; i++ {
			binary.BigEndian.PutUint32(slots[i][12:16], uint32(i+1))
			slots[i][31] = 0x7c
			s2.SetState(addr, slots[i], tcommon.Hash{31: byte(i + 1)})
		}
		rowKey := s2.LegacyTVMStorageRowKey(addr, slots[0])
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		obj := s2.stateObjects[addr]
		if obj == nil || obj.dirtyStoragePhysIdx == nil {
			t.Fatal("missing contract stateObject or dirtyStoragePhysIdx")
		}
		idx := obj.dirtyStoragePhysIdx
		if gotMax, ok := idx.maxLegacySlot(rowKey, nil); !ok || gotMax != slots[n-1] {
			t.Fatalf("initial maxLegacySlot=(%s,%v), want (%s,true)", gotMax.Hex(), ok, slots[n-1].Hex())
		}
		// Remove current max alias one by one down to 2 live aliases, calling maxLegacySlot after each!
		for i := n - 1; i >= 2; i-- {
			optK := appendOptimizedStorageRowKeyWithAddrHash(nil, addrHash, slots[i])
			optV := tcommon.Hash{31: 0xef}
			if err := s2.SetAccountKV(addr, kvdomains.ContractStorage, optK, optV[:]); err != nil {
				t.Fatal(err)
			}
			if gotMax, ok := idx.maxLegacySlot(rowKey, nil); !ok || gotMax != slots[i-1] {
				t.Fatalf("R21-P3-01: after removing i=%d maxLegacySlot=(%s,%v), want (%s,true)", i, gotMax.Hex(), ok, slots[i-1].Hex())
			}
		}
		if len(idx.legacyByRow[rowKey]) != 2 {
			t.Fatalf("R21-P3-01: expected 2 live aliases, got %d", len(idx.legacyByRow[rowKey]))
		}
		if heapCap := cap(idx.legacyMaxHeap[rowKey]); heapCap >= 32 {
			t.Fatalf("R21-P3-01: descending max-pops retained oversized legacyMaxHeap cap=%d for 2 live aliases, want < 32", heapCap)
		}
	})
}

type r22FailOnNthPutWriter struct {
	ethdb.KeyValueWriter
	putCount int
	failAt   int
	enabled  bool
}

func (w *r22FailOnNthPutWriter) Put(key []byte, value []byte) error {
	w.putCount++
	if w.enabled && w.putCount == w.failAt {
		return errors.New("injected Put failure")
	}
	return w.KeyValueWriter.Put(key, value)
}

type r22AltWrapper struct {
	Inner ethdb.KeyValueWriter
	Label string
}

func (w r22AltWrapper) Put(key []byte, value []byte) error { return w.Inner.Put(key, value) }
func (w r22AltWrapper) Delete(key []byte) error            { return w.Inner.Delete(key) }

// Round-22 R21-P1-01: Implicit restarts (BeginDomainChangeStage and
// BeginDomainChangeJournalCapture) MUST enforce domainCapturePublishedNoJournal
// and restore/protect meaningful zero-row checkpoints, AND RevertToSnapshot
// crossing a surviving checkpoint's publishedMark while the writer is disabled
// MUST latch domainCaptureRevertedPastAccepted.
func TestRound22_R21P101_ImplicitRestartAndDisabledWriterRollbackProtectPublishedNoJournal(t *testing.T) {
	t.Run("A_zero_net_finalized_no_journal_blocks_implicit_stage_and_journal_replay", func(t *testing.T) {
		addrA := testAddr(0xed)
		addrB := testAddr(0xee)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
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
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		stage1, err := s2.BeginDomainChangeStage(disk, txRange)
		if err != nil {
			t.Fatal(err)
		}
		// Net-zero (+50 no-journal, -50 journaled): 0 emitted rows, publishedMark=1, domainCapturePublishedNoJournal=true.
		s2.AddAllowanceFinalReward(addrA, 50)
		s2.SetAllowance(addrA, 0)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		if s2.domainPublishCheckpoint.hasWrittenRows || s2.domainPublishCheckpoint.publishedMark != 1 {
			t.Fatalf("expected zero-row checkpoint at mark 1, got %+v", s2.domainPublishCheckpoint)
		}
		// Implicit BeginDomainChangeStage MUST be rejected (cannot replay journal entry 0 with prev=50!).
		w2 := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStage(w2, txRange); err == nil {
			t.Fatal("R21-P1-01(A): implicit BeginDomainChangeStage succeeded over finalized zero-net no-journal checkpoint")
		}
		// Implicit BeginDomainChangeJournalCapture MUST preserve flushedJournalMark=1 and reject mark 0 replay!
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 6)
		if s2.changeSet.flushedJournalMark != 1 {
			t.Fatalf("R21-P1-01(A): implicit BeginDomainChangeJournalCapture reset flushedJournalMark=%d, want 1", s2.changeSet.flushedJournalMark)
		}
		if err := s2.FlushDomainChangesSince(0, 3); err == nil {
			t.Fatal("R21-P1-01(A): implicit BeginDomainChangeJournalCapture allowed FlushDomainChangesSince(0, 3) fabricating prev=50->0")
		}
		// Valid suffix mutation on B from mark 1 succeeds cleanly with 0 fabricated rows for A!
		s2.AddBalance(addrB, 20)
		if err := s2.FlushDomainChangesSince(1, 3); err != nil {
			t.Fatalf("R21-P1-01(A): valid suffix flush failed: %v", err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
		if err != nil {
			t.Fatal(err)
		}
		var b2Rows int
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 6, func(ch *rawdb.StateDomainChange) (bool, error) {
			b2Rows++
			if ch.Owner == addrA {
				t.Fatalf("R21-P1-01(A): fabricated history row for zero-net addrA: %+v", ch)
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if b2Rows != 1 {
			t.Fatalf("R21-P1-01(A): expected exact 1 row (for B), got %d", b2Rows)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_rollback_during_disabled_writer_latches_invalidation_and_blocks_implicit_stage", func(t *testing.T) {
		addrA := testAddr(0xef)
		addrB := testAddr(0xf0)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		stage1, err := s2.BeginDomainChangeStage(disk.NewBatch(), txRange)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddAllowanceFinalReward(addrA, 50)
		snap0 := s2.Snapshot()
		s2.AddBalance(addrB, 10)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		// Disable writer BEFORE reverting across publishedMark=1!
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
		s2.RevertToSnapshot(snap0)

		if !s2.domainCaptureRevertedPastAccepted {
			t.Fatal("R21-P1-01(B): RevertToSnapshot crossing publishedMark during disabled writer failed to latch domainCaptureRevertedPastAccepted")
		}
		if s2.domainPublishCheckpoint.valid {
			t.Fatal("R21-P1-01(B): checkpoint remained valid after revert below publishedMark")
		}
		w2 := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStage(w2, txRange); err == nil {
			t.Fatal("R21-P1-01(B): implicit BeginDomainChangeStage succeeded after disabled-writer rollback across published no-journal checkpoint")
		}
		if _, err := s2.BeginDomainChangeStageFromMark(w2, txRange, 0); err == nil {
			t.Fatal("R21-P1-01(B): FromMark(0) succeeded after disabled-writer rollback across published no-journal checkpoint")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6}); err == nil {
			t.Fatal("R21-P1-01(B): Commit succeeded after disabled-writer rollback across published no-journal checkpoint")
		}
	})

	t.Run("C_zero_row_meaningful_publishedBaseline_preserved_on_implicit_reinit", func(t *testing.T) {
		addr := testAddr(0x89)
		slotK := tcommon.Hash{31: 0x29}
		valX := tcommon.Hash{31: 0x01}
		valY := tcommon.Hash{31: 0x02}
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		meta := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x45}, 32), Version: 1}
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta)
		s1.SetState(addr, slotK, valX)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
		stage1, err := s2.BeginDomainChangeStage(disk, txRange)
		if err != nil {
			t.Fatal(err)
		}
		// Net-zero legacy storage X->Y->X: 0 written rows, non-empty publishedBaseline & publishedMark > 0.
		s2.SetState(addr, slotK, valY)
		s2.SetState(addr, slotK, valX)
		if err := stage1.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage1.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		mPub := stage1.JournalMark()
		if s2.domainPublishCheckpoint.hasWrittenRows || mPub == 0 || s2.domainPublishCheckpoint.publishedBaseline.isEmpty() {
			t.Fatalf("expected zero-row checkpoint with non-empty publishedBaseline at mark=%d, got %+v", mPub, s2.domainPublishCheckpoint)
		}
		// Implicit BeginDomainChangeStage MUST be rejected (not drop publishedBaseline/flushedJournalMark)!
		if _, err := s2.BeginDomainChangeStage(disk, txRange); err == nil {
			t.Fatal("R21-P1-01(C): implicit BeginDomainChangeStage succeeded over zero-row checkpoint with non-empty publishedBaseline")
		}
		// Implicit BeginDomainChangeJournalCapture MUST restore flushedJournalMark AND flushedPhysicalKV!
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		if s2.changeSet.flushedJournalMark != mPub || len(s2.changeSet.flushedPhysicalKV) == 0 {
			t.Fatalf("R21-P1-01(C): implicit BeginDomainChangeJournalCapture lost baseline: flushedJournalMark=%d (want %d) flushedPhysicalKV=%d",
				s2.changeSet.flushedJournalMark, mPub, len(s2.changeSet.flushedPhysicalKV))
		}
	})
}

// Round-22 R21-P1-02: Implicit re-enablement via BeginDomainChangeStage(W2)
// after SetDomainChangeSetWriterRange(nil) MUST preserve pre-checkpoint
// unconsumed no-journal touches so FlushFinal emits their required before-image.
func TestRound22_R21P102_ImplicitReenablePreservesPreCheckpointNoJournalTouches(t *testing.T) {
	addr := testAddr(0xf1)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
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

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
	s2.AddAllowanceFinalReward(addr, 50)
	if s2.journal.length() != 0 {
		t.Fatalf("expected journal length 0, got %d", s2.journal.length())
	}
	s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

	// Re-enable implicitly via BeginDomainChangeStage(W2) — MUST preserve reward touch!
	w2 := disk.NewBatch()
	stage, err := s2.BeginDomainChangeStage(w2, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	})
	if err != nil {
		t.Fatalf("R21-P1-02: implicit BeginDomainChangeStage failed: %v", err)
	}
	if len(s2.domainChangeNoJournalAccounts) != 1 {
		t.Fatalf("R21-P1-02: implicit BeginDomainChangeStage wiped preserved pre-checkpoint reward touch (len=%d)", len(s2.domainChangeNoJournalAccounts))
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Write(); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
		count++
		if ch.FlatDomain != rawdb.StateFlatDomainAccountLatest || ch.Owner != addr || !ch.PrevExists {
			t.Fatalf("R21-P1-02: unexpected row: %+v", ch)
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("R21-P1-02: expected 1 history row for preserved reward, got %d", count)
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
		t.Fatalf("R21-P1-02: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-22 R21-P1-03: Displacing a written checkpoint by switching to a
// different block height (H -> H+1 without resetJournal) MUST record the old
// checkpoint writer stale under ITS OWN height H so returning to H on W1 fails.
func TestRound22_R21P103_BlockHeightSwitchRecordsDisplacedWrittenCheckpointStale(t *testing.T) {
	addrA := testAddr(0xf2)
	addrB := testAddr(0xf3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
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
	snap0 := s2.Snapshot()
	w1 := disk.NewBatch()
	s2.BeginDomainChangeJournalCapture(w1, 2, b2Hash, 2, 6)
	s2.AddBalance(addrA, 10) // seq 1: 100->110
	if err := s2.FlushDomainChangesSince(0, 2); err != nil {
		t.Fatal(err)
	}
	mA1 := s2.DomainChangeJournalMark()
	s2.AddBalance(addrA, 10) // seq 2: 110->120
	if err := s2.FlushDomainChangesSince(mA1, 3); err != nil {
		t.Fatal(err)
	}

	// Switch capture to height 3 on W2 WITHOUT committing or resetting journal!
	w2 := disk.NewBatch()
	s2.BeginDomainChangeJournalCapture(w2, 3, b3Hash, 7, 10)
	// W1 MUST already be recorded stale under its own height 2!
	if !s2.hasStalePublishedWriter(2, w1) {
		t.Fatal("R21-P1-03: displacing height-2 checkpoint via height-3 init failed to mark W1 stale under height 2")
	}

	// Revert to snap0 and try returning to height 2 onto stale W1 -> MUST FAIL!
	s2.RevertToSnapshot(snap0)
	if err := s2.BeginDomainChangeJournalCaptureFromMark(w1, 2, b2Hash, 2, 6, 0); err == nil {
		t.Fatal("R21-P1-03: FromMark(W1, height=2, 0) succeeded after height switch forgot W1's height-2 rows")
	}

	// Fresh W3 at height 2 succeeds, commits cleanly, and unwinds to exact r1!
	w3 := disk.NewBatch()
	if err := s2.BeginDomainChangeJournalCaptureFromMark(w3, 2, b2Hash, 2, 6, 0); err != nil {
		t.Fatalf("fresh W3 height-2 recovery failed: %v", err)
	}
	s2.AddBalance(addrB, 25)
	if err := s2.FlushDomainChangesSince(0, 2); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
	if err != nil {
		t.Fatal(err)
	}
	if err := w3.Write(); err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-22 R21-P1-04: compareReflectValues MUST classify NaN floats/complexes
// as kvWriterUnknown (never kvWriterDifferent), and compareKVWriters MUST fail
// closed (kvWriterUnknown) when two metadata-distinct wrappers (or wrapper vs
// bare batch) delegate to the same underlying physical KeyValueWriter.
func TestRound22_R21P104_NaNAndSharedBatchMetadataWrappersFailClosedOnStaleCheck(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	b1 := disk.NewBatch()
	b2 := disk.NewBatch()

	nanW := r21TagWriter{KeyValueWriter: b1, Tag: math.NaN()}
	cplxNanW := r21TagWriter{KeyValueWriter: b1, Tag: complex(math.NaN(), 1)}
	if got := compareKVWriters(nanW, nanW); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: compareKVWriters(nanW, nanW)=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(cplxNanW, cplxNanW); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: compareKVWriters(cplxNanW, cplxNanW)=%v, want kvWriterUnknown", got)
	}

	metaA := r21TagWriter{KeyValueWriter: b1, Tag: "meta-A"}
	metaB := r21TagWriter{KeyValueWriter: b1, Tag: "meta-B"}
	metaFresh := r21TagWriter{KeyValueWriter: b2, Tag: "meta-B"}
	altA := r22AltWrapper{Inner: b1, Label: "alt"}
	altFresh := r22AltWrapper{Inner: b2, Label: "alt"}
	ptrMetaA := &r21TagWriter{KeyValueWriter: b1, Tag: "meta-A"}
	ptrMetaB := &r21TagWriter{KeyValueWriter: b1, Tag: "meta-B"}

	if got := compareKVWriters(metaA, metaB); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: same-batch distinct-metadata wrappers=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(ptrMetaA, ptrMetaB); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: pointer wrappers over same batch=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(metaA, altA); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: distinct wrapper types over same batch=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(metaA, b1); got != kvWriterUnknown {
		t.Fatalf("R21-P1-04: wrapper vs bare same batch=%v, want kvWriterUnknown", got)
	}
	if got := compareKVWriters(metaA, metaFresh); got != kvWriterDifferent {
		t.Fatalf("R21-P1-04: distinct backing batches=%v, want kvWriterDifferent", got)
	}
	if got := compareKVWriters(metaA, altFresh); got != kvWriterDifferent {
		t.Fatalf("R21-P1-04: distinct wrapper types over distinct batches=%v, want kvWriterDifferent", got)
	}

	// End-to-end stale-reconstruction checks with NaN and shared-batch wrappers!
	addr := testAddr(0xf4)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}

	// NaN writer published -> revert -> reusing exact same nanW MUST fail closed; fresh b2 allowed!
	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	snap2 := s2.Snapshot()
	stNan, err := s2.BeginDomainChangeStageWithConfig(nanW, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addr, 10)
	if err := stNan.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stNan.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	s2.RevertToSnapshot(snap2)
	if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(nanW, txRange, 0, rowCfg); err == nil {
		t.Fatal("R21-P1-04: stale NaN writer bypassed rejection on FromMark(0)")
	}
	if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(b1, txRange, 0, rowCfg); err == nil {
		t.Fatal("R21-P1-04: bare batch underlying stale NaN writer bypassed rejection")
	}
	if _, err := s2.BeginDomainChangeStageFromMarkWithConfig(b2, txRange, 0, rowCfg); err != nil {
		t.Fatalf("R21-P1-04: fresh distinct batch b2 rejected after stale NaN writer: %v", err)
	}

	// Shared-batch metadata wrapper published -> revert -> metaB, altA, and bare b1 MUST all fail closed; metaFresh allowed!
	s3, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	snap3 := s3.Snapshot()
	stMeta, err := s3.BeginDomainChangeStageWithConfig(metaA, txRange, rowCfg)
	if err != nil {
		t.Fatal(err)
	}
	s3.AddBalance(addr, 10)
	if err := stMeta.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stMeta.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	s3.RevertToSnapshot(snap3)
	for name, cand := range map[string]ethdb.KeyValueWriter{
		"metaB":    metaB,
		"ptrMetaB": ptrMetaB,
		"altA":     altA,
		"bare_b1":  b1,
	} {
		if _, err := s3.BeginDomainChangeStageFromMarkWithConfig(cand, txRange, 0, rowCfg); err == nil {
			t.Fatalf("R21-P1-04: shared-batch alias %s bypassed stale rejection", name)
		}
	}
	if _, err := s3.BeginDomainChangeStageFromMarkWithConfig(metaFresh, txRange, 0, rowCfg); err != nil {
		t.Fatalf("R21-P1-04: fresh-batch wrapper metaFresh rejected: %v", err)
	}
}

// Round-22 R21-P1-05: A failed compatibility commit that already wrote TxRange
// or any physical history row to its caller-supplied writer MUST mark that
// writer stale before clearing s.changeSet so subsequent packed reconstruction
// onto the same writer fails closed instead of mixing stale positive-seq rows.
func TestRound22_R21P105_FailedCompatCommitMarksWriterStaleBeforeReconstruct(t *testing.T) {
	for _, failPhase := range []string{"posting_write_error", "post_row_commit_flush_error"} {
		t.Run(failPhase, func(t *testing.T) {
			addrA := testAddr(0xf5)
			addrB := testAddr(0xf6)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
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
			snap0 := s2.Snapshot()
			rawW1 := disk.NewBatch()
			w1 := &r22FailOnNthPutWriter{
				KeyValueWriter: rawW1,
				failAt:         3, // Put #1=TxRange, Put #2=AccountLatest row, Put #3=posting index!
				enabled:        failPhase == "posting_write_error",
			}
			s2.SetDomainChangeSetWriterRange(w1, 2, b2Hash, 2, 5)
			s2.AddBalance(addrA, 10)

			if failPhase == "posting_write_error" {
				if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
					t.Fatal("R21-P1-05: expected compat Commit to fail on injected posting write")
				}
			} else {
				scope := s2.NewCommitScope()
				defer scope.Close()
				if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
					BlockNumber:     2,
					BlockHash:       b2Hash,
					ParentHash:      b1Hash,
					CommitmentTxNum: 5,
					FlushLatestDomain: func() error {
						return errors.New("injected late commit flush failure")
					},
				}); err == nil {
					t.Fatal("R21-P1-05: expected compat Commit to fail on injected FlushLatestDomain error")
				}
			}
			// Revert, clear fault, and attempt packed reconstruction onto SAME w1 (or underlying rawW1) -> MUST FAIL!
			s2.RevertToSnapshot(snap0)
			w1.enabled = false
			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
			if _, err := s2.BeginDomainChangeStageFromMark(w1, txRange, 0); err == nil {
				t.Fatalf("R21-P1-05(%s): packed FromMark(0) succeeded onto writer tainted by failed compat commit", failPhase)
			}
			if _, err := s2.BeginDomainChangeStageFromMark(rawW1, txRange, 0); err == nil {
				t.Fatalf("R21-P1-05(%s): packed FromMark(0) succeeded onto underlying batch tainted by failed compat commit", failPhase)
			}

			// Fresh W2 succeeds, commits cleanly, and unwinds to exact r1!
			w2 := disk.NewBatch()
			stage2, err := s2.BeginDomainChangeStageFromMark(w2, txRange, 0)
			if err != nil {
				t.Fatalf("R21-P1-05(%s): fresh W2 failed: %v", failPhase, err)
			}
			s2.AddBalance(addrB, 25)
			if err := stage2.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := w2.Write(); err != nil {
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
				t.Fatalf("R21-P1-05(%s): unwind=%s err=%v want=%s", failPhase, uParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-22 R21-P2-01 & R21-P3-03(B):
//
//	(A) Value-copied DomainChangeStage handles (retry := *stage) MUST be rejected
//	    by checkActive() both before the first ordinal and after a partial-write
//	    failure, and modifying the original stage after a partial-write failure
//	    (including via a zero-journal-advance no-journal reward) MUST advance
//	    domainCaptureActiveStageRev so modified retries fail closed.
//	(B) An unchanged same-stage retry on the authentic owner handle after a
//	    transient partial posting failure (2 rows written, 2nd posting failed)
//	    MUST succeed, clear ONLY that epoch's retryable stale entry (preserving
//	    independent stale writers), and commit/unwind cleanly.
func TestRound22_R21P201_CopiedStageHandleRejectedAndTransientPartialRetry(t *testing.T) {
	t.Run("A_copied_handle_and_modified_retry_rejected", func(t *testing.T) {
		addrA, addrB, addrC := testAddr(0xf7), testAddr(0xf8), testAddr(0xf9)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range []tcommon.Address{addrA, addrB, addrC} {
			s1.CreateAccount(a, corepb.AccountType_Normal)
			s1.AddBalance(a, 100)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Sub-case 1: Value copy taken BEFORE first ordinal cannot finalize original stage's buffered rows!
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
		stage, err := s2.BeginDomainChangeStage(disk, txRange)
		if err != nil {
			t.Fatal(err)
		}
		emptyCopy := *stage
		s2.AddBalance(addrA, 10)
		if err := stage.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := emptyCopy.FlushFinal(); err == nil {
			t.Fatal("R21-P2-01: copied empty stage handle finalized over original stage's buffered rows")
		}
		if !s2.domainCaptureHasUnpublishedStage {
			t.Fatal("R21-P2-01: rejected empty copy cleared domainCaptureHasUnpublishedStage")
		}

		// Sub-case 2: Partial posting failure -> value copy retry := *stage -> no-journal reward on original ->
		// BOTH retry.FlushFinal() (copied handle) AND modified stage.FlushFinal() (stageRev advanced) MUST fail!
		s3, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		baseCfg := DefaultStateDomainChangePublicationConfig()
		rowFailCfg := baseCfg
		rowFailCfg.WriteBlock = nil
		var postCalls int
		failPosting := true
		rowFailCfg.WritePostingIndex = func(w ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
			postCalls++
			if failPosting && postCalls == 2 {
				return errors.New("injected 2nd posting failure")
			}
			return baseCfg.WritePostingIndex(w, ch)
		}
		stage3, err := s3.BeginDomainChangeStageWithConfig(disk, txRange, rowFailCfg)
		if err != nil {
			t.Fatal(err)
		}
		s3.AddBalance(addrA, 10)
		s3.AddBalance(addrB, 20)
		if err := stage3.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := stage3.FlushFinal(); err == nil {
			t.Fatal("expected partial failure on 2nd posting write")
		}
		retryCopy := *stage3
		s3.AddAllowanceFinalReward(addrC, 50)
		if err := stage3.FlushOrdinal(stage3.JournalMark(), 1); err != nil {
			t.Fatal(err)
		}
		failPosting = false
		if err := retryCopy.FlushFinal(); err == nil {
			t.Fatal("R21-P2-01: copied stage handle bypassed retry ownership after partial failure")
		}
		if err := stage3.FlushFinal(); err == nil {
			t.Fatal("R21-P2-01: modified original stage bypassed retry revision guard after adding reward ordinal")
		}
	})

	for _, rowMode := range []bool{true, false} {
		modeName := "packed"
		if rowMode {
			modeName = "row"
		}
		t.Run("B_R21P303B_unchanged_owner_partial_write_transient_retry_"+modeName, func(t *testing.T) {
			addrA, addrB := testAddr(0xfa), testAddr(0xfb)
			b1Hash := tcommon.Hash{31: 1}
			b2Hash := tcommon.Hash{31: 2}
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
			m1 := s1.DomainChangeJournalMark()
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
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
			// Seed an unrelated permanent stale writer for block 2 so we verify retry clears ONLY its own entry!
			otherStale := disk.NewBatch()
			s2.recordStalePublishedWriter(2, otherStale)

			baseCfg := DefaultStateDomainChangePublicationConfig()
			cfg := baseCfg
			if rowMode {
				cfg.WriteBlock = nil
			}
			var postingCalls int
			faultActive := true
			cfg.WritePostingIndex = func(w ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
				postingCalls++
				if faultActive && postingCalls == 2 {
					return errors.New("transient 2nd posting write failure")
				}
				return baseCfg.WritePostingIndex(w, ch)
			}

			txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
			stage, err := s2.BeginDomainChangeStageWithConfig(disk, txRange, cfg)
			if err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addrA, 10)
			s2.AddBalance(addrB, 20)
			if err := stage.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := stage.FlushFinal(); err == nil {
				t.Fatalf("R21-P3-03(B %s): expected transient failure on 2nd posting write", modeName)
			}
			if !s2.hasStalePublishedWriter(2, disk) {
				t.Fatalf("R21-P3-03(B %s): expected retryable stale entry recorded for disk", modeName)
			}

			// Clear transient fault and retry unchanged on the exact owner handle!
			faultActive = false
			if err := stage.FlushFinal(); err != nil {
				t.Fatalf("R21-P3-03(B %s): unchanged owner retry failed: %v", modeName, err)
			}
			if s2.hasStalePublishedWriter(2, disk) {
				t.Fatalf("R21-P3-03(B %s): successful retry left retryable stale entry on disk", modeName)
			}
			if !s2.hasStalePublishedWriter(2, otherStale) {
				t.Fatalf("R21-P3-03(B %s): successful retry unexpectedly cleared unrelated stale writer", modeName)
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			var seqs []uint64
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
				seqs = append(seqs, ch.Seq)
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
				t.Fatalf("R21-P3-03(B %s): persisted seqs=%v, want [1 2]", modeName, seqs)
			}
			for _, a := range []tcommon.Address{addrA, addrB} {
				if rawEnv, ok, err := rawdb.ReadStateAccountLatestAsOfTxNum(disk, a, 2, 5); err != nil || !ok || len(rawEnv) == 0 {
					t.Fatalf("R21-P3-03(B %s): AsOf posting lookup for %s failed: ok=%v err=%v", modeName, a.Hex(), ok, err)
				}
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
				t.Fatalf("R21-P3-03(B %s): unwind=%s err=%v want=%s", modeName, uParent.Hex(), err, r1.Hex())
			}
		})
	}
}

// Round-22 R21-P2-02: Enabled vs writer-disabled Copy() AND CopyBlockExecutionBase()
// MUST produce identical copiedPublishedState across live, DeleteAccount, and
// SelfDestruct owners (never leaking liveOwner=true for locally deleted accounts).
func TestRound22_R21P202_EnabledAndDisabledCopyParityAcrossLiveDeleteAndSelfDestruct(t *testing.T) {
	addrLive := testAddr(0xfc)
	addrDel := testAddr(0xfd)
	addrSD := testAddr(0xfe)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	for _, a := range []tcommon.Address{addrLive, addrDel, addrSD} {
		s1.CreateAccount(a, corepb.AccountType_Contract)
		s1.AddBalance(a, 100)
	}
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
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	stage, err := s2.BeginDomainChangeStage(disk, txRange)
	if err != nil {
		t.Fatal(err)
	}
	// Publish explicit mutations on all 3 accounts -> all 3 establish published liveOwner=true!
	for _, a := range []tcommon.Address{addrLive, addrDel, addrSD} {
		s2.AddBalance(a, 10)
	}
	if err := stage.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage.FlushFinal(); err != nil {
		t.Fatal(err)
	}

	// Locally delete addrDel and self-destruct addrSD WITHOUT publishing!
	s2.DeleteAccount(addrDel)
	s2.SelfDestruct(addrSD)

	cpEnabled, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	execEnabled, err := s2.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}

	// Disable capture via SetDomainChangeSetWriterRange(nil) and repeat BOTH copies!
	s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
	cpDisabled, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	execDisabled, err := s2.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}

	checkCopied := func(label string, got *copiedPublishedState) {
		t.Helper()
		if got == nil {
			t.Fatalf("R21-P2-02 (%s): nil copiedPublishedState", label)
		}
		if !got.gens[addrLive].liveOwner {
			t.Fatalf("R21-P2-02 (%s): addrLive lost liveOwner=true", label)
		}
		if got.gens[addrDel].liveOwner {
			t.Fatalf("R21-P2-02 (%s): locally deleted addrDel leaked liveOwner=true", label)
		}
		if got.gens[addrSD].liveOwner {
			t.Fatalf("R21-P2-02 (%s): locally self-destructed addrSD leaked liveOwner=true", label)
		}
	}
	checkCopied("Copy/enabled", cpEnabled.copiedPublished)
	checkCopied("Copy/disabled", cpDisabled.copiedPublished)
	checkCopied("CopyBlockExecutionBase/enabled", execEnabled.copiedPublished)
	checkCopied("CopyBlockExecutionBase/disabled", execDisabled.copiedPublished)

	if !reflect.DeepEqual(cpEnabled.copiedPublished, cpDisabled.copiedPublished) {
		t.Fatalf("R21-P2-02: Copy() copiedPublished diverged between enabled and disabled capture:\nenabled =%+v\ndisabled=%+v",
			cpEnabled.copiedPublished, cpDisabled.copiedPublished)
	}
	if !reflect.DeepEqual(execEnabled.copiedPublished, execDisabled.copiedPublished) {
		t.Fatalf("R21-P2-02: CopyBlockExecutionBase() copiedPublished diverged between enabled and disabled capture:\nenabled =%+v\ndisabled=%+v",
			execEnabled.copiedPublished, execDisabled.copiedPublished)
	}
}

// Round-22 R21-P2-03: Continuing a packed checkpoint onto an unidentifiable
// writer (compareKVWriters == kvWriterUnknown, e.g. r21FuncWriter) MUST fail
// closed upfront without republishing or self-staling the checkpoint writer.
func TestRound22_R21P203_UnknownPackedWriterRejectedUpfrontWithoutSelfStaling(t *testing.T) {
	addr := testAddr(0x81)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	fw := r21FuncWriter{KeyValueWriter: disk.NewBatch(), Hook: func() {}}
	stage1, err := s2.BeginDomainChangeStage(fw, txRange)
	if err != nil {
		t.Fatal(err)
	}
	s2.AddBalance(addr, 10)
	if err := stage1.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	if err := stage1.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	mPub := stage1.JournalMark()

	// Continuing onto unidentifiable fw (compareKVWriters(fw, fw) == kvWriterUnknown) MUST fail upfront!
	if _, err := s2.BeginDomainChangeStageFromMark(fw, txRange, mPub); err == nil {
		t.Fatal("R21-P2-03: packed FromMark succeeded on unidentifiable func writer instead of failing closed upfront")
	}
	// Checkpoint writer MUST NOT have been self-staled, and proven fresh batch wFresh MUST succeed!
	if s2.hasStalePublishedWriter(2, fw) {
		t.Fatal("R21-P2-03: rejected upfront packed continuation unexpectedly marked fw stale")
	}
	wFresh := disk.NewBatch()
	stage2, err := s2.BeginDomainChangeStageFromMark(wFresh, txRange, mPub)
	if err != nil {
		t.Fatalf("R21-P2-03: proven fresh batch wFresh failed packed continuation: %v", err)
	}
	if err := stage2.FlushFinal(); err != nil {
		t.Fatalf("R21-P2-03: FlushFinal onto fresh batch wFresh failed: %v", err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := wFresh.Write(); err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
}

// Round-22 R21-P2-04: Earlier raw previews MUST (A) stamp their requested txNum
// without latching invalidTxNumErr and without clearing an already-latched
// invalidTxNumErr, and (B) never be promoted into collectedOverlay or advance
// accepted sequence numbers when starting below flushedJournalMark.
func TestRound22_R21P204_EarlierRawPreviewIsolatesTxNumErrorLatchAndSeqContinuity(t *testing.T) {
	addrA, addrB := testAddr(0x82), testAddr(0x83)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
	if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
		t.Fatal(err)
	}
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Part A & B combined: Publish A (100->110) at tx3, seq 1, mark m.
	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 6)
	s2.AddBalance(addrA, 10)
	if err := s2.FlushDomainChangesSince(0, 3); err != nil {
		t.Fatal(err)
	}
	mA := s2.DomainChangeJournalMark()
	if s2.changeSet.seq != 1 {
		t.Fatalf("expected seq=1 after A flush, got %d", s2.changeSet.seq)
	}

	// 1. Immediately run earlier-txNum & earlier-mark raw preview BEFORE any new mutation!
	// MUST stamp txNum=2 on preview rows, MUST NOT latch invalidTxNumErr, and MUST NOT promote seq=2!
	previewLow, err := s2.collectDomainChangesSince(0, 2)
	if err != nil || len(previewLow) != 1 {
		t.Fatalf("R21-P2-04: collectDomainChangesSince(0, 2)=(%d, %v), want (1, nil)", len(previewLow), err)
	}
	if previewLow[0].TxNum != 2 {
		t.Fatalf("R21-P2-04(A): earlier preview stamped TxNum=%d, want 2", previewLow[0].TxNum)
	}
	if s2.changeSet.invalidTxNumErr != nil {
		t.Fatalf("R21-P2-04(A): earlier preview leaked invalidTxNumErr=%v", s2.changeSet.invalidTxNumErr)
	}

	// 2. Also run an earlier-mark preview at valid txNum=3 before mutating B (exact Codex Counterexample B!).
	previewSame, err := s2.collectDomainChangesSince(0, 3)
	if err != nil || len(previewSame) != 1 || previewSame[0].TxNum != 3 {
		t.Fatalf("R21-P2-04(B): collectDomainChangesSince(0, 3)=(%d, %v)", len(previewSame), err)
	}

	// 3. Mutate B and flush at (mA, 4) -> MUST succeed and emit exact seq=2 (NO sequence gap to 3!).
	s2.AddBalance(addrB, 25)
	if err := s2.FlushDomainChangesSince(mA, 4); err != nil {
		t.Fatalf("R21-P2-04: real flush after earlier previews failed: %v", err)
	}
	if s2.changeSet.seq != 2 {
		t.Fatalf("R21-P2-04(B): accepted seq after B flush=%d, want exact 2 (earlier preview consumed a seq)", s2.changeSet.seq)
	}

	// 4. Reverse check: manually latch invalidTxNumErr via SetDomainChangeTxNum(2) < lastTxNum=4,
	// then run a valid-txNum raw preview at txNum=5 -> MUST NOT clear the latched invalidTxNumErr!
	s2.SetDomainChangeTxNum(2)
	if s2.changeSet.invalidTxNumErr == nil {
		t.Fatal("expected SetDomainChangeTxNum(2) < 4 to latch invalidTxNumErr")
	}
	if _, err := s2.collectDomainChangesSince(0, 5); err != nil {
		t.Fatalf("R21-P2-04(A): valid-txNum raw preview failed unexpectedly: %v", err)
	}
	if s2.changeSet.invalidTxNumErr == nil {
		t.Fatal("R21-P2-04(A): valid-txNum raw preview silently cleared latched invalidTxNumErr")
	}
	// Restore valid txNum via explicit public setter, commit, and verify exact persisted [1, 2] + unwind!
	s2.SetDomainChangeTxNum(5)
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 6})
	if err != nil {
		t.Fatal(err)
	}
	var seqs []uint64
	if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 6, func(ch *rawdb.StateDomainChange) (bool, error) {
		seqs = append(seqs, ch.Seq)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
		t.Fatalf("R21-P2-04(B): persisted seqs=%v, want [1 2]", seqs)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("R21-P2-04: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-22 R21-P3-02: Transferring a constant-sized packed prefix across N
// distinct fresh writers at the same height MUST perform O(N) total stale-writer
// index work via the per-blockNum O(1) map (never O(N^2)).
func TestRound22_R21P302_ConstantPrefixFreshWriterTransfersScaleLinearly(t *testing.T) {
	run := func(t *testing.T, n int) uint64 {
		t.Helper()
		addr := testAddr(0x84)
		b1Hash := tcommon.Hash{31: 1}
		b2Hash := tcommon.Hash{31: 2}
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		txRange := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
		w0 := disk.NewBatch()
		st0, err := s2.BeginDomainChangeStage(w0, txRange)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addr, 10)
		if err := st0.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}
		if err := st0.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		mPub := st0.JournalMark()

		s2.domainCaptureStaleWorkVisits = 0
		var lastBatch ethdb.Batch
		for i := 0; i < n; i++ {
			wNext := disk.NewBatch()
			st, err := s2.BeginDomainChangeStageFromMark(wNext, txRange, mPub)
			if err != nil {
				t.Fatalf("transfer i=%d FromMark failed: %v", i, err)
			}
			if err := st.FlushFinal(); err != nil {
				t.Fatalf("transfer i=%d FlushFinal failed: %v", i, err)
			}
			lastBatch = wNext
		}
		visits := s2.domainCaptureStaleWorkVisits
		if len(s2.domainCaptureStaleFast[2]) != n {
			t.Fatalf("R21-P3-02: expected %d fast-indexed stale writers, got %d", n, len(s2.domainCaptureStaleFast[2]))
		}
		if len(s2.domainCaptureStaleFallback[2]) != 0 {
			t.Fatalf("R21-P3-02: expected 0 fallback stale writers for concrete batches, got %d", len(s2.domainCaptureStaleFallback[2]))
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := lastBatch.Write(); err != nil {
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
		return visits
	}
	w40 := run(t, 40)
	w160 := run(t, 160)
	// Quadratic N(N-1)/2 would be ~16x (12,720+ vs 780+); O(1) indexed map is ~4x!
	if w40 == 0 || w160 > w40*5 || w160 > 160*8 {
		t.Fatalf("R21-P3-02: stale-writer work across N constant-prefix transfers scaled super-linearly: N=40 (%d) N=160 (%d)", w40, w160)
	}
}

type r23FailNthHeadGetDB struct {
	ethdb.Database
	failAt int
	reads  int
	err    error
}

func (d *r23FailNthHeadGetDB) Get(key []byte) ([]byte, error) {
	if bytes.Equal(key, rawdb.StateCommitmentHeadKey()) {
		d.reads++
		if d.failAt > 0 && d.reads == d.failAt {
			return nil, d.err
		}
	}
	return d.Database.Get(key)
}

// Round-23 R22-P1-03: Implicit re-enablement with surviving journal prefix AND
// preserved unconsumed no-journal touch MUST NOT skip journal entry 0.
func TestRound23_R22P103_ImplicitReenableWithJournalPrefixAndNoJournalPreservesFullBeforeImage(t *testing.T) {
	addr := testAddr(0x89)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, mode := range []string{"stage_from_mark0", "journal_capture_implicit_then_flush0"} {
		t.Run(mode, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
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

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
			s2.SetAllowance(addr, 20)
			s2.AddAllowanceFinalReward(addr, 50)
			if s2.journal.length() != 1 || s2.GetAllowance(addr) != 70 {
				t.Fatalf("setup: journalLen=%d allowance=%d, want (1, 70)", s2.journal.length(), s2.GetAllowance(addr))
			}
			s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

			// Implicit BeginDomainChangeStage MUST fail because unconsumed no-journal
			// reward coexists with surviving journal entry 0.
			txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
			if _, err := s2.BeginDomainChangeStage(disk.NewBatch(), txRange2); err == nil {
				t.Fatal("R22-P1-03: implicit BeginDomainChangeStage accepted mixed journal+no-journal prefix")
			}

			w2 := disk.NewBatch()
			if mode == "stage_from_mark0" {
				stage, err := s2.BeginDomainChangeStageFromMark(w2, txRange2, 0)
				if err != nil {
					t.Fatalf("BeginDomainChangeStageFromMark(0) failed: %v", err)
				}
				if err := stage.FlushFinal(); err != nil {
					t.Fatal(err)
				}
			} else {
				// Implicit BeginDomainChangeJournalCapture MUST latch reconstructPrefixPending
				// from mark 0 so FlushPendingDomainChanges and Commit both reject skipping entry 0.
				s2.BeginDomainChangeJournalCapture(w2, 2, b2Hash, 2, 5)
				if !s2.domainCaptureReconstructPending || s2.domainCaptureReconstructStartMark != 0 {
					t.Fatalf("R22-P1-03: expected reconstructPending=true startMark=0, got (%v, %d)", s2.domainCaptureReconstructPending, s2.domainCaptureReconstructStartMark)
				}
				if err := s2.FlushPendingDomainChanges(2); err == nil {
					t.Fatal("R22-P1-03: FlushPendingDomainChanges skipped journal entry 0")
				}
				if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
					t.Fatal("R22-P1-03: Commit bypassed un-flushed reconstructed prefix")
				}
				if err := s2.FlushDomainChangesSince(0, 2); err != nil {
					t.Fatalf("FlushDomainChangesSince(0, 2) failed: %v", err)
				}
			}

			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := w2.Write(); err != nil {
				t.Fatal(err)
			}

			var sawAcc int
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addr {
					sawAcc++
					if !ch.PrevExists {
						t.Fatalf("R22-P1-03: expected PrevExists=true for %s", addr.Hex())
					}
					var prevEnv StateAccountV3
					if err := decodeStateAccountV3Into(ch.Prev, &prevEnv); err != nil {
						t.Fatal(err)
					}
					prevAcc, err := types.UnmarshalAccountStorageCoreV4(prevEnv.AccountProto, addr)
					if err != nil {
						t.Fatal(err)
					}
					if prevAcc.Allowance() != 0 {
						t.Fatalf("R22-P1-03: before-image Allowance=%d, want durable 0 (skipped SetAllowance(20)!)", prevAcc.Allowance())
					}
				}
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if sawAcc != 1 {
				t.Fatalf("R22-P1-03: expected 1 AccountLatest row, got %d", sawAcc)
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
				t.Fatalf("R22-P1-03: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			rawUnwound, okUnwound, err := rawdb.ReadStateAccountLatest(disk, addr)
			if err != nil || !okUnwound {
				t.Fatalf("unwound account missing: ok=%v err=%v", okUnwound, err)
			}
			var unwoundEnv StateAccountV3
			if err := decodeStateAccountV3Into(rawUnwound, &unwoundEnv); err != nil {
				t.Fatal(err)
			}
			decUnwound, err := types.UnmarshalAccountStorageCoreV4(unwoundEnv.AccountProto, addr)
			if err != nil {
				t.Fatal(err)
			}
			if decUnwound.Allowance() != 0 {
				t.Fatalf("R22-P1-03: unwound Allowance=%d, want 0", decUnwound.Allowance())
			}
		})
	}
}

// Round-23 R22-P1-04: History writer stale tracking MUST survive through:
// (A) standalone owned.Close() failure after inner commit reset s.changeSet,
// (B) failing FlushLatestDomain callback that resets s.changeSet, and
// (C) bare-store deferred fold / explicit CommitScope failure or discard.
func TestRound23_R22P104_StandaloneCloseResettingCallbackAndDeferFoldMarkHistoryWriterStale(t *testing.T) {
	addr := testAddr(0x8a)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 2}

	t.Run("A_standalone_owned_Close_failure_marks_external_history_writer_stale", func(t *testing.T) {
		injectedErr := errors.New("injected owned.Close checkAtomicParent error")
		mem := ethrawdb.NewMemoryDatabase()
		disk := &r23FailNthHeadGetDB{Database: mem, err: injectedErr}
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		s1.AddBalance(addr, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		histBatch := mem.NewBatch()
		s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 2, 2)
		s2.AddBalance(addr, 25)

		// Standalone bare-store CommitWithStatsOptions reads StateCommitmentHeadKey on disk:
		// 1: NewCommitScope()
		// 2: inner commitWithStatsOptions -> checkAtomicParent()
		// 3: inner ApplyMuHashCommitment -> ReadStateCommitmentHead(atomicBuffer -> disk)
		// 4: inner scope.FlushLatest() -> checkAtomicParent()
		// 5: owned.Close() -> FlushLatest() -> checkAtomicParent()  <-- inject failure here!
		disk.reads = 0
		disk.failAt = 5
		_, _, err = s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		disk.failAt = 0
		if !errors.Is(err, injectedErr) {
			t.Fatalf("R22-P1-04(A): got err=%v, want injected %v (reads=%d)", err, injectedErr, disk.reads)
		}
		if disk.reads != 5 {
			t.Fatalf("R22-P1-04(A): expected injected failure on 5th HEAD read (owned.Close), got reads=%d", disk.reads)
		}
		// Explicitly prove inner commit + inner FlushLatest ALREADY committed block 2
		// to mem before owned.Close() failed!
		if head, ok, hErr := rawdb.ReadStateCommitmentHead(mem); hErr != nil || !ok || head.BlockNum != 2 {
			t.Fatalf("R22-P1-04(A): expected inner commit to have flushed block 2 before owned.Close failure; head=(%+v, ok=%v, err=%v)", head, ok, hErr)
		}
		if histBatch.ValueSize() == 0 {
			t.Fatal("R22-P1-04(A): expected physical history writes in histBatch before owned.Close failure")
		}
		if !s2.hasStalePublishedWriter(2, histBatch) {
			t.Fatal("R22-P1-04(A): histBatch was NOT marked stale after owned.Close failure")
		}
		if _, err := s2.BeginDomainChangeStageFromMark(histBatch, txRange2, 0); err == nil {
			t.Fatal("R22-P1-04(A): stale histBatch was accepted for reconstruction")
		}
	})

	t.Run("B_resetting_FlushLatestDomain_callback_failure_still_marks_writer_stale", func(t *testing.T) {
		injectedErr := errors.New("injected FlushLatestDomain error after changeSet reset")
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		s1.AddBalance(addr, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := s2.NewCommitScope()
		defer scope.Discard()
		histBatch := disk.NewBatch()
		s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 2, 2)
		s2.AddBalance(addr, 25)

		_, _, err = s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:     2,
			BlockHash:       b2Hash,
			ParentHash:      b1Hash,
			CommitmentTxNum: 2,
			FlushLatestDomain: func() error {
				// Mutate/reset s2.changeSet right before failing!
				s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
				return injectedErr
			},
		})
		if !errors.Is(err, injectedErr) {
			t.Fatalf("R22-P1-04(B): got err=%v, want injected %v", err, injectedErr)
		}
		if histBatch.ValueSize() == 0 {
			t.Fatal("R22-P1-04(B): expected physical history writes in histBatch before callback failure")
		}
		if !s2.hasStalePublishedWriter(2, histBatch) {
			t.Fatal("R22-P1-04(B): resetting FlushLatestDomain callback suppressed stale-writer marking")
		}
	})

	t.Run("C_deferFold_and_explicit_scope_lifetime_stale_tracking", func(t *testing.T) {
		subcases := []string{
			"release_without_fold",
			"wrong_target_fold_error",
			"fold_succeeds_then_flush_fails",
			"fold_succeeds_and_close_succeeds",
			"non_defer_explicit_scope_discard",
		}
		for _, sc := range subcases {
			t.Run(sc, func(t *testing.T) {
				store := &muhashFailStore{KeyValueStore: ethrawdb.NewMemoryDatabase()}
				defer store.Close()
				db := NewDatabase(rawdb.WrapKeyValueStore(store))
				t.Cleanup(func() { _ = db.Close() })

				s1, err := New(tcommon.Hash{}, db)
				if err != nil {
					t.Fatal(err)
				}
				s1.CreateAccount(addr, corepb.AccountType_Normal)
				s1.AddBalance(addr, 100)
				r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
				if err != nil {
					t.Fatal(err)
				}

				s2, err := New(r1, db)
				if err != nil {
					t.Fatal(err)
				}
				scope := s2.NewCommitScope()
				defer scope.Discard()
				histBatch := store.NewBatch()
				s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 2, 2)
				s2.AddBalance(addr, 25)

				if sc == "non_defer_explicit_scope_discard" {
					if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
						BlockNumber:       2,
						BlockHash:         b2Hash,
						ParentHash:        b1Hash,
						CommitmentTxNum:   2,
						FlushLatestDomain: func() error { return nil },
					}); err != nil {
						t.Fatal(err)
					}
					if histBatch.ValueSize() == 0 {
						t.Fatal("expected external history writes before scope.Discard()")
					}
					scope.Discard()
					if !s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): discarding un-flushed bare-store scope did not mark histBatch stale")
					}
					return
				}

				s2.SetDeferFold(true)
				if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
					BlockNumber:     2,
					BlockHash:       b2Hash,
					ParentHash:      b1Hash,
					CommitmentTxNum: 2,
					DeepAsync:       true,
				}); err != nil {
					t.Fatal(err)
				}
				if histBatch.ValueSize() == 0 {
					t.Fatal("expected external history writes before deferred fold completion")
				}
				captured := s2.TakeCapturedFold()
				if captured == nil {
					t.Fatal("expected non-nil CapturedCommit")
				}
				defer captured.Release()

				switch sc {
				case "release_without_fold":
					captured.Release()
					if !s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): Release without Fold did not mark histBatch stale")
					}
				case "wrong_target_fold_error":
					other := ethrawdb.NewMemoryDatabase()
					if err := rawdb.InitializeStateCommitment(other); err != nil {
						t.Fatal(err)
					}
					if _, err := captured.Fold(other); err == nil {
						t.Fatal("expected Fold(other) to fail")
					}
					if !s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): failed Fold did not mark histBatch stale")
					}
				case "fold_succeeds_then_flush_fails":
					if _, err := captured.Fold(scope.atomicBuffer); err != nil {
						t.Fatal(err)
					}
					if s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): histBatch prematurely marked stale after successful Fold")
					}
					store.fail = true
					if err := scope.FlushLatest(); err == nil {
						t.Fatal("expected FlushLatest to fail on injected batch write error")
					}
					if !s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): failed FlushLatest after Fold did not mark histBatch stale")
					}
				case "fold_succeeds_and_close_succeeds":
					if _, err := captured.Fold(scope.atomicBuffer); err != nil {
						t.Fatal(err)
					}
					if err := scope.Close(); err != nil {
						t.Fatal(err)
					}
					if s2.hasStalePublishedWriter(2, histBatch) {
						t.Fatal("R22-P1-04(C): successful Fold+Close falsely marked histBatch stale")
					}
				}
			})
		}
	})
}

// Round-23 R22-P2-01: Invalid pre-write tx range [end < begin] MUST be rejected
// BEFORE touching commitWriter and MUST NOT poison a clean writer as stale.
func TestRound23_R22P201_PreWriteInvalidTxRangeDoesNotPoisonCleanWriter(t *testing.T) {
	addr := testAddr(0x8b)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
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

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	histBatch := disk.NewBatch()
	s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 6, 5)
	s2.AddBalance(addr, 40)
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("R22-P2-01: Commit accepted invalid tx range [6,5]")
	}
	if histBatch.ValueSize() != 0 {
		t.Fatalf("R22-P2-01: invalid tx range mutated histBatch (ValueSize=%d)", histBatch.ValueSize())
	}
	if s2.hasStalePublishedWriter(2, histBatch) {
		t.Fatal("R22-P2-01: pre-write invalid tx range poisoned clean histBatch as stale")
	}

	// Correcting the range and reusing the untouched histBatch MUST succeed.
	s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 2, 5)
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatalf("R22-P2-01: corrected Commit onto untouched histBatch failed: %v", err)
	}
	if err := histBatch.Write(); err != nil {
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
		t.Fatalf("R22-P2-01: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-23 R22-P2-02: Overwriting the active DomainChangeStage handle in place
// with an earlier saved value (*stage = saved) MUST be rejected by stageRev so
// buffered unpublished rows cannot be dropped.
func TestRound23_R22P202_InPlaceStageOverwriteRejectedByStageRev(t *testing.T) {
	addr := testAddr(0x8c)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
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

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	w1 := disk.NewBatch()
	stage, err := s2.BeginDomainChangeStage(w1, txRange2)
	if err != nil {
		t.Fatal(err)
	}
	saved := *stage
	s2.AddBalance(addr, 10)
	if err := stage.FlushOrdinal(0, 0); err != nil {
		t.Fatal(err)
	}
	// Restore saved empty-pending copy into the authentic pointer in place.
	*stage = saved
	if err := stage.FlushFinal(); err == nil {
		t.Fatal("R22-P2-02: in-place *stage = saved overwrite bypassed stageRev ownership check")
	}
	if !s2.domainCaptureHasUnpublishedStage {
		t.Fatal("R22-P2-02: rejected in-place overwrite cleared domainCaptureHasUnpublishedStage")
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("R22-P2-02: Commit succeeded despite unpublished buffered stage")
	}

	// Clean explicit recovery from mark 0 publishes the full block and unwinds cleanly.
	w2 := disk.NewBatch()
	recStage, err := s2.BeginDomainChangeStageFromMark(w2, txRange2, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := recStage.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := w2.Write(); err != nil {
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
		t.Fatalf("R22-P2-02: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-23 R22-P2-03: Final ContractABI staging MUST be (A) strictly read-only
// during raw end-txNum previews (without mutating obj.kvDirty or s.journal),
// and (B) idempotent across unchanged transient FlushFinal retries.
func TestRound23_R22P203_FinalContractABIStagingIdempotentOnRetryAndReadOnlyOnPreview(t *testing.T) {
	addr := testAddr(0x8d)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x11}, 32), Version: 1}
	meta2 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x22}, 32), Version: 1}
	abiV1 := []byte("abi-v1-canonical")

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta1)
		if err := s1.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiV1); err != nil {
			t.Fatal(err)
		}
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_raw_endTxNum_preview_emits_ABI_delete_without_mutating_live_overlay_or_journal", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.SetContract(addr, nil)
		jLenBefore := s2.journal.length()

		preview, err := s2.collectDomainChangesSince(0, 5)
		if err != nil {
			t.Fatal(err)
		}
		sawABIDelete := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiV1) || ch.NextExists {
					t.Fatalf("R22-P2-03(A): unexpected preview ABI change: %+v", ch)
				}
				sawABIDelete = true
			}
		}
		if !sawABIDelete {
			t.Fatalf("R22-P2-03(A): raw endTxNum preview missed provisional ContractABI deletion: %+v", preview)
		}
		if s2.journal.length() != jLenBefore {
			t.Fatalf("R22-P2-03(A): raw preview mutated journal length from %d to %d", jLenBefore, s2.journal.length())
		}
		if _, dirtyABI := s2.stateObjects[addr].kvDirty[contractABICompositeKey]; dirtyABI {
			t.Fatal("R22-P2-03(A): raw preview prematurely mutated obj.kvDirty[ContractABI]")
		}

		// Restoring non-nil SetContract(addr, meta2) MUST keep durable ABI intact!
		s2.SetContract(addr, meta2)
		if err := s2.FlushDomainChangesSince(0, 5); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		gotABI, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey)
		if err != nil || !okABI || !bytes.Equal(gotABI, abiV1) {
			t.Fatalf("R22-P2-03(A): committed ContractABI=(%q,%v,%v), want intact %q", gotABI, okABI, err, abiV1)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
	})

	t.Run("B_transient_FlushFinal_retry_is_idempotent_without_appending_duplicate_journal_entry", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		injectedErr := errors.New("transient FlushFinal posting failure")
		w := disk.NewBatch()
		baseCfg := DefaultStateDomainChangePublicationConfig()
		failCfg := baseCfg
		failCfg.WriteBlock = nil
		var postCalls int
		failPosting := true
		failCfg.WritePostingIndex = func(dst ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
			postCalls++
			if failPosting && postCalls == 2 {
				return injectedErr
			}
			return baseCfg.WritePostingIndex(dst, ch)
		}
		stage, err := s2.BeginDomainChangeStageWithConfig(w, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, failCfg)
		if err != nil {
			t.Fatal(err)
		}
		s2.SetContract(addr, nil)

		if err := stage.FlushFinal(); !errors.Is(err, injectedErr) {
			t.Fatalf("R22-P2-03(B): first FlushFinal err=%v, want injected %v (postCalls=%d)", err, injectedErr, postCalls)
		}
		jLenAfterFirst := s2.journal.length()

		// Unchanged retry MUST succeed with identical journal length!
		failPosting = false
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("R22-P2-03(B): unchanged FlushFinal retry failed: %v", err)
		}
		if s2.journal.length() != jLenAfterFirst {
			t.Fatalf("R22-P2-03(B): unchanged FlushFinal retry grew journal from %d to %d", jLenAfterFirst, s2.journal.length())
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Write(); err != nil {
			t.Fatal(err)
		}
		if gotABI, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || okABI {
			t.Fatalf("R22-P2-03(B): expected committed ABI deleted, got (%q,%v,%v)", gotABI, okABI, err)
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
			t.Fatalf("R22-P2-03(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if gotABI, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !okABI || !bytes.Equal(gotABI, abiV1) {
			t.Fatalf("R22-P2-03(B): unwound ContractABI=(%q,%v,%v), want %q", gotABI, okABI, err, abiV1)
		}
	})
}

// Round-23 R22-P2-04: An earlier-txNum preview starting at mark == flushedJournalMark
// MUST NOT promote into collectedOverlay (avoiding phantom sequence gaps) and
// manual finishDomainChangeFlush() MUST ignore pendingIsEarlierPreview.
func TestRound23_R22P204_EarlierTxNumPreviewAtFlushedMarkAndManualFinishStayIsolated(t *testing.T) {
	addrA := testAddr(0x8e)
	addrB := testAddr(0x8f)
	addrC := testAddr(0x90)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
		s1.CreateAccount(addrC, corepb.AccountType_Normal)
		s1.AddBalance(addrC, 300)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_direct_flush_from_mB_does_not_promote_earlier_txNum_preview_seq", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 10)
		if err := s2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		mA := s2.DomainChangeJournalMark()
		if s2.changeSet.seq != 1 {
			t.Fatalf("after publish A: seq=%d, want 1", s2.changeSet.seq)
		}

		s2.AddBalance(addrB, 20)
		previewB, err := s2.collectDomainChangesSince(mA, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(previewB) != 1 || previewB[0].TxNum != 2 {
			t.Fatalf("unexpected earlier previewB: %+v", previewB)
		}
		if !s2.changeSet.pendingIsEarlierPreview {
			t.Fatal("R22-P2-04(A): expected pendingIsEarlierPreview=true for txNum=2 < cp.lastTxNum=3")
		}
		mB := s2.DomainChangeJournalMark()

		s2.AddBalance(addrC, 30)
		if err := s2.FlushDomainChangesSince(mB, 4); err != nil {
			t.Fatal(err)
		}
		if s2.changeSet.seq != 2 {
			t.Fatalf("R22-P2-04(A): FlushDomainChangesSince(mB, 4) produced seq=%d, want 2 (phantom seq promoted from earlier preview!)", s2.changeSet.seq)
		}
	})

	t.Run("B_manual_finishDomainChangeFlush_ignores_earlier_txNum_preview", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 10)
		if err := s2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		mA := s2.DomainChangeJournalMark()

		s2.AddBalance(addrB, 20)
		if _, err := s2.collectDomainChangesSince(mA, 2); err != nil {
			t.Fatal(err)
		}
		if !s2.changeSet.pendingIsEarlierPreview {
			t.Fatal("R22-P2-04(B): expected pendingIsEarlierPreview=true")
		}
		s2.finishDomainChangeFlush()
		if s2.changeSet.seq != 1 || s2.changeSet.invalidTxNumErr != nil || s2.changeSet.flushedJournalMark != mA {
			t.Fatalf("R22-P2-04(B): manual finish accepted earlier preview: seq=%d invalidErr=%v flushedMark=%d (want 1, nil, %d)",
				s2.changeSet.seq, s2.changeSet.invalidTxNumErr, s2.changeSet.flushedJournalMark, mA)
		}

		// Real forward flush from mA at txNum 4 emits seq 2, commits cleanly, and unwinds to r1.
		if err := s2.FlushDomainChangesSince(mA, 4); err != nil {
			t.Fatal(err)
		}
		if s2.changeSet.seq != 2 {
			t.Fatalf("R22-P2-04(B): forward flush seq=%d, want 2", s2.changeSet.seq)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		var seqs []uint64
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			seqs = append(seqs, ch.Seq)
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 {
			t.Fatalf("R22-P2-04(B): persisted seqs=%v, want [1 2]", seqs)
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
			t.Fatalf("R22-P2-04(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-23 R22-P2-05: (A) Rejected implicit initialization for H+1 after finalized
// no-journal work MUST preserve the existing recoverable checkpoint at H;
// (B) reverting a written checkpoint to an empty journal MUST reject implicit
// BeginDomainChangeStage upfront (even onto a fresh writer).
func TestRound23_R22P205_RejectedImplicitInitPreservesCheckpointAndEmptyRevertBlocksImplicitStage(t *testing.T) {
	addrA := testAddr(0x91)
	addrB := testAddr(0x92)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	t.Run("A_rejected_implicit_H_plus_1_preserves_recoverable_height_H_checkpoint", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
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
		w2 := disk.NewBatch()
		stage, err := s2.BeginDomainChangeStage(w2, txRange2)
		if err != nil {
			t.Fatal(err)
		}
		// Positive-mark zero-net no-journal checkpoint (mirrors R22-P2-05 counterexample).
		s2.AddBalance(addrA, 10)
		s2.SubBalance(addrA, 10)
		s2.AddAllowanceFinalReward(addrA, 50)
		s2.AddAllowanceFinalReward(addrA, -50)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		mPub := s2.DomainChangeJournalMark()
		if mPub == 0 || !s2.domainPublishCheckpoint.valid || !s2.domainCapturePublishedNoJournal {
			t.Fatalf("setup: mPub=%d cp.valid=%v publishedNoJournal=%v", mPub, s2.domainPublishCheckpoint.valid, s2.domainCapturePublishedNoJournal)
		}

		// Rejected implicit init for H+1 MUST NOT destroy height 2's checkpoint!
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 3, b3Hash, 6, 10)
		if s2.changeSet.implicitInitErr == nil {
			t.Fatal("R22-P2-05(A): expected implicitInitErr for height 3 after finalized no-journal work")
		}
		if !s2.domainPublishCheckpoint.valid || s2.domainPublishCheckpoint.blockNum != 2 || s2.domainPublishCheckpoint.publishedMark != mPub {
			t.Fatalf("R22-P2-05(A): rejected implicit init destroyed recoverable checkpoint: %+v", s2.domainPublishCheckpoint)
		}

		// Exact continuation at mPub MUST still succeed, commit, rebuild, and unwind cleanly!
		recStage, err := s2.BeginDomainChangeStageFromMark(w2, txRange2, mPub)
		if err != nil {
			t.Fatalf("R22-P2-05(A): exact continuation at mark %d failed after rejected H+1 init: %v", mPub, err)
		}
		s2.AddBalance(addrB, 33)
		if err := recStage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w2.Write(); err != nil {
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
			t.Fatalf("R22-P2-05(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_empty_journal_revert_of_written_checkpoint_rejects_implicit_stage_upfront", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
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
		snap0 := s2.Snapshot()
		w1 := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(w1, 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 15)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Revert all the way back to empty journal (len=0) while w1 is stale!
		s2.RevertToSnapshot(snap0)
		if s2.journal.length() != 0 || !s2.domainCaptureRevertedPastAccepted || !s2.hasStalePublishedWriter(2, w1) {
			t.Fatalf("setup: jLen=%d reverted=%v staleW1=%v", s2.journal.length(), s2.domainCaptureRevertedPastAccepted, s2.hasStalePublishedWriter(2, w1))
		}

		// Implicit BeginDomainChangeStage MUST fail upfront even onto a fresh writer w2!
		w2 := disk.NewBatch()
		if _, err := s2.BeginDomainChangeStage(w2, txRange2); err == nil {
			t.Fatal("R22-P2-05(B): implicit BeginDomainChangeStage succeeded despite active rollback latch with stale writer")
		}

		// Explicit BeginDomainChangeStageFromMark(w2, txRange2, 0) clears the latch cleanly.
		stage, err := s2.BeginDomainChangeStageFromMark(w2, txRange2, 0)
		if err != nil {
			t.Fatalf("R22-P2-05(B): explicit BeginDomainChangeStageFromMark(0) failed: %v", err)
		}
		s2.AddBalance(addrB, 42)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w2.Write(); err != nil {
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
			t.Fatalf("R22-P2-05(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-24 R23-P1-01: (A) Outstanding no-journal touches keep full replayable
// temporal journaling active across writer disablement so subsequent AddBalance
// is captured rather than silently omitted; (B) pre-existing unreplayable
// disabled-capture *accountScalarChange entries are rejected on implicit
// reconstruction just like explicit FromMark.
func TestRound24_R23P101_ImplicitReconstructionPreservesOrRejectsDisabledScalarMutations(t *testing.T) {
	addrA := testAddr(0x93)
	addrB := testAddr(0x94)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_reward_disable_AddBalance_implicit_restart_captures_both_A_and_B", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		s2.AddAllowanceFinalReward(addrA, 50)
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

		// AddBalance without active snapshot while unconsumed reward survives MUST
		// record a full replayable entry rather than *accountScalarChange.
		s2.AddBalance(addrB, 10)
		if s2.journal.length() != 1 {
			t.Fatalf("expected journal len=1, got %d", s2.journal.length())
		}
		if _, isScalar := s2.journal.entries[0].(*accountScalarChange); isScalar {
			t.Fatal("R23-P1-01(A): disabled capture with surviving no-journal reward emitted unreplayable *accountScalarChange")
		}

		w2 := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(w2, 2, b2Hash, 2, 5)
		if s2.changeSet.implicitInitErr != nil {
			t.Fatalf("R23-P1-01(A): unexpected implicitInitErr: %v", s2.changeSet.implicitInitErr)
		}
		if err := s2.FlushDomainChangesSince(0, 5); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w2.Write(); err != nil {
			t.Fatal(err)
		}

		var sawA, sawB bool
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				var env StateAccountV3
				if err := decodeStateAccountV3Into(ch.Prev, &env); err != nil {
					t.Fatal(err)
				}
				acc, err := types.UnmarshalAccountStorageCoreV4(env.AccountProto, ch.Owner)
				if err != nil {
					t.Fatal(err)
				}
				switch ch.Owner {
				case addrA:
					sawA = true
					if acc.Allowance() != 0 {
						t.Fatalf("R23-P1-01(A): addrA prev Allowance=%d, want 0", acc.Allowance())
					}
				case addrB:
					sawB = true
					if acc.Balance() != 200 {
						t.Fatalf("R23-P1-01(A): addrB prev Balance=%d, want 200", acc.Balance())
					}
				}
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !sawA || !sawB {
			t.Fatalf("R23-P1-01(A): missing before-image row(s): sawA=%v sawB=%v", sawA, sawB)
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
			t.Fatalf("R23-P1-01(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		rawB, okB, err := rawdb.ReadStateAccountLatest(disk, addrB)
		if err != nil || !okB {
			t.Fatalf("unwound addrB missing: ok=%v err=%v", okB, err)
		}
		var envB StateAccountV3
		if err := decodeStateAccountV3Into(rawB, &envB); err != nil {
			t.Fatal(err)
		}
		decB, err := types.UnmarshalAccountStorageCoreV4(envB.AccountProto, addrB)
		if err != nil {
			t.Fatal(err)
		}
		if decB.Balance() != 200 {
			t.Fatalf("R23-P1-01(A): unwound addrB Balance=%d, want 200", decB.Balance())
		}
	})

	t.Run("B_preexisting_disabled_scalar_rejected_on_implicit_reconstruction", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Append *accountScalarChange while capture is cleanly disabled.
		s2.AddBalance(addrB, 10)
		if s2.journal.length() != 1 {
			t.Fatalf("expected journal len=1, got %d", s2.journal.length())
		}
		if _, isScalar := s2.journal.entries[0].(*accountScalarChange); !isScalar {
			t.Fatalf("setup: expected *accountScalarChange at entry 0, got %T", s2.journal.entries[0])
		}
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		s2.AddAllowanceFinalReward(addrA, 50)
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

		// Implicit restart requires reconstruction from mark 0 and MUST reject the
		// unreplayable *accountScalarChange at entry 0 rather than silently omitting B.
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		if s2.changeSet.implicitInitErr == nil {
			t.Fatal("R23-P1-01(B): implicit reconstruction accepted unreplayable *accountScalarChange")
		}
		if err := s2.FlushDomainChangesSince(0, 5); err == nil {
			t.Fatal("R23-P1-01(B): FlushDomainChangesSince bypassed implicitInitErr for scalar entry")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R23-P1-01(B): Commit bypassed implicitInitErr for scalar entry")
		}
	})
}

// Round-24 R23-P1-02: Abandoning a bare-store deferred fold or un-flushed
// finalized CommitScope MUST invalidate the StateDB so callers cannot reuse
// diverged cached blockStartLatest values against an unchanged durable parent.
func TestRound24_R23P102_AbandonedPrivateFoldInvalidatesStateDBAgainstReuse(t *testing.T) {
	addr := testAddr(0x95)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, mode := range []string{"deferFold_release_without_fold", "explicit_scope_unflushed_discard"} {
		t.Run(mode, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addr, corepb.AccountType_Normal)
			s1.AddBalance(addr, 100)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			scope := s2.NewCommitScope()
			hist1 := disk.NewBatch()
			s2.SetDomainChangeSetWriterRange(hist1, 2, b2Hash, 2, 2)
			s2.AddBalance(addr, 25) // cached becomes 125 while disk stays 100
			if mode == "deferFold_release_without_fold" {
				s2.SetDeferFold(true)
				if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
					BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2, DeepAsync: true,
				}); err != nil {
					t.Fatal(err)
				}
				captured := s2.TakeCapturedFold()
				if captured == nil {
					t.Fatal("expected non-nil CapturedCommit")
				}
				captured.Release()
			} else {
				if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
					BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2,
					FlushLatestDomain: func() error { return nil },
				}); err != nil {
					t.Fatal(err)
				}
				scope.Discard()
			}

			if !s2.hasStalePublishedWriter(2, hist1) {
				t.Fatal("expected hist1 marked stale after abandoning uncommitted scope")
			}
			if s2.Error() == nil {
				t.Fatal("R23-P1-02: abandoned finalized private scope did not invalidate StateDB")
			}
			// Reusing s2 with a fresh writer MUST fail instead of emitting 125 -> 130.
			s2.SetDomainChangeSetWriterRange(disk.NewBatch(), 2, b2Hash, 2, 2)
			s2.AddBalance(addr, 5)
			if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
				t.Fatal("R23-P1-02: Commit succeeded on invalidated StateDB with diverged blockStartLatest")
			}

			// Durable disk remained at r1 (balance 100); reopening fresh StateDB works cleanly.
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
				t.Fatalf("durable disk MuHash=%s err=%v, want unchanged r1=%s", rebuilt.Hex(), err, r1.Hex())
			}
			sFresh, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			if got := sFresh.GetBalance(addr); got != 100 {
				t.Fatalf("fresh reopened balance=%d, want 100", got)
			}
			sFresh.AddBalance(addr, 5)
			r2, _, err := sFresh.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("fresh retry MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
		})
	}
}

// Round-24 R23-P2-01: A failed atomicBuffer.Flush() after CommitBlock() MUST
// latch the terminal flush error so retrying FlushLatest() or calling Close()
// returns an error cleanly instead of panicking on a second CommitBlock().
func TestRound24_R23P201_FailedAtomicFlushCloseAndRetryReturnErrorWithoutPanic(t *testing.T) {
	addr := testAddr(0x96)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	store := &muhashFailStore{KeyValueStore: ethrawdb.NewMemoryDatabase()}
	defer store.Close()
	db := NewDatabase(rawdb.WrapKeyValueStore(store))
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := s2.NewCommitScope()
	defer scope.Discard()
	histBatch := store.NewBatch()
	s2.SetDomainChangeSetWriterRange(histBatch, 2, b2Hash, 2, 2)
	s2.AddBalance(addr, 25)
	s2.SetDeferFold(true)
	if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2, DeepAsync: true,
	}); err != nil {
		t.Fatal(err)
	}
	captured := s2.TakeCapturedFold()
	if captured == nil {
		t.Fatal("expected CapturedCommit")
	}
	defer captured.Release()
	if _, err := captured.Fold(scope.atomicBuffer); err != nil {
		t.Fatal(err)
	}

	store.fail = true
	firstErr := scope.FlushLatest()
	if firstErr == nil {
		t.Fatal("expected FlushLatest to fail on injected batch error")
	}
	// Subsequent FlushLatest() AND Close() MUST return error cleanly with ZERO panic!
	if retryErr := scope.FlushLatest(); retryErr == nil {
		t.Fatal("R23-P2-01: retry FlushLatest succeeded after failed atomic flush")
	}
	if closeErr := scope.Close(); closeErr == nil {
		t.Fatal("R23-P2-01: scope.Close() succeeded after failed atomic flush")
	}
	if !s2.hasStalePublishedWriter(2, histBatch) {
		t.Fatal("R23-P2-01: histBatch not marked stale after failed atomic flush")
	}
	if s2.Error() == nil {
		t.Fatal("R23-P2-01: s2 not invalidated after failed atomic flush with finalized state")
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(store); err != nil || rebuilt != r1 {
		t.Fatalf("durable store MuHash=%s err=%v, want unchanged r1=%s", rebuilt.Hex(), err, r1.Hex())
	}
}

// Round-24 R23-P2-02: Successful FlushFinal() (both non-empty and empty-suffix)
// MUST advance and sync domainCaptureActiveStageRev so restoring a saved stage
// handle (*stage = saved) cannot replay duplicate pending sequences into CollectFinal.
func TestRound24_R23P202_SuccessfulFlushFinalInvalidatesSavedStageHandles(t *testing.T) {
	addr := testAddr(0x97)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	for _, emptySuffix := range []bool{false, true} {
		name := "non_empty_FlushFinal"
		if emptySuffix {
			name = "empty_suffix_FlushFinal"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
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

			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			w := disk.NewBatch()
			stage, err := s2.BeginDomainChangeStage(w, txRange2)
			if err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addr, 10)
			if emptySuffix {
				s2.SubBalance(addr, 10)
			}
			if err := stage.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			saved := *stage
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			// Restore pre-FlushFinal saved handle in place; stageRev MUST reject it!
			*stage = saved
			if _, _, _, _, err := stage.CollectFinal(); err == nil {
				t.Fatal("R23-P2-02: CollectFinal accepted saved stage handle restored after FlushFinal")
			}
			if err := stage.FlushFinal(); err == nil {
				t.Fatal("R23-P2-02: FlushFinal accepted saved stage handle restored after FlushFinal")
			}
		})
	}
}

// Round-24 R23-P2-03: (A) On a Copy() inheriting published ABI B + unflushed dirty
// ABI tombstone + empty journal, SetContract(nil) + FlushFinal() MUST emit B -> absent
// while transient retries remain idempotent; (B) raw end-txNum preview on a Copy()
// with published ABI B + unflushed dirty update C MUST synthesize B -> absent with
// BlockHash populated and without recording transaction-access reads or mutating overlay.
func TestRound24_R23P203_CopiedABIBaselineStagingAndReadOnlyPreviewParity(t *testing.T) {
	addr := testAddr(0x98)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x12}, 32), Version: 1}
	abiA := []byte("abi-durable-A")
	abiB := []byte("abi-published-B")
	abiC := []byte("abi-unflushed-C")

	setupPublishedB := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta1)
		if err := s1.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiA); err != nil {
			t.Fatal(err)
		}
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
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		if err := s2.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiB); err != nil {
			t.Fatal(err)
		}
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		return disk, db, r1, s2, wOrig
	}

	t.Run("A_copied_published_B_with_dirty_tombstone_emits_B_to_absent_and_retries_idempotently", func(t *testing.T) {
		disk, _, r1, s2, wOrig := setupPublishedB(t)
		// Stage unflushed ABI tombstone before Copy().
		if err := s2.DeleteAccountKV(addr, kvdomains.ContractABI, contractABIKVKey); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if cp.journal.length() != 0 {
			t.Fatalf("expected Copy() empty journal, got %d", cp.journal.length())
		}

		injectedErr := errors.New("injected copied ABI FlushFinal failure")
		baseCfg := DefaultStateDomainChangePublicationConfig()
		failCfg := baseCfg
		failCfg.WriteBlock = nil
		var postCalls int
		failPosting := true
		failCfg.WritePostingIndex = func(dst ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
			postCalls++
			if failPosting && postCalls == 2 {
				return injectedErr
			}
			return baseCfg.WritePostingIndex(dst, ch)
		}
		stage, err := cp.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{
			BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
		}, failCfg)
		if err != nil {
			t.Fatal(err)
		}
		if cp.changeSet.seq != s2.changeSet.seq {
			t.Fatalf("R24-P2-04: public-API copied same-writer stage did not inherit parent seq %d (got %d)", s2.changeSet.seq, cp.changeSet.seq)
		}
		cp.SetContract(addr, nil)

		if err := stage.FlushFinal(); !errors.Is(err, injectedErr) {
			t.Fatalf("R23-P2-03(A): first FlushFinal err=%v, want injected %v (postCalls=%d)", err, injectedErr, postCalls)
		}
		jLenAfterFirst := cp.journal.length()
		failPosting = false
		if err := stage.FlushFinal(); err != nil {
			t.Fatalf("R23-P2-03(A): unchanged FlushFinal retry failed: %v", err)
		}
		if cp.journal.length() != jLenAfterFirst {
			t.Fatalf("R23-P2-03(A): unchanged retry mutated journal len %d -> %d", jLenAfterFirst, cp.journal.length())
		}

		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		// Verify tx2 recorded A->B and tx5 recorded B->absent!
		var sawAtoB, sawBtoAbsent bool
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				if ch.TxNum == 2 && ch.PrevExists && bytes.Equal(ch.Prev, abiA) {
					sawAtoB = true
				}
				if ch.TxNum == 5 && ch.PrevExists && bytes.Equal(ch.Prev, abiB) {
					sawBtoAbsent = true
				}
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !sawAtoB || !sawBtoAbsent {
			t.Fatalf("R23-P2-03(A): missing copied ABI transitions: sawAtoB=%v sawBtoAbsent=%v", sawAtoB, sawBtoAbsent)
		}
		if _, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || okABI {
			t.Fatalf("expected committed ABI deleted, ok=%v err=%v", okABI, err)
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
			t.Fatalf("R23-P2-03(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if gotABI, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !okABI || !bytes.Equal(gotABI, abiA) {
			t.Fatalf("R23-P2-03(A): unwound ABI=(%q,%v,%v), want %q", gotABI, okABI, err, abiA)
		}
	})

	t.Run("B_copied_published_B_with_dirty_C_end_preview_emits_B_to_absent_with_BlockHash_and_no_access_recording", func(t *testing.T) {
		_, _, _, s2, wOrig := setupPublishedB(t)
		if err := s2.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiC); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		cp.SetContract(addr, nil)
		jLenBefore := cp.journal.length()

		preview, err := cp.collectDomainChangesSince(0, 5)
		if err != nil {
			t.Fatal(err)
		}

		sawABI := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				sawABI = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiB) || ch.NextExists {
					t.Fatalf("R23-P2-03(B): preview ABI=(exists=%v prev=%q nextExists=%v), want B(%q)->absent (not dirty C!)", ch.PrevExists, ch.Prev, ch.NextExists, abiB)
				}
				if ch.BlockHash != b2Hash {
					t.Fatalf("R23-P2-03(B): preview ABI BlockHash=%s, want %s", ch.BlockHash.Hex(), b2Hash.Hex())
				}
			}
		}
		if !sawABI {
			t.Fatalf("R23-P2-03(B): preview omitted provisional ContractABI deletion: %+v", preview)
		}
		if cp.journal.length() != jLenBefore {
			t.Fatalf("R23-P2-03(B): preview mutated journal len %d -> %d", jLenBefore, cp.journal.length())
		}
		if cur, dirty := cp.stateObjects[addr].kvDirty[contractABICompositeKey]; !dirty || cur.deleted || !bytes.Equal(cur.val, abiC) {
			t.Fatalf("R23-P2-03(B): preview mutated live dirty ABI overlay: dirty=%v deleted=%v val=%q, want C", dirty, cur.deleted, cur.val)
		}

		// Also verify durable-fallback preview!
		sDur, err := New(tcommon.Hash(s2.originRoot), s2.db)
		if err != nil {
			t.Fatal(err)
		}
		sDur.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		sDur.SetContract(addr, nil)
		prevDur, err := sDur.collectDomainChangesSince(0, 5)
		if err != nil {
			t.Fatal(err)
		}
		sawDur := false
		for _, ch := range prevDur {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				sawDur = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiA) || ch.NextExists || ch.BlockHash != b2Hash {
					t.Fatalf("R23-P2-03(B): durable preview ABI=%+v, want A->absent with BlockHash=%s", ch, b2Hash.Hex())
				}
			}
		}
		if !sawDur {
			t.Fatalf("R23-P2-03(B): durable preview missed ABI deletion: %+v", prevDur)
		}
	})
}

// Round-24 R23-P2-04: Rejected same-height, different-hash implicit replacement
// reusing the original checkpoint writer MUST preserve the original recoverable
// checkpoint (and NOT poison the writer stale) so returning to (H, hashA) succeeds.
func TestRound24_R23P204_RejectedSameHeightDifferentHashSameWriterPreservesCheckpoint(t *testing.T) {
	addrA := testAddr(0x99)
	addrB := testAddr(0x9a)
	b1Hash := tcommon.Hash{31: 1}
	hashA := tcommon.Hash{31: 0x2a}
	hashB := tcommon.Hash{31: 0x2b}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 200)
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
	w1 := disk.NewBatch()
	s2.BeginDomainChangeJournalCapture(w1, 2, hashA, 2, 5)
	s2.AddBalance(addrA, 15)
	if err := s2.FlushDomainChangesSince(0, 2); err != nil {
		t.Fatal(err)
	}
	mA := s2.DomainChangeJournalMark()
	if mA == 0 || !s2.domainPublishCheckpoint.valid || s2.domainPublishCheckpoint.blockHash != hashA {
		t.Fatalf("setup: mA=%d cp=%+v", mA, s2.domainPublishCheckpoint)
	}

	// Implicitly attempt (2, hashB, w1) reusing w1 — MUST reject via implicitInitErr
	// BEFORE displacing (2, hashA) checkpoint or marking w1 stale!
	s2.BeginDomainChangeJournalCapture(w1, 2, hashB, 2, 5)
	if s2.changeSet.implicitInitErr == nil {
		t.Fatal("R23-P2-04: implicit (H, hashB, sameW) did not latch implicitInitErr")
	}
	if s2.hasStalePublishedWriter(2, w1) {
		t.Fatal("R23-P2-04: rejected (H, hashB, sameW) falsely marked legitimate checkpoint writer w1 stale")
	}
	if !s2.domainPublishCheckpoint.valid || s2.domainPublishCheckpoint.blockNum != 2 ||
		s2.domainPublishCheckpoint.blockHash != hashA || s2.domainPublishCheckpoint.publishedMark != mA {
		t.Fatalf("R23-P2-04: rejected (H, hashB, sameW) displaced original (H, hashA) checkpoint: %+v", s2.domainPublishCheckpoint)
	}
	if err := s2.FlushDomainChangesSince(mA, 3); err == nil {
		t.Fatal("R23-P2-04: FlushDomainChangesSince succeeded on rejected (H, hashB, sameW)")
	}
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: hashB, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
		t.Fatal("R23-P2-04: Commit succeeded on rejected (H, hashB, sameW)")
	}

	// Returning to (2, hashA, w1) at exact mark mA MUST succeed cleanly, commit, rebuild, and unwind!
	if err := s2.BeginDomainChangeJournalCaptureFromMark(w1, 2, hashA, 2, 5, mA); err != nil {
		t.Fatalf("R23-P2-04: returning to (2, hashA, w1) at mark %d failed: %v", mA, err)
	}
	s2.AddBalance(addrB, 44)
	if err := s2.FlushDomainChangesSince(mA, 3); err != nil {
		t.Fatal(err)
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: hashA, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := w1.Write(); err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: hashA, ParentHash: b1Hash, TxNum: 5},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("R23-P2-04: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-25 R24-P1-01: Empty-journal implicit reconstruction MUST reject
// unreplayable disabled-capture no-journal predecessors (both implicit journal
// capture and implicit stage), while valid reward-only capture without an
// unreplayable predecessor still succeeds and unwinds cleanly.
func TestRound25_R24P101_EmptyJournalImplicitReconstructionRejectsDisabledNoJournalPredecessor(t *testing.T) {
	addr := testAddr(0x9b)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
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
		return disk, db, r1
	}

	t.Run("A_disabled_reward_before_empty_journal_implicit_restart_rejected", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		// Step 1: disabled-capture reward sets disabledCaptureUnreplayableNoJournal.
		s2.AddAllowanceFinalReward(addr, 20)
		if !s2.disabledCaptureUnreplayableNoJournal || s2.journal.length() != 0 {
			t.Fatalf("setup: disabledUnreplayable=%v jLen=%d", s2.disabledCaptureUnreplayableNoJournal, s2.journal.length())
		}
		// Step 2: start capture, add second reward, disable, and implicitly restart (journal still empty!).
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		s2.AddAllowanceFinalReward(addr, 50)
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)
		if s2.journal.length() != 0 {
			t.Fatalf("expected empty ordinary journal, got %d", s2.journal.length())
		}

		// Both implicit BeginDomainChangeStage and implicit BeginDomainChangeJournalCapture MUST reject.
		if _, err := s2.BeginDomainChangeStage(disk.NewBatch(), txRange2); err == nil {
			t.Fatal("R24-P1-01(A): implicit BeginDomainChangeStage accepted empty-journal surviving reward after disabled reward")
		}
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		if s2.changeSet.implicitInitErr == nil {
			t.Fatal("R24-P1-01(A): implicit BeginDomainChangeJournalCapture did not latch implicitInitErr")
		}
		if err := s2.FlushDomainChangesSince(0, 5); err == nil {
			t.Fatal("R24-P1-01(A): FlushDomainChangesSince(0, 5) emitted wrong 20->70 instead of rejecting")
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R24-P1-01(A): Commit bypassed empty-journal unreplayable no-journal guard")
		}
	})

	t.Run("B_valid_reward_only_capture_without_disabled_predecessor_succeeds", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		s2.AddAllowanceFinalReward(addr, 50)
		s2.SetDomainChangeSetWriterRange(nil, 0, tcommon.Hash{}, 0, 0)

		w2 := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(w2, 2, b2Hash, 2, 5)
		if s2.changeSet.implicitInitErr != nil {
			t.Fatalf("R24-P1-01(B): unexpected implicitInitErr on valid reward-only restart: %v", s2.changeSet.implicitInitErr)
		}
		if err := s2.FlushDomainChangesSince(0, 5); err != nil {
			t.Fatal(err)
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w2.Write(); err != nil {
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
			t.Fatalf("R24-P1-01(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-25 R24-P1-02: Failed synchronous Commit() MUST roll back all commit-
// generated obj.kvDirty mutations (storage rows, optRow tombstones, metadata/ABI)
// while preserving caller-authored kvDirty entries, so RevertToSnapshot never
// leaves reverted storage rows observable or persistable.
func TestRound25_R24P102_FailedSyncCommitRollsBackCommitGeneratedStorageKVDirtyAcrossRevert(t *testing.T) {
	addr := testAddr(0x9c)
	slotK := tcommon.Hash{31: 0x42}
	val1 := tcommon.Hash{31: 0x99}
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x44}, 32), Version: 1}
	abiV1 := []byte("abi-keep-v1")

	store := &muhashFailStore{KeyValueStore: ethrawdb.NewMemoryDatabase()}
	defer store.Close()
	db := NewDatabase(rawdb.WrapKeyValueStore(store))
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta1)
	if err := s1.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiV1); err != nil {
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
	// Caller-authored dirty KV BEFORE snapshot MUST survive failed commit + revert.
	if err := s2.SetAccountKV(addr, kvdomains.AccountResourceAux, []byte("keep"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	snap := s2.Snapshot()
	s2.SetState(addr, slotK, val1)
	s2.SetContract(addr, nil)

	// Fail final bare-store backend batch write during synchronous Commit().
	store.fail = true
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
		t.Fatal("expected synchronous Commit to fail on injected batch write error")
	}
	store.fail = false
	if s2.Error() != nil {
		t.Fatalf("unexpected terminal error on pre-finalization sync commit failure: %v", s2.Error())
	}

	// Revert to snapshot: slotK and SetContract(nil) MUST be completely gone,
	// while caller-authored ("keep", "v1") MUST remain intact!
	s2.RevertToSnapshot(snap)
	if got, exists := s2.GetStateWithExist(addr, slotK); exists || got != (tcommon.Hash{}) {
		t.Fatalf("R24-P1-02: reverted storage slotK remained observable after failed Commit: got=(%x, exists=%v)", got, exists)
	}
	if gotKeep, okKeep, err := s2.GetAccountKV(addr, kvdomains.AccountResourceAux, []byte("keep")); err != nil || !okKeep || string(gotKeep) != "v1" {
		t.Fatalf("R24-P1-02: caller-authored kvDirty lost on failed Commit rollback: (%q,%v,%v)", gotKeep, okKeep, err)
	}

	// Retry Commit: only ("keep", "v1") commits; slotK stays absent and ABI stays intact!
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatalf("retry Commit failed: %v", err)
	}
	rowK := s2.LegacyTVMStorageRowKey(addr, slotK)
	if rawK, okK, err := rawdb.ReadStateKVLatest(store, addr, 0, kvdomains.ContractStorage, rowK[:]); err != nil || okK {
		t.Fatalf("R24-P1-02: reverted slotK leaked to disk on retry Commit: (%x,%v,%v)", rawK, okK, err)
	}
	if gotKeep, okKeep, err := rawdb.ReadStateKVLatest(store, addr, 0, kvdomains.AccountResourceAux, []byte("keep")); err != nil || !okKeep || string(gotKeep) != "v1" {
		t.Fatalf("R24-P1-02: caller-authored keep row missing on disk: (%q,%v,%v)", gotKeep, okKeep, err)
	}
	if gotABI, okABI, err := rawdb.ReadStateKVLatest(store, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !okABI || !bytes.Equal(gotABI, abiV1) {
		t.Fatalf("R24-P1-02: reverted SetContract(nil) deleted ABI on retry Commit: (%q,%v,%v)", gotABI, okABI, err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(store); err != nil || rebuilt != r2 {
		t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
}

// Round-25 R24-P2-01: Failed synchronous Commit() MUST preserve
// obj.accountKVGenerationDirty so retrying Commit() after ResetAccountKV writes
// the physical StateKVGeneration row and matches an uninterrupted commit root.
func TestRound25_R24P201_FailedSyncCommitPreservesAccountKVGenerationDirtyForRetry(t *testing.T) {
	addr := testAddr(0x9d)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	run := func(t *testing.T, injectFail bool) (ethdb.KeyValueStore, tcommon.Hash) {
		t.Helper()
		store := &muhashFailStore{KeyValueStore: ethrawdb.NewMemoryDatabase()}
		t.Cleanup(func() { _ = store.Close() })
		db := NewDatabase(rawdb.WrapKeyValueStore(store))
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addr, corepb.AccountType_Normal)
		s1.AddBalance(addr, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		if err := s2.ResetAccountKV(addr); err != nil {
			t.Fatal(err)
		}
		if injectFail {
			store.fail = true
			if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
				t.Fatal("expected Commit failure on injected batch error")
			}
			store.fail = false
			if obj := s2.stateObjects[addr]; obj == nil || !obj.accountKVGenerationDirty {
				t.Fatalf("R24-P2-01: accountKVGenerationDirty prematurely cleared on failed Commit: obj=%+v", obj)
			}
		}
		r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
		if err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(store); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		return store, r2
	}

	refStore, refRoot := run(t, false)
	retryStore, retryRoot := run(t, true)
	if retryRoot != refRoot {
		t.Fatalf("R24-P2-01: retry root=%s != uninterrupted root=%s", retryRoot.Hex(), refRoot.Hex())
	}
	gotGen, okGen, err := rawdb.ReadStateKVGeneration(retryStore, addr)
	if err != nil || !okGen || gotGen != 1 {
		t.Fatalf("R24-P2-01: retry persisted generation=(%d,%v,%v), want (1,true,nil)", gotGen, okGen, err)
	}
	if !reflect.DeepEqual(physicalRows(t, refStore), physicalRows(t, retryStore)) {
		t.Fatal("R24-P2-01: retry physical store differs from uninterrupted commit")
	}
}

// Round-25 R24-P2-02: Terminal checkAtomicParent() failure inside FlushLatest()
// when atomicUnflushed is true MUST invalidate StateDB immediately so an
// unscoped Commit() before scope.Discard() cannot bypass the failed scope.
func TestRound25_R24P202_TerminalParentCheckFailureInFlushLatestInvalidatesUnflushedStateDB(t *testing.T) {
	addr := testAddr(0x9e)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	injectedErr := errors.New("injected FlushLatest HEAD read error")

	mem := ethrawdb.NewMemoryDatabase()
	disk := &r23FailNthHeadGetDB{Database: mem, err: injectedErr}
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := s2.NewCommitScope()
	defer scope.Discard()
	s2.AddBalance(addr, 25)
	if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:       2,
		BlockHash:         b2Hash,
		ParentHash:        b1Hash,
		CommitmentTxNum:   2,
		FlushLatestDomain: func() error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	// Inject durable HEAD read failure on the subsequent scope.FlushLatest().
	disk.reads = 0
	disk.failAt = 1
	err = scope.FlushLatest()
	disk.failAt = 0
	if !errors.Is(err, injectedErr) {
		t.Fatalf("R24-P2-02: FlushLatest err=%v, want injected %v", err, injectedErr)
	}
	if s2.Error() == nil {
		t.Fatal("R24-P2-02: terminal FlushLatest checkAtomicParent failure did not invalidate StateDB")
	}

	// Before scope.Discard(), an unscoped Commit MUST be blocked instead of
	// silently writing into the doomed private atomicBuffer.
	s2.AddBalance(addr, 5)
	if _, err := s2.Commit(); err == nil {
		t.Fatal("R24-P2-02: unscoped Commit bypassed failed private CommitScope")
	}
	scope.Discard()
	if rebuilt, err := statedomains.RebuildMuHashCommitment(mem); err != nil || rebuilt != r1 {
		t.Fatalf("durable disk MuHash=%s err=%v, want unchanged r1=%s", rebuilt.Hex(), err, r1.Hex())
	}
}

// Round-25 R24-P2-03: Zero-net ABI insert + SetContract(nil) within the same
// interval (contract had metadata and NO durable ABI) MUST keep unchanged
// FlushFinal() retries idempotent after a transient metadata posting failure.
func TestRound25_R24P203_ZeroNetABIDeletionUnchangedFlushFinalRetrySucceeds(t *testing.T) {
	addr := testAddr(0x9f)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x55}, 32), Version: 1}
	injectedErr := errors.New("injected metadata posting failure")

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
	m1 := s1.DomainChangeJournalMark()
	s1.CreateAccount(addr, corepb.AccountType_Contract)
	s1.SetContract(addr, meta1) // NO ABI committed!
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
	w := disk.NewBatch()
	baseCfg := DefaultStateDomainChangePublicationConfig()
	failCfg := baseCfg
	failCfg.WriteBlock = nil
	failPosting := true
	failCfg.WritePostingIndex = func(dst ethdb.KeyValueWriter, ch *rawdb.StateDomainChange) error {
		if failPosting {
			return injectedErr
		}
		return baseCfg.WritePostingIndex(dst, ch)
	}
	stage, err := s2.BeginDomainChangeStageWithConfig(w, &rawdb.StateTxRange{
		BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
	}, failCfg)
	if err != nil {
		t.Fatal(err)
	}
	// Same interval: insert transient ABI (absent -> tmp) then clear contract metadata (tmp -> absent)!
	if err := s2.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, []byte("transient-abi")); err != nil {
		t.Fatal(err)
	}
	s2.SetContract(addr, nil)

	if err := stage.FlushFinal(); !errors.Is(err, injectedErr) {
		t.Fatalf("R24-P2-03: first FlushFinal err=%v, want injected %v", err, injectedErr)
	}
	jLenAfterFirst := s2.journal.length()

	failPosting = false
	if err := stage.FlushFinal(); err != nil {
		t.Fatalf("R24-P2-03: unchanged FlushFinal retry failed on zero-net ABI deletion: %v", err)
	}
	if s2.journal.length() != jLenAfterFirst {
		t.Fatalf("R24-P2-03: unchanged retry grew journal len %d -> %d", jLenAfterFirst, s2.journal.length())
	}
	r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(); err != nil {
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
		t.Fatalf("R24-P2-03: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
}

// Round-25 R24-P2-04: Public-API continuation on a Copy() reusing the parent's
// written writer MUST automatically inherit published sequence/format/tx-range
// without overwriting seq 1, reject hash/format/tx-range/unknown-writer/
// captureAtCommit mismatches, and leave fresh-writer speculative copies intact.
func TestRound25_R24P204_PublicAPICopiedSameWriterContinuationPreservesSeqAndRejectsMismatches(t *testing.T) {
	addrA := testAddr(0xa0)
	addrB := testAddr(0xa1)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	hashAlt := tcommon.Hash{31: 0x2f}

	setupParent := func(t *testing.T, packed bool) (ethdb.Database, *Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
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
		wOrig := disk.NewBatch()
		if packed {
			st, err := s2.BeginDomainChangeStage(wOrig, &rawdb.StateTxRange{
				BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
			})
			if err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addrA, 10)
			if err := st.FlushOrdinal(0, 0); err != nil {
				t.Fatal(err)
			}
			if err := st.FlushFinal(); err != nil {
				t.Fatal(err)
			}
		} else {
			s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
			s2.AddBalance(addrA, 10)
			if err := s2.FlushDomainChangesSince(0, 2); err != nil {
				t.Fatal(err)
			}
		}
		return disk, db, r1, s2, wOrig
	}

	for _, packed := range []bool{false, true} {
		name := "row_based"
		if packed {
			name = "packed"
		}
		t.Run("A_public_same_writer_continuation_"+name, func(t *testing.T) {
			disk, _, r1, s2, wOrig := setupParent(t, packed)
			cp, err := s2.Copy()
			if err != nil {
				t.Fatal(err)
			}
			cfg := DefaultStateDomainChangePublicationConfig()
			if !packed {
				cfg.WriteBlock = nil
			}
			stage, err := cp.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{
				BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5,
			}, cfg)
			if err != nil {
				t.Fatalf("R24-P2-04(%s): public same-writer continuation failed: %v", name, err)
			}
			if cp.changeSet.seq != 1 {
				t.Fatalf("R24-P2-04(%s): inherited seq=%d, want 1", name, cp.changeSet.seq)
			}
			cp.AddBalance(addrB, 20)
			if err := stage.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := wOrig.Write(); err != nil {
				t.Fatal(err)
			}
			var owners []tcommon.Address
			var seqs []uint64
			if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
				if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
					owners = append(owners, ch.Owner)
					seqs = append(seqs, ch.Seq)
				}
				return true, nil
			}); err != nil {
				t.Fatal(err)
			}
			if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 || owners[0] != addrA || owners[1] != addrB {
				t.Fatalf("R24-P2-04(%s): persisted rows owners=%v seqs=%v, want [addrA addrB] [1 2]", name, owners, seqs)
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
				t.Fatalf("R24-P2-04(%s): unwind=%s err=%v want=%s", name, uParent.Hex(), err, r1.Hex())
			}
		})
	}

	t.Run("B_rejects_mismatched_hash_format_txRange_unknown_writer_and_captureAtCommit_while_allowing_fresh_writer", func(t *testing.T) {
		disk, _, _, s2, wOrig := setupParent(t, false)
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		packedCfg := DefaultStateDomainChangePublicationConfig()

		// 1. Hash mismatch on same writer
		cp1, _ := s2.Copy()
		if _, err := cp1.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{BlockNum: 2, BlockHash: hashAlt, BeginTxNum: 2, EndTxNum: 5}, rowCfg); err == nil {
			t.Fatal("R24-P2-04(B): accepted mismatched blockHash on parent's writer")
		}
		// 2. Format mismatch (row parent -> packed stage on same writer)
		cp2, _ := s2.Copy()
		if _, err := cp2.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}, packedCfg); err == nil {
			t.Fatal("R24-P2-04(B): accepted packed stage over copied row-based writer")
		}
		// 3. Narrowed beginTxNum and backwards endTxNum
		cp3, _ := s2.Copy()
		if _, err := cp3.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 3, EndTxNum: 5}, rowCfg); err == nil {
			t.Fatal("R24-P2-04(B): accepted narrowed beginTxNum 3 > 2")
		}
		if _, err := cp3.BeginDomainChangeStageWithConfig(wOrig, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 1}, rowCfg); err == nil {
			t.Fatal("R24-P2-04(B): accepted endTxNum 1 < lastTxNum 2")
		}
		// 4. Unidentifiable writer (kvWriterUnknown: r21FuncWriter vs itself)
		sUnk, err := New(tcommon.Hash(s2.originRoot), s2.db)
		if err != nil {
			t.Fatal(err)
		}
		fw := r21FuncWriter{KeyValueWriter: disk.NewBatch(), Hook: func() {}}
		if compareKVWriters(fw, fw) != kvWriterUnknown {
			t.Fatalf("setup: expected compareKVWriters(fw, fw) == kvWriterUnknown, got %v", compareKVWriters(fw, fw))
		}
		sUnk.BeginDomainChangeJournalCapture(fw, 2, b2Hash, 2, 5)
		sUnk.AddBalance(addrA, 10)
		if err := sUnk.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		cp4, err := sUnk.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cp4.BeginDomainChangeStageWithConfig(fw, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}, rowCfg); err == nil {
			t.Fatal("R24-P2-04(B): accepted unidentifiable writer over copied published prefix")
		}
		// 5. Compatibility captureAtCommit on same writer rejected at Commit()
		cp5, _ := s2.Copy()
		cp5.SetDomainChangeSetWriterRange(wOrig, 2, b2Hash, 2, 5)
		cp5.AddBalance(addrB, 5)
		if _, _, err := cp5.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R24-P2-04(B): compatibility captureAtCommit succeeded over copied published writer")
		}
		// 6. Proven fresh writer works independently at seq=0!
		cp6, _ := s2.Copy()
		wFresh := disk.NewBatch()
		stFresh, err := cp6.BeginDomainChangeStageWithConfig(wFresh, &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}, packedCfg)
		if err != nil {
			t.Fatalf("R24-P2-04(B): fresh writer on Copy() unexpectedly rejected: %v", err)
		}
		if cp6.changeSet.seq != 0 {
			t.Fatalf("R24-P2-04(B): fresh writer inherited seq=%d, want 0", cp6.changeSet.seq)
		}
		cp6.AddBalance(addrB, 7)
		if err := stFresh.FlushFinal(); err != nil {
			t.Fatal(err)
		}
	})
}

// Round-26 R25-P1-02: Copy() MUST preserve unconsumed no-journal account and KV
// touches (and disabledCaptureUnreplayableNoJournal) so continuing on the parent's
// writer emits full durable -> final before-images and unwinds cleanly.
func TestRound26_R25P102_CopyPreservesPendingNoJournalAccountAndKVBeforeImages(t *testing.T) {
	addrA := testAddr(0xa4)
	addrB := testAddr(0xa5)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		if err := s1.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("nk"), []byte("v0")); err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
		if err := s1.FlushDomainChangesSince(m1, 1); err != nil {
			t.Fatal(err)
		}
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_pending_account_reward_survives_Copy_and_emits_0_to_70", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrB, 10)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Unflushed no-journal reward before Copy().
		s2.AddAllowanceFinalReward(addrA, 20)

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		stage, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatalf("R25-P1-02(A): copied same-writer stage init failed: %v", err)
		}
		cp.AddAllowanceFinalReward(addrA, 50)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}

		sawA := false
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest && ch.Owner == addrA {
				sawA = true
				var env StateAccountV3
				if err := decodeStateAccountV3Into(ch.Prev, &env); err != nil {
					t.Fatal(err)
				}
				acc, err := types.UnmarshalAccountStorageCoreV4(env.AccountProto, addrA)
				if err != nil {
					t.Fatal(err)
				}
				if acc.Allowance() != 0 {
					t.Fatalf("R25-P1-02(A): addrA before-image Allowance=%d, want durable 0 (lost pre-copy +20!)", acc.Allowance())
				}
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !sawA {
			t.Fatal("R25-P1-02(A): missing addrA history row")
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
			t.Fatalf("R25-P1-02(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_pending_no_journal_KV_survives_Copy_and_emits_v0_to_v2", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrB, 10)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("nk"), []byte("v1")); err != nil {
			t.Fatal(err)
		}

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		stage, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := cp.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("nk"), []byte("v2")); err != nil {
			t.Fatal(err)
		}
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}

		sawKV := false
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addrA && ch.Domain == kvdomains.AccountResourceAux && string(ch.Key) == "nk" {
				sawKV = true
				if !ch.PrevExists || string(ch.Prev) != "v0" {
					t.Fatalf("R25-P1-02(B): KV before-image=(%q,%v), want durable v0", ch.Prev, ch.PrevExists)
				}
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !sawKV {
			t.Fatal("R25-P1-02(B): missing nk KV history row")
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
			t.Fatalf("R25-P1-02(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addrA, 0, kvdomains.AccountResourceAux, []byte("nk")); err != nil || !ok || string(got) != "v0" {
			t.Fatalf("R25-P1-02(B): unwound nk=(%q,%v,%v), want v0", got, ok, err)
		}
	})

	t.Run("C_disabledCaptureUnreplayableNoJournal_propagated_across_Copy", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddAllowanceFinalReward(addrA, 20)
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if !cp.disabledCaptureUnreplayableNoJournal {
			t.Fatal("R25-P1-02(C): Copy() dropped disabledCaptureUnreplayableNoJournal")
		}
		if _, err := cp.BeginDomainChangeStage(disk.NewBatch(), txRange2); err == nil {
			t.Fatal("R25-P1-02(C): Copy() allowed stage init after inherited disabledCaptureUnreplayableNoJournal")
		}
	})
}

// Round-26 R25-P2-01: Terminal checkAtomicParent() failure at the entry of the
// next CommitWithStatsOptionsInScope MUST invalidate StateDB immediately when
// atomicUnflushed is true so an unscoped Commit cannot write into the doomed
// private atomicBuffer.
func TestRound26_R25P201_ScopedNextBlockHEADReadFailureInvalidatesUnflushedStateDB(t *testing.T) {
	addr := testAddr(0xa6)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	injectedErr := errors.New("injected block-3 scoped checkAtomicParent HEAD read error")

	mem := ethrawdb.NewMemoryDatabase()
	disk := &r23FailNthHeadGetDB{Database: mem, err: injectedErr}
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := s2.NewCommitScope()
	defer scope.Discard()
	hist2 := mem.NewBatch()
	s2.SetDomainChangeSetWriterRange(hist2, 2, b2Hash, 2, 2)
	s2.AddBalance(addr, 25)
	if _, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:       2,
		BlockHash:         b2Hash,
		ParentHash:        b1Hash,
		CommitmentTxNum:   2,
		FlushLatestDomain: func() error { return nil },
	}); err != nil {
		t.Fatal(err)
	}

	// Block 3: fail HEAD read on scoped CommitWithStatsOptionsInScope entry check.
	s2.AddBalance(addr, 10)
	disk.reads = 0
	disk.failAt = 1
	_, _, err = s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	})
	disk.failAt = 0
	if !errors.Is(err, injectedErr) {
		t.Fatalf("R25-P2-01: block-3 scoped commit err=%v, want injected %v", err, injectedErr)
	}
	if s2.Error() == nil {
		t.Fatal("R25-P2-01: checkAtomicParent failure did not invalidate StateDB with atomicUnflushed=true")
	}
	if !s2.hasStalePublishedWriter(2, hist2) {
		t.Fatal("R25-P2-01: checkAtomicParent failure did not mark pending block-2 history writer stale")
	}

	// Unscoped CommitWithStatsOptions BEFORE scope.Discard() MUST be blocked!
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	}); err == nil {
		t.Fatal("R25-P2-01: unscoped CommitWithStatsOptions bypassed failed private scope onto disposable atomicBuffer")
	}
	scope.Discard()
	if rebuilt, err := statedomains.RebuildMuHashCommitment(mem); err != nil || rebuilt != r1 {
		t.Fatalf("durable mem MuHash=%s err=%v, want unchanged r1=%s", rebuilt.Hex(), err, r1.Hex())
	}
}

// Round-26 R25-P2-02: On a Copy() with an inherited dirty ABI tombstone over a
// durable-only ABI (never published in block 2), SetContract(nil) + FlushFinal()
// MUST emit durable A -> absent (and raw end preview matches), while snapshot
// revert still restores the inherited dirty tombstone.
func TestRound26_R25P202_CopiedDurableOnlyABITombstoneEmitsBeforeImageAndRevertsCleanly(t *testing.T) {
	addr := testAddr(0xa7)
	addrB := testAddr(0xa8)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	meta1 := &contractpb.SmartContract{ContractAddress: addr.Bytes(), TrxHash: bytes.Repeat([]byte{0x66}, 32), Version: 1}
	abiA := []byte("abi-durable-only-A")

	setupCopiedTombstone := func(t *testing.T) (ethdb.Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addr, corepb.AccountType_Contract)
		s1.SetContract(addr, meta1)
		if err := s1.SetAccountKV(addr, kvdomains.ContractABI, contractABIKVKey, abiA); err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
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
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		// Publish ONLY unrelated addrB; ContractABI is NOT in published prefix!
		s2.AddBalance(addrB, 10)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Delete ABI without flushing, then Copy().
		if err := s2.DeleteAccountKV(addr, kvdomains.ContractABI, contractABIKVKey); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		return disk, r1, cp, wOrig
	}

	t.Run("A_FlushFinal_and_preview_emit_durable_A_to_absent_and_unwind_restores_A", func(t *testing.T) {
		disk, r1, cp, wOrig := setupCopiedTombstone(t)
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		stage, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		cp.SetContract(addr, nil)

		// Raw end-txNum preview MUST also synthesize durable A -> absent read-only.
		preview, err := cp.collectDomainChangesSince(0, 5)
		if err != nil {
			t.Fatal(err)
		}
		sawPreviewABI := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				sawPreviewABI = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiA) || ch.NextExists {
					t.Fatalf("R25-P2-02(A): preview ABI=%+v, want A(%q)->absent", ch, abiA)
				}
			}
		}
		if !sawPreviewABI {
			t.Fatalf("R25-P2-02(A): raw preview missed durable-only ABI deletion: %+v", preview)
		}

		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}

		sawABI := false
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addr && ch.Domain == kvdomains.ContractABI {
				sawABI = true
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiA) {
					t.Fatalf("R25-P2-02(A): persisted ABI before-image=(%q,%v), want %q", ch.Prev, ch.PrevExists, abiA)
				}
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if !sawABI {
			t.Fatal("R25-P2-02(A): FlushFinal omitted durable-only ABI A -> absent row")
		}
		if _, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || okABI {
			t.Fatalf("expected committed ABI deleted, ok=%v err=%v", okABI, err)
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
			t.Fatalf("R25-P2-02(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if gotABI, okABI, err := rawdb.ReadStateKVLatest(disk, addr, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !okABI || !bytes.Equal(gotABI, abiA) {
			t.Fatalf("R25-P2-02(A): unwound ABI=(%q,%v,%v), want %q", gotABI, okABI, err, abiA)
		}
	})

	t.Run("B_snapshot_revert_preserves_inherited_dirty_tombstone", func(t *testing.T) {
		_, _, cp, wOrig := setupCopiedTombstone(t)
		cp.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		snap := cp.Snapshot()
		cp.SetContract(addr, nil)
		if err := cp.stageFinalContractABIHistory(); err != nil {
			t.Fatal(err)
		}
		cp.RevertToSnapshot(snap)
		cur, dirty := cp.stateObjects[addr].kvDirty[contractABICompositeKey]
		if !dirty || !cur.deleted {
			t.Fatalf("R25-P2-02(B): snapshot revert corrupted inherited dirty ABI tombstone: dirty=%v deleted=%v val=%q", dirty, cur.deleted, cur.val)
		}
	})
}

// Round-26 R25-P2-03: (A) An intervening empty unwritten checkpoint on F MUST NOT
// suppress copied-prefix validation when later switching to parent's writer W;
// (B) writing rows onto a diverged writer F MUST mark parent's writer W stale
// under its original block height so W can never later be accepted at seq=0.
func TestRound26_R25P203_EmptyAndDivergedLocalCheckpointsDoNotBypassCopiedPrefixProtection(t *testing.T) {
	addrA := testAddr(0xa9)
	addrB := testAddr(0xaa)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	setupParent := func(t *testing.T) (ethdb.Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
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
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 15)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		return disk, r1, cp, wOrig
	}

	t.Run("A_empty_unwritten_checkpoint_on_F_then_FromMark_W_inherits_seq_1", func(t *testing.T) {
		disk, r1, cp, wOrig := setupParent(t)
		wFresh := disk.NewBatch()
		cp.BeginDomainChangeJournalCapture(wFresh, 2, b2Hash, 2, 5)
		if err := cp.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		if !cp.domainPublishCheckpoint.valid || cp.domainPublishCheckpoint.hasWrittenRows {
			t.Fatalf("setup: expected valid unwritten checkpoint, got %+v", cp.domainPublishCheckpoint)
		}

		// Switching to wOrig via FromMark(0) MUST adopt wOrig's copied prefix (seq=1), NOT seq=0!
		if err := cp.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 5, 0); err != nil {
			t.Fatalf("R25-P2-03(A): FromMark(wOrig, 0) failed after empty checkpoint: %v", err)
		}
		if cp.changeSet.seq != 1 {
			t.Fatalf("R25-P2-03(A): empty checkpoint bypassed copied prefix inheritance: seq=%d, want 1", cp.changeSet.seq)
		}
		cp.AddBalance(addrB, 30)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}

		var seqs []uint64
		var owners []tcommon.Address
		if err := rawdb.IterateStateDomainChangesByTxRange(disk, 2, 5, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch.FlatDomain == rawdb.StateFlatDomainAccountLatest {
				seqs = append(seqs, ch.Seq)
				owners = append(owners, ch.Owner)
			}
			return true, nil
		}); err != nil {
			t.Fatal(err)
		}
		if len(seqs) != 2 || seqs[0] != 1 || seqs[1] != 2 || owners[0] != addrA || owners[1] != addrB {
			t.Fatalf("R25-P2-03(A): persisted rows owners=%v seqs=%v, want [addrA addrB] [1 2]", owners, seqs)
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
			t.Fatalf("R25-P2-03(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_diverged_written_checkpoint_on_F_marks_parent_W_stale", func(t *testing.T) {
		disk, _, cp, wOrig := setupParent(t)
		wFresh := disk.NewBatch()
		cp.BeginDomainChangeJournalCapture(wFresh, 2, b2Hash, 2, 5)
		cp.AddBalance(addrB, 30)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		if !cp.hasStalePublishedWriter(2, wOrig) {
			t.Fatal("R25-P2-03(B): writing rows onto diverged fresh writer F did not mark parent's W stale")
		}
		if err := cp.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R25-P2-03(B): FromMark accepted stale parent writer W after diverged write on F")
		}
		rowCfg := DefaultStateDomainChangePublicationConfig()
		rowCfg.WriteBlock = nil
		if _, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg); err == nil {
			t.Fatal("R25-P2-03(B): BeginDomainChangeStage accepted stale parent writer W after diverged write on F")
		}
	})
}

// Round-26 R25-P2-04: Adopting a copied prefix MUST propagate publishedNoJournal
// and block mark-0 replay that would discard the pre-copy published prefix
// absent from the copied journal, while un-adopted fresh-writer speculative init
// on a Copy() remains allowed.
func TestRound26_R25P204_CopiedPublishedNoJournalAndAdoptedPrefixBlockIncompleteMark0Replay(t *testing.T) {
	addrA := testAddr(0xab)
	addrB := testAddr(0xac)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}

	setupParent := func(t *testing.T, useNoJournal bool) (ethdb.Database, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.BeginDomainChangeJournalCapture(disk, 1, b1Hash, 1, 1)
		m1 := s1.DomainChangeJournalMark()
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 200)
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
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		if useNoJournal {
			s2.AddAllowanceFinalReward(addrA, 50)
		} else {
			s2.AddBalance(addrA, 10)
		}
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		return disk, cp, wOrig
	}

	t.Run("A_copied_publishedNoJournal_blocks_mark0_replay_onto_fresh_F", func(t *testing.T) {
		disk, cp, wOrig := setupParent(t, true)
		cp.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		if !cp.domainCapturePublishedNoJournal {
			t.Fatal("R25-P2-04(A): adopting copied publishedNoJournal prefix did not latch domainCapturePublishedNoJournal")
		}
		cp.AddBalance(addrB, 20)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		if err := cp.BeginDomainChangeJournalCaptureFromMark(disk.NewBatch(), 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R25-P2-04(A): FromMark(F, 0) allowed incomplete replay discarding parent's published reward A")
		}
	})

	t.Run("B_copied_ordinary_adopted_prefix_blocks_mark0_replay_before_and_after_revert", func(t *testing.T) {
		disk, cp, wOrig := setupParent(t, false)
		snap0 := cp.Snapshot()
		cp.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		if !cp.domainCaptureAdoptedCopiedPrefix || !cp.domainPublishCheckpoint.fromCopiedPrefix {
			t.Fatal("R25-P2-04(B): adopting copied ordinary prefix did not latch fromCopiedPrefix / domainCaptureAdoptedCopiedPrefix")
		}
		cp.AddBalance(addrB, 20)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		if err := cp.BeginDomainChangeJournalCaptureFromMark(disk.NewBatch(), 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R25-P2-04(B): FromMark(F, 0) allowed incomplete replay discarding parent's published balance A")
		}
		// Even after reverting B clears domainPublishCheckpoint, sticky guard MUST still block mark-0 replay on F!
		cp.RevertToSnapshot(snap0)
		if err := cp.BeginDomainChangeJournalCaptureFromMark(disk.NewBatch(), 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R25-P2-04(B): post-revert FromMark(F, 0) bypassed sticky domainCaptureAdoptedCopiedPrefix")
		}
	})

	t.Run("C_unadopted_fresh_writer_speculative_init_remains_allowed", func(t *testing.T) {
		disk, cp, _ := setupParent(t, true)
		wFresh := disk.NewBatch()
		stage, err := cp.BeginDomainChangeStage(wFresh, txRange2)
		if err != nil {
			t.Fatalf("R25-P2-04(C): un-adopted fresh-writer speculative stage failed: %v", err)
		}
		if cp.changeSet.seq != 0 || cp.domainCapturePublishedNoJournal || cp.domainCaptureAdoptedCopiedPrefix {
			t.Fatalf("R25-P2-04(C): fresh writer unexpectedly adopted parent prefix: seq=%d pubNoJ=%v adopted=%v",
				cp.changeSet.seq, cp.domainCapturePublishedNoJournal, cp.domainCaptureAdoptedCopiedPrefix)
		}
		cp.AddBalance(addrB, 7)
		if err := stage.FlushFinal(); err != nil {
			t.Fatal(err)
		}
	})
}

func readBlockDomainChangesForTest(t *testing.T, db ethdb.Iteratee, blockNum uint64) []*rawdb.StateDomainChange {
	t.Helper()
	var rows []*rawdb.StateDomainChange
	if err := rawdb.IterateStateDomainChanges(db, blockNum, func(ch *rawdb.StateDomainChange) (bool, error) {
		rows = append(rows, ch)
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}

// Round-27 R26-P1-01: Copied-prefix adoption must NEVER overwrite a finalized
// local zero-row checkpoint (publishedMark > 0, publishedNoJournal == true, or
// non-empty baseline) in either explicit FromMark or implicit capture paths.
func TestRound27_R26P101_CopiedPrefixAdoptionRejectsFinalizedZeroRowCheckpoint(t *testing.T) {
	addrA := testAddr(0xb1)
	addrB := testAddr(0xb2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	setupParent := func(t *testing.T) (ethdb.Database, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 10)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		return disk, cp, wOrig
	}

	t.Run("A_zero_row_finalized_no_journal_checkpoint_blocks_W_adoption", func(t *testing.T) {
		disk, cp, wOrig := setupParent(t)
		wFresh := disk.NewBatch()
		cp.BeginDomainChangeJournalCapture(wFresh, 2, b2Hash, 2, 5)
		cp.AddAllowanceFinalReward(addrB, 50)
		cp.SetAllowance(addrB, 0)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		if cp.domainPublishCheckpoint.hasWrittenRows {
			t.Fatal("expected zero-row finalized checkpoint on F")
		}
		if !cp.domainPublishCheckpoint.hasAcceptedState() || !cp.domainPublishCheckpoint.publishedNoJournal || cp.domainPublishCheckpoint.publishedMark == 0 {
			t.Fatalf("unexpected local checkpoint state: %+v", cp.domainPublishCheckpoint)
		}
		if err := cp.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R26-P1-01(A): FromMark(W, 0) overwrote finalized zero-row checkpoint on F")
		}
		if _, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg); err == nil {
			t.Fatal("R26-P1-01(A): BeginDomainChangeStageWithConfig(W) overwrote finalized zero-row checkpoint on F")
		}
		if _, err := cp.BeginDomainChangeStageFromMarkWithConfig(wOrig, txRange2, 0, rowCfg); err == nil {
			t.Fatal("R26-P1-01(A): BeginDomainChangeStageFromMarkWithConfig(W, 0) overwrote finalized zero-row checkpoint on F")
		}
		cp.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		if cp.changeSet.implicitInitErr == nil {
			t.Fatal("R26-P1-01(A): implicit BeginDomainChangeJournalCapture(W) failed to reject finalized zero-row checkpoint")
		}
		if err := cp.FlushDomainChangesSince(cp.DomainChangeJournalMark(), 4); err == nil {
			t.Fatal("R26-P1-01(A): flush after rejected implicit BeginDomainChangeJournalCapture(W) succeeded")
		}
	})

	t.Run("B_zero_row_positive_mark_ordinary_checkpoint_blocks_W_adoption", func(t *testing.T) {
		disk, cp, wOrig := setupParent(t)
		wFresh := disk.NewBatch()
		cp.BeginDomainChangeJournalCapture(wFresh, 2, b2Hash, 2, 5)
		cp.AddBalance(addrB, 25)
		cp.SubBalance(addrB, 25)
		if err := cp.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		if cp.domainPublishCheckpoint.hasWrittenRows || !cp.domainPublishCheckpoint.hasAcceptedState() {
			t.Fatalf("expected zero-row positive-mark accepted checkpoint, got %+v", cp.domainPublishCheckpoint)
		}
		if err := cp.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R26-P1-01(B): FromMark(W, 0) overwrote zero-row positive-mark ordinary checkpoint")
		}
	})
}

// Round-27 R26-P1-02: Copy() / CopyBlockExecutionBase() during an active
// unpublished DomainChangeStage MUST build copiedPublished strictly from the
// genuinely published checkpoint baseline, never importing unpublished
// FlushOrdinal physicalKV values that shadow retained no-journal before-images.
func TestRound27_R26P102_CopyDuringUnpublishedStageDoesNotShadowRetainedKVBeforeImage(t *testing.T) {
	addrX := testAddr(0xb3)
	addrA := testAddr(0xb4)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	for _, tc := range []struct {
		name     string
		execCopy bool
		extraV2  bool
	}{
		{"Copy_emit_v0_to_v1", false, false},
		{"Copy_emit_v0_to_v2", false, true},
		{"CopyBlockExecutionBase_emit_v0_to_v1", true, false},
		{"CopyBlockExecutionBase_emit_v0_to_v2", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addrX, corepb.AccountType_Normal)
			s1.AddBalance(addrX, 100)
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			if err := s1.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v0")); err != nil {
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
			wOrig := disk.NewBatch()
			s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
			s2.AddBalance(addrX, 15)
			if err := s2.FlushDomainChangesSince(0, 2); err != nil {
				t.Fatal(err)
			}

			// Continue with an unpublished row-based stage on W: FlushOrdinal buffers v0->v1 only in st1.
			st1, err := s2.BeginDomainChangeStageFromMarkWithConfig(wOrig, txRange2, s2.DomainChangeJournalMark(), rowCfg)
			if err != nil {
				t.Fatal(err)
			}
			m1 := st1.JournalMark()
			if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v1")); err != nil {
				t.Fatal(err)
			}
			if err := st1.FlushOrdinal(m1, 1); err != nil {
				t.Fatal(err)
			}
			if !s2.domainCaptureHasUnpublishedStage {
				t.Fatal("expected active unpublished stage on parent")
			}

			var cp *StateDB
			if tc.execCopy {
				cp, err = s2.CopyBlockExecutionBase()
			} else {
				cp, err = s2.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}
			fk := flushedPhysicalKVKey{addr: addrA, gen: 0, domain: kvdomains.AccountResourceAux, key: "K"}
			if cp.copiedPublished != nil {
				if _, shadowed := cp.copiedPublished.physicalKV[fk]; shadowed {
					t.Fatal("R26-P1-02: Copy imported unpublished FlushOrdinal physicalKV K=v1 into copiedPublished")
				}
			}
			if !cp.copiedHasUnpublishedStage {
				t.Fatal("R27-P2-01/P2-04: mid-stage copy must latch copiedHasUnpublishedStage")
			}
			// Speculative read on mid-stage copy sees buffered v1 cleanly.
			if got, ok, err := cp.GetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K")); err != nil || !ok || string(got) != "v1" {
				t.Fatalf("speculative mid-stage GetAccountKV=(%q,%v,%v), want v1", got, ok, err)
			}
			if tc.extraV2 {
				if err := cp.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v2")); err != nil {
					t.Fatal(err)
				}
			}
			// Authoritative capture/stage init and direct Commit MUST fail closed on mid-stage copy.
			if _, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg); err == nil {
				t.Fatal("R27-P2-01: mid-stage copy unexpectedly allowed BeginDomainChangeStageWithConfig")
			}
			if err := cp.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 5, 0); err == nil {
				t.Fatal("R27-P2-01: mid-stage copy unexpectedly allowed BeginDomainChangeJournalCaptureFromMark")
			}
			if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
				t.Fatal("R27-P2-04: mid-stage copy unexpectedly allowed direct Commit without finishing parent stage")
			}
			// Finishing the parent stage st1 still commits and unwinds cleanly without corruption.
			if err := st1.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := wOrig.Write(); err != nil {
				t.Fatal(err)
			}
			if got, ok, err := rawdb.ReadStateKVLatest(disk, addrA, 0, kvdomains.AccountResourceAux, []byte("K")); err != nil || !ok || string(got) != "v1" {
				t.Fatalf("parent latest K=(%q,%v,%v), want v1", got, ok, err)
			}
			rows := readBlockDomainChangesForTest(t, disk, 2)
			foundK := false
			for _, row := range rows {
				if row.FlatDomain == rawdb.StateFlatDomainKVLatest && row.Owner == addrA && row.Domain == kvdomains.AccountResourceAux && string(row.Key) == "K" {
					if !row.PrevExists || string(row.Prev) != "v0" {
						t.Fatalf("R26-P1-02: persisted K inverse row prev=(%q,%v), want (v0,true)", row.Prev, row.PrevExists)
					}
					foundK = true
				}
			}
			if !foundK {
				t.Fatalf("R26-P1-02: missing K history row in %d rows", len(rows))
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
				t.Fatalf("R26-P1-02: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			if got, ok, err := rawdb.ReadStateKVLatest(disk, addrA, 0, kvdomains.AccountResourceAux, []byte("K")); err != nil || !ok || string(got) != "v0" {
				t.Fatalf("R26-P1-02: unwound K=(%q,%v,%v), want v0", got, ok, err)
			}
		})
	}
}

// Round-27 R26-P1-03: Copy() / CopyBlockExecutionBase() MUST preserve parent's
// unpublished ordinary journal history (history-only, keeping cp.journal empty
// for independent rollback) interleaved with pending no-journal mutations.
func TestRound27_R26P103_CopyPreservesUnpublishedParentJournalWithPendingNoJournalMutations(t *testing.T) {
	addrX := testAddr(0xb5)
	addrA := testAddr(0xb6)
	addrC := testAddr(0xb7)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	t.Run("A_SetAccountKVFinal_absent_owner_preserves_account_creation_and_KV", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrX, corepb.AccountType_Normal)
		s1.AddBalance(addrX, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrX, 5)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Absent address addrA: SetAccountKVFinal creates addrA in journal and writes K via no-journal.
		if err := s2.SetAccountKVFinal(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v1")); err != nil {
			t.Fatal(err)
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if cp.journal.length() != 0 {
			t.Fatalf("R26-P1-03(A): copied rollback journal must start empty, got len=%d", cp.journal.length())
		}
		st, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		if raw, ok, err := rawdb.ReadStateAccountLatest(disk, addrA); err != nil || !ok || len(raw) == 0 {
			t.Fatalf("R26-P1-03(A): expected committed addrA latest account, got (%x,%v,%v)", raw, ok, err)
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addrA, 0, kvdomains.AccountResourceAux, []byte("K")); err != nil || !ok || string(got) != "v1" {
			t.Fatalf("R26-P1-03(A): committed K=(%q,%v,%v), want v1", got, ok, err)
		}
		rows := readBlockDomainChangesForTest(t, disk, 2)
		sawAccA, sawKVA := false, false
		for _, row := range rows {
			if row.FlatDomain == rawdb.StateFlatDomainAccountLatest && row.Owner == addrA {
				if row.PrevExists {
					t.Fatalf("R26-P1-03(A): persisted addrA account inverse row prevExists=%v, want false (absent)", row.PrevExists)
				}
				sawAccA = true
			}
			if row.FlatDomain == rawdb.StateFlatDomainKVLatest && row.Owner == addrA && string(row.Key) == "K" {
				if row.PrevExists {
					t.Fatalf("R26-P1-03(A): persisted addrA KV inverse row prev=(%q,%v), want absent", row.Prev, row.PrevExists)
				}
				sawKVA = true
			}
		}
		if !sawAccA || !sawKVA {
			t.Fatalf("R26-P1-03(A): missing account (%v) or KV (%v) creation row", sawAccA, sawKVA)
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
			t.Fatalf("R26-P1-03(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if raw, ok, err := rawdb.ReadStateAccountLatest(disk, addrA); err != nil || ok || len(raw) != 0 {
			t.Fatalf("R26-P1-03(A): unwound addrA still present (%x, %v, %v)", raw, ok, err)
		}
	})

	t.Run("B_unflushed_AddBalance_plus_reward_preserves_earliest_before_image_and_empty_rollback", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrX, corepb.AccountType_Normal)
		s1.AddBalance(addrX, 100)
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrC, corepb.AccountType_Normal)
		s1.AddBalance(addrC, 10)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrX, 5)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Unflushed ordinary balance mutation + final reward on same account A.
		s2.AddBalance(addrA, 50)
		s2.AddAllowanceFinalReward(addrA, 20)

		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		// Independent rollback on copy must revert post-copy C without dropping pre-copy A.
		snap := cp.Snapshot()
		cp.AddBalance(addrC, 99)
		cp.RevertToSnapshot(snap)
		if got := cp.GetBalance(addrC); got != 10 {
			t.Fatalf("R26-P1-03(B): revert failed for C: got %d want 10", got)
		}
		if got := cp.GetBalance(addrA); got != 150 {
			t.Fatalf("R26-P1-03(B): revert clobbered inherited A balance: got %d want 150", got)
		}

		st, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		// Unflushed inherited unpublished history must block Commit until flushed.
		if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R26-P1-03(B): Commit succeeded with un-flushed inherited pre-copy unpublished history")
		}
		cp.AddAllowanceFinalReward(addrA, 50)
		if err := st.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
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
			t.Fatalf("R26-P1-03(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		checkS, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		if checkS.GetBalance(addrA) != 100 || checkS.GetAllowance(addrA) != 0 {
			t.Fatalf("R26-P1-03(B): unwound A=(bal=%d,allow=%d), want (100,0)", checkS.GetBalance(addrA), checkS.GetAllowance(addrA))
		}
	})

	t.Run("C_nested_copy_preserves_unflushed_chain_and_post_drain_revert_guard", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrC, corepb.AccountType_Normal)
		s1.AddBalance(addrC, 200)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		// Parent has unflushed A (+50) with no published prefix yet.
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		s2.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
		s2.AddBalance(addrA, 50)

		c1, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		// c1 adds unflushed C (+30) before copying (no mid-stage FlushOrdinal).
		c1.AddBalance(addrC, 30)

		// Nested copy c2 from c1 must retain BOTH A (+50) and C (+30).
		c2, err := c1.Copy()
		if err != nil {
			t.Fatal(err)
		}
		w2 := disk.NewBatch()
		c2.BeginDomainChangeJournalCapture(w2, 2, b2Hash, 2, 5)
		if err := c2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		// Draining copiedUnpublished on genuine publish latches domainCapturePublishedNoJournal
		// so a post-revert FromMark(F, 0) cannot lose A or C.
		snap0 := c2.Snapshot()
		c2.AddBalance(addrX, 1)
		if err := c2.FlushDomainChangesSince(0, 3); err != nil {
			t.Fatal(err)
		}
		c2.RevertToSnapshot(snap0)
		if err := c2.BeginDomainChangeJournalCaptureFromMark(disk.NewBatch(), 2, b2Hash, 2, 5, 0); err == nil {
			t.Fatal("R26-P1-03(C): post-revert FromMark(F, 0) allowed replay after draining copiedUnpublished history")
		}

		// Independent clean nested copy c3 publishes and unwinds cleanly.
		c3, err := c1.Copy()
		if err != nil {
			t.Fatal(err)
		}
		w3 := disk.NewBatch()
		st3, err := c3.BeginDomainChangeStageWithConfig(w3, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := st3.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := c3.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := w3.Write(); err != nil {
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
			t.Fatalf("R26-P1-03(C): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-27 R26-P2-01: Even when a previous block inside a bare-store CommitScope
// flushed cleanly (atomicUnflushed == false), a failed next-block scoped HEAD
// read leaves the private atomicBuffer installed; unscoped CommitWithStatsOptions
// (or another scope) MUST be rejected until the active scope is closed/discarded.
func TestRound27_R26P201_CleanFailedAtomicScopeBlocksUnscopedCommitUntilDiscarded(t *testing.T) {
	addr := testAddr(0xb8)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	b3Hash := tcommon.Hash{31: 3}
	injectedErr := errors.New("injected transient block-3 HEAD read error")

	mem := ethrawdb.NewMemoryDatabase()
	disk := &r23FailNthHeadGetDB{Database: mem, err: injectedErr}
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := s2.NewCommitScope()
	defer scope.Discard()
	if s2.activeAtomicScope != scope {
		t.Fatal("expected NewCommitScope on bare store to register activeAtomicScope")
	}
	// Block 2 flushes cleanly (no deferred FlushLatestDomain -> atomicUnflushed == false).
	s2.AddBalance(addr, 25)
	r2, _, err := s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:     2,
		BlockHash:       b2Hash,
		ParentHash:      b1Hash,
		CommitmentTxNum: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if scope.atomicUnflushed {
		t.Fatal("expected clean block-2 flush to leave atomicUnflushed == false")
	}

	// Block 3: fail HEAD read transiently in CommitWithStatsOptionsInScope.
	s2.AddBalance(addr, 10)
	disk.reads = 0
	disk.failAt = 1
	_, _, err = s2.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	})
	disk.failAt = 0
	if !errors.Is(err, injectedErr) {
		t.Fatalf("R26-P2-01: expected injected HEAD read err, got %v", err)
	}
	if s2.Error() != nil {
		t.Fatalf("R26-P2-01: clean scope failure unexpectedly invalidated StateDB: %v", s2.Error())
	}

	// Backend recovered, but failed scope still owns atomicBuffer: unscoped Commit MUST fail.
	if _, _, err := s2.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	}); err == nil {
		t.Fatal("R26-P2-01: unscoped CommitWithStatsOptions succeeded into disposable private atomicBuffer")
	}
	// Another scope constructed while scope owns atomicBuffer MUST also be rejected.
	otherScope := s2.NewCommitScope()
	if _, _, err := s2.CommitWithStatsOptionsInScope(otherScope, CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	}); err == nil {
		t.Fatal("R26-P2-01: secondary scope bypassed activeAtomicScope ownership check")
	}
	otherScope.Discard()

	// Durable HEAD must still be at block 2.
	head, present, err := rawdb.ReadStateCommitmentHead(mem)
	if err != nil || !present || head.Root != r2 || head.BlockNum != 2 {
		t.Fatalf("R26-P2-01: durable head=(%+v,%v,%v), want block 2 root %s", head, present, err, r2.Hex())
	}

	// After discarding the failed scope, activeAtomicScope detaches cleanly and unscoped Commit succeeds durably!
	scope.Discard()
	if s2.activeAtomicScope != nil {
		t.Fatal("R26-P2-01: scope.Discard() did not clear activeAtomicScope")
	}
	r3, _, err := s2.CommitWithStatsOptions(CommitOptions{
		BlockNumber:     3,
		BlockHash:       b3Hash,
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	})
	if err != nil {
		t.Fatalf("R26-P2-01: unscoped commit after scope.Discard() failed: %v", err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(mem); err != nil || rebuilt != r3 {
		t.Fatalf("R26-P2-01: post-recovery MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r3.Hex())
	}
}

// Round-27 R26-P2-02: Post-copy ABI rewrite (B) followed by SetContract(nil) over
// an inherited pre-copy unpublished ABI deletion (or live update X) MUST preserve
// durable ABI A as the history before-image in both raw preview and FlushFinal.
func TestRound27_R26P202_CopiedUnpublishedABIRewriteAndDeletionEmitDurableBeforeImage(t *testing.T) {
	addrOther := testAddr(0xb9)
	addrContract := testAddr(0xba)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil
	abiA := []byte(`{"entrys":[{"name":"durableA","type":"Function"}]}`)
	abiX := []byte(`{"entrys":[{"name":"unflushedX","type":"Function"}]}`)
	abiB := []byte(`{"entrys":[{"name":"copiedB","type":"Function"}]}`)

	setupCopiedContract := func(t *testing.T, parentDelete bool) (ethdb.Database, *Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrOther, corepb.AccountType_Normal)
		s1.AddBalance(addrOther, 100)
		s1.CreateAccount(addrContract, corepb.AccountType_Contract)
		s1.SetContract(addrContract, &contractpb.SmartContract{ContractAddress: addrContract.Bytes(), Name: "R27Contract"})
		if err := s1.SetAccountKV(addrContract, kvdomains.ContractABI, contractABIKVKey, abiA); err != nil {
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
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
		s2.AddBalance(addrOther, 7)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		if parentDelete {
			if err := s2.DeleteAccountKV(addrContract, kvdomains.ContractABI, contractABIKVKey); err != nil {
				t.Fatal(err)
			}
		} else {
			if err := s2.SetAccountKV(addrContract, kvdomains.ContractABI, contractABIKVKey, abiX); err != nil {
				t.Fatal(err)
			}
		}
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1, cp, wOrig
	}

	t.Run("A_inherited_tombstone_rewritten_to_B_then_SetContract_nil_emits_A_to_absent", func(t *testing.T) {
		disk, _, r1, cp, wOrig := setupCopiedContract(t, true)
		st, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := cp.SetAccountKV(addrContract, kvdomains.ContractABI, contractABIKVKey, abiB); err != nil {
			t.Fatal(err)
		}
		cp.SetContract(addrContract, nil)

		// Raw end-txNum preview MUST emit durable ABI A -> absent.
		preview, err := cp.collectDomainChangesSince(0, txRange2.EndTxNum)
		if err != nil {
			t.Fatal(err)
		}
		sawPreviewABI := false
		for _, ch := range preview {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addrContract && ch.Domain == kvdomains.ContractABI {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiA) || ch.NextExists {
					t.Fatalf("R26-P2-02(A): preview ABI=(%q,%v)->(%q,%v), want A->absent", ch.Prev, ch.PrevExists, ch.Next, ch.NextExists)
				}
				sawPreviewABI = true
			}
		}
		if !sawPreviewABI {
			t.Fatalf("R26-P2-02(A): preview omitted ABI deletion A->absent in %+v", preview)
		}

		// Real FlushFinal + Commit + Unwind MUST delete durable ABI A and restore it cleanly.
		if err := st.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		if _, ok, err := rawdb.ReadStateKVLatest(disk, addrContract, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || ok {
			t.Fatalf("R26-P2-02(A): expected ABI deleted after commit, got ok=%v err=%v", ok, err)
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
			t.Fatalf("R26-P2-02(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addrContract, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !ok || !bytes.Equal(got, abiA) {
			t.Fatalf("R26-P2-02(A): unwound ABI=(%q,%v,%v), want A", got, ok, err)
		}
	})

	t.Run("B_inherited_unpublished_live_update_X_rewritten_to_B_emits_A_to_B", func(t *testing.T) {
		disk, _, r1, cp, wOrig := setupCopiedContract(t, false)
		st, err := cp.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := cp.SetAccountKV(addrContract, kvdomains.ContractABI, contractABIKVKey, abiB); err != nil {
			t.Fatal(err)
		}
		if err := st.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addrContract, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !ok || !bytes.Equal(got, abiB) {
			t.Fatalf("R26-P2-02(B): committed ABI=(%q,%v,%v), want B", got, ok, err)
		}
		rows := readBlockDomainChangesForTest(t, disk, 2)
		sawABI := false
		for _, ch := range rows {
			if ch.FlatDomain == rawdb.StateFlatDomainKVLatest && ch.Owner == addrContract && ch.Domain == kvdomains.ContractABI {
				if !ch.PrevExists || !bytes.Equal(ch.Prev, abiA) {
					t.Fatalf("R26-P2-02(B): persisted ABI inverse row prev=(%q,%v), want (A,true)", ch.Prev, ch.PrevExists)
				}
				sawABI = true
			}
		}
		if !sawABI {
			t.Fatal("R26-P2-02(B): missing ABI A->B row")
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
			t.Fatalf("R26-P2-02(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		if got, ok, err := rawdb.ReadStateKVLatest(disk, addrContract, 0, kvdomains.ContractABI, contractABIKVKey); err != nil || !ok || !bytes.Equal(got, abiA) {
			t.Fatalf("R26-P2-02(B): unwound ABI=(%q,%v,%v), want A", got, ok, err)
		}
	})
}

// Round-27 R26-P2-03: Nested Copy() and CopyBlockExecutionBase() MUST preserve
// stale-writer registries (with retryStageEpoch stripped) so C2 := C1.Copy()
// cannot reopen parent's stale writer W at seq 0.
func TestRound27_R26P203_NestedCopyPreservesStaleParentWriters(t *testing.T) {
	addrA := testAddr(0xbb)
	addrB := testAddr(0xbc)
	addrC := testAddr(0xbd)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	for _, execCopy := range []bool{false, true} {
		name := "Copy"
		if execCopy {
			name = "CopyBlockExecutionBase"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
			s1.CreateAccount(addrC, corepb.AccountType_Normal)
			s1.AddBalance(addrC, 100)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			// Parent publishes seq 1 and seq 2 onto W.
			s2, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			wOrig := disk.NewBatch()
			s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 6)
			s2.AddBalance(addrA, 10)
			if err := s2.FlushDomainChangesSince(0, 2); err != nil {
				t.Fatal(err)
			}
			s2.AddBalance(addrB, 20)
			if err := s2.FlushDomainChangesSince(s2.DomainChangeJournalMark(), 3); err != nil {
				t.Fatal(err)
			}

			// C1 diverges onto F, marking W stale.
			c1, err := s2.Copy()
			if err != nil {
				t.Fatal(err)
			}
			wFresh := disk.NewBatch()
			c1.BeginDomainChangeJournalCapture(wFresh, 2, b2Hash, 2, 6)
			c1.AddBalance(addrC, 30)
			if err := c1.FlushDomainChangesSince(0, 4); err != nil {
				t.Fatal(err)
			}
			if !c1.hasStalePublishedWriter(2, wOrig) {
				t.Fatal("expected C1 to mark W stale after divergent write to F")
			}
			// Also record a retryable stale writer on C1 and ensure Copy strips retryStageEpoch.
			wRetry := disk.NewBatch()
			c1.recordStalePublishedWriterWithEpoch(2, wRetry, 77)

			var c2 *StateDB
			if execCopy {
				c2, err = c1.CopyBlockExecutionBase()
			} else {
				c2, err = c1.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}
			if !c2.hasStalePublishedWriter(2, wOrig) {
				t.Fatal("R26-P2-03: nested copy dropped stale parent writer W")
			}
			if !c2.hasStalePublishedWriterExceptRetryEpoch(2, wRetry, 77) {
				t.Fatal("R26-P2-03: nested copy improperly transferred stage-specific retryStageEpoch authorization")
			}
			if err := c2.BeginDomainChangeJournalCaptureFromMark(wOrig, 2, b2Hash, 2, 6, 0); err == nil {
				t.Fatal("R26-P2-03: nested copy accepted stale parent writer W via FromMark(0)")
			}
			if _, err := c2.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg); err == nil {
				t.Fatal("R26-P2-03: nested copy accepted stale parent writer W via BeginDomainChangeStageWithConfig")
			}
			c2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 6)
			if c2.changeSet.implicitInitErr == nil {
				t.Fatal("R26-P2-03: nested copy implicit capture did not reject stale parent writer W")
			}
		})
	}
}

// Round-27 R26-P2-04: Independent speculative fresh-writer capture on F remains
// allowed for init and FlushFinal(), but authoritative Commit() MUST be rejected
// on both C1 and any nested C2 := C1.Copy() adopting F when parent's published
// prefix was never adopted or transferred.
func TestRound27_R26P204_SpeculativeFreshWriterCaptureCannotCommitIncompleteBlockHistory(t *testing.T) {
	addrA := testAddr(0xbe)
	addrB := testAddr(0xbf)
	addrC := testAddr(0xc0)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 6}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil
	packedCfg := DefaultStateDomainChangePublicationConfig()

	setupParent := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash, *StateDB, ethdb.Batch) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		s1.CreateAccount(addrC, corepb.AccountType_Normal)
		s1.AddBalance(addrC, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		wOrig := disk.NewBatch()
		s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 6)
		s2.AddAllowanceFinalReward(addrA, 50)
		if err := s2.FlushDomainChangesSince(0, 2); err != nil {
			t.Fatal(err)
		}
		return disk, db, r1, s2, wOrig
	}

	for _, tc := range []struct {
		name string
		cfg  StateDomainChangePublicationConfig
	}{
		{"packed_fresh_F", packedCfg},
		{"row_fresh_F", rowCfg},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk, _, _, s2, _ := setupParent(t)
			c1, err := s2.Copy()
			if err != nil {
				t.Fatal(err)
			}
			wFresh := disk.NewBatch()
			st1, err := c1.BeginDomainChangeStageWithConfig(wFresh, txRange2, tc.cfg)
			if err != nil {
				t.Fatalf("R26-P2-04: speculative stage init on fresh F should succeed: %v", err)
			}
			c1.AddBalance(addrB, 15)
			if err := st1.FlushFinal(); err != nil {
				t.Fatalf("R26-P2-04: speculative FlushFinal on fresh F should succeed: %v", err)
			}
			// Authoritative same-block Commit on C1 MUST be rejected (A's reward missing from F).
			if _, _, err := c1.CommitWithStatsOptions(CommitOptions{
				BlockNumber:     2,
				BlockHash:       b2Hash,
				ParentHash:      b1Hash,
				CommitmentTxNum: 6,
			}); err == nil {
				t.Fatal("R26-P2-04: C1 authoritatively committed incomplete block history on fresh writer F")
			}

			// Nested copy C2 adopting incomplete F MUST ALSO reject authoritative Commit.
			c2, err := c1.Copy()
			if err != nil {
				t.Fatal(err)
			}
			if c2.copiedPublished == nil || !c2.copiedPublished.prefix.incomplete {
				t.Fatalf("R26-P2-04: nested copy did not propagate incomplete flag on copied prefix: %+v", c2.copiedPublished)
			}
			st2, err := c2.BeginDomainChangeStageWithConfig(wFresh, txRange2, tc.cfg)
			if err != nil {
				t.Fatal(err)
			}
			c2.AddBalance(addrC, 5)
			if err := st2.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			if _, _, err := c2.CommitWithStatsOptions(CommitOptions{
				BlockNumber:     2,
				BlockHash:       b2Hash,
				ParentHash:      b1Hash,
				CommitmentTxNum: 6,
			}); err == nil {
				t.Fatal("R26-P2-04: nested copy C2 adopting incomplete F authoritatively committed missing block history")
			}
		})
	}

	t.Run("positive_control_adopted_W_commits_and_unwinds_cleanly", func(t *testing.T) {
		disk, _, r1, s2, wOrig := setupParent(t)
		c3, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		st3, err := c3.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		c3.AddBalance(addrB, 15)
		if err := st3.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		r2, _, err := c3.CommitWithStatsOptions(CommitOptions{
			BlockNumber:     2,
			BlockHash:       b2Hash,
			ParentHash:      b1Hash,
			CommitmentTxNum: 6,
		})
		if err != nil {
			t.Fatalf("R26-P2-04 positive control: Commit with adopted W failed: %v", err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 6},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("R26-P2-04 positive control: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
	})
}

// Round-28 R27-P1-01: Mutations performed on a Copy() that carries a valid
// copiedPublished prefix BEFORE capture initialization MUST record full
// replayable journal/no-journal entries so a nested copy c2 := c1.Copy()
// preserves them when continuing publication on W and unwinding to parent.
func TestRound28_R27P101_NestedCopyPreservesPreCaptureMutationsAfterPublishedPrefix(t *testing.T) {
	addrX := testAddr(0xc1)
	addrA := testAddr(0xc2)
	addrB := testAddr(0xc3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addrX, corepb.AccountType_Normal)
	s1.AddBalance(addrX, 100)
	s1.CreateAccount(addrA, corepb.AccountType_Normal)
	s1.AddBalance(addrA, 100)
	s1.CreateAccount(addrB, corepb.AccountType_Normal)
	s1.AddBalance(addrB, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	// Parent publishes X onto W over [2,5].
	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	wOrig := disk.NewBatch()
	s2.BeginDomainChangeJournalCapture(wOrig, 2, b2Hash, 2, 5)
	s2.AddBalance(addrX, 5)
	if err := s2.FlushDomainChangesSince(0, 2); err != nil {
		t.Fatal(err)
	}

	// Copy c1 inherits valid copiedPublished prefix; mutate A (balance) and B (reward)
	// BEFORE initializing capture on c1, then take nested copy c2.
	c1, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	c1.AddBalance(addrA, 50)
	c1.AddAllowanceFinalReward(addrB, 25)
	if c1.disabledCaptureUnreplayableNoJournal {
		t.Fatal("R27-P1-01: c1 with copiedPublished prefix wrongly marked no-journal reward unreplayable")
	}

	c2, err := c1.Copy()
	if err != nil {
		t.Fatal(err)
	}
	st, err := c2.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
	if err != nil {
		t.Fatalf("R27-P1-01: nested copy stage init failed: %v", err)
	}
	if err := st.FlushFinal(); err != nil {
		t.Fatal(err)
	}
	r2, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := wOrig.Write(); err != nil {
		t.Fatal(err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("R27-P1-01: MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
	uParent, err := statedomains.UnwindMuHashCommitment(
		disk,
		statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
		statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
		r1,
	)
	if err != nil || uParent != r1 {
		t.Fatalf("R27-P1-01: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
	}
	checkS, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	if checkS.GetBalance(addrA) != 100 || checkS.GetAllowance(addrB) != 0 {
		t.Fatalf("R27-P1-01: unwound state A.bal=%d B.allow=%d, want (100,0)", checkS.GetBalance(addrA), checkS.GetAllowance(addrB))
	}
}

// Round-28 R27-P2-01 + R27-P2-04: Copying an active unpublished DomainChangeStage
// after FlushOrdinal MUST fail closed on BOTH authoritative temporal capture
// (preventing multi-ordinal v0->v1->v2 / v0->v1->v0 collapse) AND direct Commit
// without capture (preventing silently dropping buffered history).
func TestRound28_R27P201_P204_MidStageCopyBlocksOrdinalCollapseAndDirectCommit(t *testing.T) {
	addrA := testAddr(0xc6)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	t.Run("A_multi_ordinal_FlushOrdinal_copy_blocks_capture_and_parent_preserves_tx_history", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		if err := s1.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v0")); err != nil {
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
		wOrig := disk.NewBatch()
		st, err := s2.BeginDomainChangeStageWithConfig(wOrig, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		// Tx ordinal 0 (txNum 2): v0 -> v1
		m0 := st.JournalMark()
		if err := s2.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v1")); err != nil {
			t.Fatal(err)
		}
		if err := st.FlushOrdinal(m0, 0); err != nil {
			t.Fatal(err)
		}
		// Tx ordinal 1 (txNum 3): v1 -> v0 (net-zero at block boundary!)
		m1 := st.JournalMark()
		if err := s2.SetAccountKV(addrA, kvdomains.AccountResourceAux, []byte("K"), []byte("v0")); err != nil {
			t.Fatal(err)
		}
		if err := st.FlushOrdinal(m1, 1); err != nil {
			t.Fatal(err)
		}

		for _, execCopy := range []bool{false, true} {
			var c1 *StateDB
			if execCopy {
				c1, err = s2.CopyBlockExecutionBase()
			} else {
				c1, err = s2.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}
			c2, err := c1.Copy()
			if err != nil {
				t.Fatal(err)
			}
			for _, cp := range []*StateDB{c1, c2} {
				if _, err := cp.BeginDomainChangeStageWithConfig(disk.NewBatch(), txRange2, rowCfg); err == nil {
					t.Fatal("R27-P2-01: mid-stage copy allowed BeginDomainChangeStageWithConfig")
				}
				if err := cp.BeginDomainChangeJournalCaptureFromMark(disk.NewBatch(), 2, b2Hash, 2, 5, 0); err == nil {
					t.Fatal("R27-P2-01: mid-stage copy allowed BeginDomainChangeJournalCaptureFromMark")
				}
				cp.BeginDomainChangeJournalCapture(disk.NewBatch(), 2, b2Hash, 2, 5)
				if err := cp.FlushDomainChangesSince(0, 4); err == nil {
					t.Fatal("R27-P2-01: mid-stage copy allowed implicit BeginDomainChangeJournalCapture + Flush")
				}
			}
		}

		// Parent finishes stage cleanly and preserves both tx-level transitions (AsOfTxNum(2) == v1!).
		if err := st.FlushFinal(); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err != nil {
			t.Fatal(err)
		}
		if err := wOrig.Write(); err != nil {
			t.Fatal(err)
		}
		gotAt2, okAt2, err := s2.GetAccountKVAsOfTxNum(addrA, kvdomains.AccountResourceAux, []byte("K"), 2, 5)
		if err != nil || !okAt2 || string(gotAt2) != "v1" {
			t.Fatalf("R27-P2-01: parent GetAccountKVAsOfTxNum(2,5)=(%q,%v,%v), want v1", gotAt2, okAt2, err)
		}
	})

	t.Run("B_direct_commit_without_capture_blocked_on_mid_stage_copy_only", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		st, err := s2.BeginDomainChangeStageWithConfig(disk.NewBatch(), txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		s2.AddBalance(addrA, 50)
		if err := st.FlushOrdinal(0, 0); err != nil {
			t.Fatal(err)
		}

		// Mid-stage copies (direct and nested, Copy and CopyBlockExecutionBase) MUST reject direct Commit.
		cp, err := s2.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cpExec, err := s2.CopyBlockExecutionBase()
		if err != nil {
			t.Fatal(err)
		}
		cpNested, err := cp.Copy()
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range []*StateDB{cp, cpExec, cpNested} {
			if _, _, err := c.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
				t.Fatal("R27-P2-04: mid-stage copy committed directly without publishing buffered stage history")
			}
		}
		// Durable HEAD must remain at block 1.
		head, present, err := rawdb.ReadStateCommitmentHead(disk)
		if err != nil || !present || head.BlockNum != 1 || head.Root != r1 {
			t.Fatalf("R27-P2-04: durable head mutated to (%+v,%v,%v), want block 1", head, present, err)
		}

		// Positive control: ordinary history-disabled copy (no unpublished stage) still commits cleanly.
		sPlain, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		sPlain.AddBalance(addrA, 5)
		cpPlain, err := sPlain.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := cpPlain.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err != nil {
			t.Fatalf("R27-P2-04 positive control: ordinary history-disabled copy commit failed: %v", err)
		}
	})
}

// Round-28 R27-P2-02: Copies created while parent owns a private standalone
// atomicBuffer MUST permit speculative reads while rejecting commits into the
// borrowed private buffer (including across nested copies) until rebound to an
// independent store.
func TestRound28_R27P202_CopyOfAtomicScopeBlocksBorrowedBufferCommitUntilRebound(t *testing.T) {
	addr := testAddr(0xc7)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scope := s2.NewCommitScope()

	cp, err := s2.Copy()
	if err != nil {
		t.Fatal(err)
	}
	cpExec, err := s2.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	cpNested, err := cp.Copy()
	if err != nil {
		t.Fatal(err)
	}

	// Speculative reads work on all copies.
	for _, c := range []*StateDB{cp, cpExec, cpNested} {
		if !c.borrowedAtomicBuffer {
			t.Fatal("R27-P2-02: copy of active atomic scope did not latch borrowedAtomicBuffer")
		}
		if got := c.GetBalance(addr); got != 100 {
			t.Fatalf("R27-P2-02: speculative read balance=%d, want 100", got)
		}
		c.AddBalance(addr, 1)
		if _, _, err := c.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R27-P2-02: copy committed into parent's disposable private atomicBuffer")
		}
		cpScope := c.NewCommitScope()
		if _, _, err := c.CommitWithStatsOptionsInScope(cpScope, CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R27-P2-02: copy committed via secondary scope into borrowed private atomicBuffer")
		}
		cpScope.Discard()
	}
	// Re-passing the same borrowed buffer must NOT clear borrowedAtomicBuffer.
	cp.SetAccountKVIndexStore(cp.accountKVIndexStore)
	if !cp.borrowedAtomicBuffer {
		t.Fatal("R27-P2-02: SetAccountKVIndexStore with same borrowed buffer cleared borrowedAtomicBuffer")
	}

	// Discarding parent's scope leaves durable block 1 intact.
	scope.Discard()
	head, present, err := rawdb.ReadStateCommitmentHead(disk)
	if err != nil || !present || head.BlockNum != 1 || head.Root != r1 {
		t.Fatalf("R27-P2-02: durable head=(%+v,%v,%v), want block 1", head, present, err)
	}

	// Rebinding cp to an independent store clears borrowedAtomicBuffer and commits cleanly.
	cp.SetAccountKVIndexStore(disk)
	if cp.borrowedAtomicBuffer {
		t.Fatal("R27-P2-02: rebinding cp to independent store did not clear borrowedAtomicBuffer")
	}
	r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
	if err != nil {
		t.Fatalf("R27-P2-02: commit after rebinding to independent store failed: %v", err)
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("R27-P2-02: MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}
}

// Round-28 R27-P2-03: Delayed Discard()/Abort() on an already-closed CommitScope
// MUST be idempotent and never clobber a newer active scope's accountKVIndexStore
// or latest view.
func TestRound28_R27P203_DelayedDiscardOfClosedScopeDoesNotClobberNewerScope(t *testing.T) {
	addr := testAddr(0xc8)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })

	s1, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s1.CreateAccount(addr, corepb.AccountType_Normal)
	s1.AddBalance(addr, 100)
	r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
	if err != nil {
		t.Fatal(err)
	}

	s2, err := New(r1, db)
	if err != nil {
		t.Fatal(err)
	}
	scopeA := s2.NewCommitScope()
	if err := scopeA.Close(); err != nil {
		t.Fatal(err)
	}

	scopeB := s2.NewCommitScope()
	defer scopeB.Discard()
	// Delayed cleanup of already-closed scopeA MUST NOT touch scopeB.
	scopeA.Discard()
	if err := scopeA.Abort(); err != nil {
		t.Fatal(err)
	}
	if s2.activeAtomicScope != scopeB {
		t.Fatal("R27-P2-03: delayed Discard of closed scopeA clobbered activeAtomicScope")
	}
	if buf, ok := s2.accountKVIndexStore.(*blockbuffer.Buffer); !ok || buf != scopeB.atomicBuffer {
		t.Fatal("R27-P2-03: delayed Discard of closed scopeA clobbered scopeB's accountKVIndexStore")
	}
	if s2.accountKVLatestReader != scopeB.latestReader {
		t.Fatal("R27-P2-03: delayed Discard of closed scopeA clobbered scopeB's latestReader")
	}

	// Secondary scope created while scopeB is active must remain permanently blocked even after scopeB closes.
	borrowedScope := s2.NewCommitScope()
	if s2.accountKVLatestReader != scopeB.latestReader {
		t.Fatal("R27-P2-03: creating borrowed secondary scope clobbered scopeB's latestReader")
	}

	// Deferred commit into scopeB MUST stay isolated in scopeB.atomicBuffer (not flushed to disk yet).
	s2.AddBalance(addr, 1)
	r2, _, err := s2.CommitWithStatsOptionsInScope(scopeB, CommitOptions{
		BlockNumber:       2,
		BlockHash:         b2Hash,
		ParentHash:        b1Hash,
		CommitmentTxNum:   2,
		FlushLatestDomain: func() error { return nil },
	})
	if err != nil {
		t.Fatalf("R27-P2-03: commit in scopeB failed after delayed scopeA.Discard(): %v", err)
	}
	headBefore, present, err := rawdb.ReadStateCommitmentHead(disk)
	if err != nil || !present || headBefore.BlockNum != 1 || headBefore.Root != r1 {
		t.Fatalf("R27-P2-03: scopeB commit leaked directly to disk before Close: head=(%+v,%v,%v)", headBefore, present, err)
	}
	if err := scopeB.Close(); err != nil {
		t.Fatalf("R27-P2-03: scopeB.Close() failed: %v", err)
	}
	headAfter, present, err := rawdb.ReadStateCommitmentHead(disk)
	if err != nil || !present || headAfter.BlockNum != 2 || headAfter.Root != r2 {
		t.Fatalf("R27-P2-03: durable head after scopeB.Close()=(%+v,%v,%v), want block 2 root %s", headAfter, present, err, r2.Hex())
	}
	if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
		t.Fatalf("R27-P2-03: MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
	}

	// Borrowed scope created while scopeB was active must STILL fail after scopeB closes.
	s2.AddBalance(addr, 2)
	if _, _, err := s2.CommitWithStatsOptionsInScope(borrowedScope, CommitOptions{
		BlockNumber:     3,
		BlockHash:       tcommon.Hash{31: 3},
		ParentHash:      b2Hash,
		CommitmentTxNum: 3,
	}); err == nil {
		t.Fatal("R27-P2-03: dangling borrowed secondary scope succeeded after scopeB closed")
	}
	borrowedScope.Discard()
}

// Round-29 R28-P1-03: Rebinding a copied StateDB to an independent store MUST
// detach ALL borrowed scope readers (including flatLatestReader) so subsequent
// parent scoped commits never leak privately buffered values into the rebound copy.
func TestRound29_R28P103_ReboundCopyDetachesBorrowedFlatLatestReader(t *testing.T) {
	addrA := testAddr(0xcc)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	for _, execCopy := range []bool{false, true} {
		name := "Copy"
		if execCopy {
			name = "CopyBlockExecutionBase"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			parent, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			scope := parent.NewCommitScope()
			defer scope.Discard()

			// Copy parent BEFORE addrA is loaded.
			var cp *StateDB
			if execCopy {
				cp, err = parent.CopyBlockExecutionBase()
			} else {
				cp, err = parent.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}
			if cp.flatLatestReader == parent.flatLatestReader {
				t.Fatal("R28-P1-03: Copy aliased parent's flatLatestReader pointer")
			}

			// Rebind cp to independent disk BEFORE parent mutates/commits.
			cp.SetAccountKVIndexStore(disk)
			if cp.borrowedAtomicBuffer || cp.accountKVLatestReader != nil || cp.accountKVLatestIterator != nil || cp.flatLatestReader != nil {
				t.Fatalf("R28-P1-03: SetAccountKVIndexStore left borrowed readers attached: borrowed=%v kvR=%v kvI=%v flatR=%v",
					cp.borrowedAtomicBuffer, cp.accountKVLatestReader != nil, cp.accountKVLatestIterator != nil, cp.flatLatestReader != nil)
			}

			// Parent performs a deferred scoped commit (125 privately buffered, disk still 100).
			parent.AddBalance(addrA, 25)
			if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
				BlockNumber:       2,
				BlockHash:         b2Hash,
				ParentHash:        b1Hash,
				CommitmentTxNum:   2,
				FlushLatestDomain: func() error { return nil },
			}); err != nil {
				t.Fatal(err)
			}

			// Rebound copy MUST read durable 100 (NOT parent's private 125).
			if got := cp.GetBalance(addrA); got != 100 {
				t.Fatalf("R28-P1-03: rebound copy read parent's privately buffered balance=%d, want 100", got)
			}
			cp.AddBalance(addrA, 5)
			scope.Discard()

			r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2})
			if err != nil {
				t.Fatalf("R28-P1-03: rebound copy commit failed: %v", err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("R28-P1-03: MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			checkS, err := New(r2, db)
			if err != nil {
				t.Fatal(err)
			}
			if got := checkS.GetBalance(addrA); got != 105 {
				t.Fatalf("R28-P1-03: committed balance=%d, want 105", got)
			}
		})
	}
}

// Round-29 R28-P1-04: A copy taken during a pending or unflushed standalone
// atomic CommitScope (or rebound after the borrowed scope mutated) MUST remain
// non-committable even after SetAccountKVIndexStore(disk), preventing a copy
// holding finalized uncommitted objects from corrupting the durable MuHash.
func TestRound29_R28P104_CopyDuringPendingOrUnflushedAtomicFoldBlockedEvenAfterRebind(t *testing.T) {
	addrA := testAddr(0xcd)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_deferred_fold_copy_before_release_remains_blocked_after_rebind", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		defer scope.Discard()
		parent.SetDeferFold(true)
		parent.AddBalance(addrA, 25)
		if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:     2,
			BlockHash:       b2Hash,
			ParentHash:      b1Hash,
			CommitmentTxNum: 2,
		}); err != nil {
			t.Fatal(err)
		}
		captured := parent.TakeCapturedFold()
		if captured == nil {
			t.Fatal("expected captured deferred fold")
		}
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		c2, err := cp.Copy()
		if err != nil {
			t.Fatal(err)
		}
		// Abandon fold without executing it.
		captured.Release()

		// Speculative read on cp still sees 125.
		if got := cp.GetBalance(addrA); got != 125 {
			t.Fatalf("expected speculative read 125 on cp, got %d", got)
		}
		// Rebinding to disk MUST NOT clear copiedFromUnflushedAtomicScope.
		cp.SetAccountKVIndexStore(disk)
		c2.SetAccountKVIndexStore(disk)
		cp.AddBalance(addrA, 5)
		c2.AddBalance(addrA, 5)
		if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R28-P1-04(A): copy taken during pending fold committed after rebinding to disk")
		}
		if _, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R28-P1-04(A): nested copy taken during pending fold committed after rebinding to disk")
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("R28-P1-04(A): durable MuHash=%s err=%v want unchanged %s", rebuilt.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_deferred_flush_copy_remains_blocked_after_discard_and_rebind", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		parent.AddBalance(addrA, 25)
		if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:       2,
			BlockHash:         b2Hash,
			ParentHash:        b1Hash,
			CommitmentTxNum:   2,
			FlushLatestDomain: func() error { return nil },
		}); err != nil {
			t.Fatal(err)
		}
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		scope.Discard()
		cp.SetAccountKVIndexStore(disk)
		cp.AddBalance(addrA, 5)
		if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R28-P1-04(B): copy taken during unflushed atomic scope committed after discard + rebind")
		}
	})

	t.Run("C_copy_rebound_after_parent_mutated_borrowed_scope_blocked", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		parent.AddBalance(addrA, 25)
		if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:       2,
			BlockHash:         b2Hash,
			ParentHash:        b1Hash,
			CommitmentTxNum:   2,
			FlushLatestDomain: func() error { return nil },
		}); err != nil {
			t.Fatal(err)
		}
		// Copy hydrates 125 from parent's private buffer BEFORE rebinding!
		if got := cp.GetBalance(addrA); got != 125 {
			t.Fatalf("expected borrowed speculative read 125, got %d", got)
		}
		scope.Discard()
		cp.SetAccountKVIndexStore(disk)
		cp.AddBalance(addrA, 5)
		if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 2}); err == nil {
			t.Fatal("R28-P1-04(C): copy rebound after borrowed scope mutated committed poisoned 125 predecessor")
		}
	})
}

// Round-29 R28-P2-01: Nested copies MUST preserve pre-capture mutations made on
// c1 even when the parent had started journal capture with 0 published rows
// (copiedPublished == nil).
func TestRound29_R28P201_NestedCopyPreservesPreCaptureMutationsAfterZeroRowParentCapture(t *testing.T) {
	addrA := testAddr(0xce)
	addrB := testAddr(0xcf)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	for _, execCopy := range []bool{false, true} {
		name := "Copy"
		if execCopy {
			name = "CopyBlockExecutionBase"
		}
		t.Run(name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := NewDatabase(disk)
			t.Cleanup(func() { _ = db.Close() })

			s1, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s1.CreateAccount(addrA, corepb.AccountType_Normal)
			s1.AddBalance(addrA, 100)
			s1.CreateAccount(addrB, corepb.AccountType_Normal)
			s1.AddBalance(addrB, 100)
			r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
			if err != nil {
				t.Fatal(err)
			}

			// Start block-2 journal capture on W with 0 published rows (copiedPublished == nil).
			parent, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			w := disk.NewBatch()
			parent.BeginDomainChangeJournalCapture(w, 2, b2Hash, 2, 5)

			var c1 *StateDB
			if execCopy {
				c1, err = parent.CopyBlockExecutionBase()
			} else {
				c1, err = parent.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}
			if c1.copiedPublished != nil {
				t.Fatalf("expected nil copiedPublished on zero-row parent capture, got %+v", c1.copiedPublished)
			}
			if !c1.copiedFromTemporalCapture {
				t.Fatal("R28-P2-01: Copy from active zero-row capture parent did not set copiedFromTemporalCapture")
			}

			// Mutate A before initializing capture on c1, then take nested copy c2.
			c1.AddBalance(addrA, 50)
			var c2 *StateDB
			if execCopy {
				c2, err = c1.CopyBlockExecutionBase()
			} else {
				c2, err = c1.Copy()
			}
			if err != nil {
				t.Fatal(err)
			}

			st, err := c2.BeginDomainChangeStageWithConfig(w, txRange2, rowCfg)
			if err != nil {
				t.Fatal(err)
			}
			c2.AddBalance(addrB, 1)
			if err := st.FlushFinal(); err != nil {
				t.Fatal(err)
			}
			r2, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Write(); err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("R28-P2-01: MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("R28-P2-01: unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			checkS, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			if checkS.GetBalance(addrA) != 100 || checkS.GetBalance(addrB) != 100 {
				t.Fatalf("R28-P2-01: unwound balances A=%d B=%d, want (100,100)", checkS.GetBalance(addrA), checkS.GetBalance(addrB))
			}
		})
	}
}

// Round-30 R29-P2-01: Pre-capture local journal entries on a
// copiedFromTemporalCapture descendant MUST NOT be silently skipped by implicit
// stage or journal-capture initialization even when copiedUnpublishedJournal is
// empty. Implicit stage rejects and directs callers to FromMark(0), and
// BeginDomainChangeJournalCapture requires flushing from mark 0 before commit.
func TestRound30_R29P201_PreCaptureLocalJournalOnTemporalCopyRequiresMarkZero(t *testing.T) {
	addrA := testAddr(0xd1)
	addrB := testAddr(0xd2)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	setupCopies := func(t *testing.T, execCopy bool) (ethdb.Database, *Database, tcommon.Hash, ethdb.Batch, *StateDB) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })

		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		s1.CreateAccount(addrB, corepb.AccountType_Normal)
		s1.AddBalance(addrB, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}

		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		w := disk.NewBatch()
		parent.BeginDomainChangeJournalCapture(w, 2, b2Hash, 2, 5)

		clone := func(src *StateDB) *StateDB {
			if execCopy {
				cp, err := src.CopyBlockExecutionBase()
				if err != nil {
					t.Fatal(err)
				}
				return cp
			}
			cp, err := src.Copy()
			if err != nil {
				t.Fatal(err)
			}
			return cp
		}
		// Both copies taken before any mutation so c2.copiedUnpublishedJournal is empty.
		c1 := clone(parent)
		c2 := clone(c1)
		if c2.copiedPublished != nil || c2.hasAnyCopiedUnpublishedHistory() {
			t.Fatalf("expected clean zero-row temporal descendant, got copiedPublished=%v unpublished=%v", c2.copiedPublished != nil, c2.hasAnyCopiedUnpublishedHistory())
		}
		if !c2.copiedFromTemporalCapture {
			t.Fatal("expected copiedFromTemporalCapture=true on nested temporal descendant")
		}
		return disk, db, r1, w, c2
	}

	for _, execCopy := range []bool{false, true} {
		mode := "Copy"
		if execCopy {
			mode = "CopyBlockExecutionBase"
		}
		t.Run(mode+"/A_stage_rejects_implicit_and_FromMark0_replays_all", func(t *testing.T) {
			disk, db, r1, w, c2 := setupCopies(t, execCopy)

			// Pre-capture mutation on c2 before stage init.
			c2.AddBalance(addrA, 50)
			if c2.journal.length() != 1 {
				t.Fatalf("expected 1 local journal entry, got %d", c2.journal.length())
			}

			if _, err := c2.BeginDomainChangeStageWithConfig(w, txRange2, rowCfg); err == nil {
				t.Fatal("R29-P2-01(A): implicit stage accepted pre-capture local journal prefix on temporal-capture copy")
			}
			if _, err := c2.BeginDomainChangeStageFromMarkWithConfig(w, txRange2, 1, rowCfg); err == nil {
				t.Fatal("R29-P2-01(A): FromMark(1) accepted without matching checkpoint")
			}

			st, err := c2.BeginDomainChangeStageFromMarkWithConfig(w, txRange2, 0, rowCfg)
			if err != nil {
				t.Fatalf("R29-P2-01(A): FromMark(0) failed: %v", err)
			}
			c2.AddBalance(addrB, 1)
			if err := st.FlushFinal(); err != nil {
				t.Fatalf("R29-P2-01(A): FlushFinal failed: %v", err)
			}
			r2, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatalf("R29-P2-01(A): Commit failed: %v", err)
			}
			if err := w.Write(); err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("R29-P2-01(A): MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("R29-P2-01(A): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			checkS, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			if checkS.GetBalance(addrA) != 100 || checkS.GetBalance(addrB) != 100 {
				t.Fatalf("R29-P2-01(A): unwound balances A=%d B=%d, want (100,100)", checkS.GetBalance(addrA), checkS.GetBalance(addrB))
			}
		})

		t.Run(mode+"/B_journal_capture_requires_flush_from_mark0", func(t *testing.T) {
			disk, db, r1, w, c2 := setupCopies(t, execCopy)

			c2.AddBalance(addrA, 50)
			c2.BeginDomainChangeJournalCapture(w, 2, b2Hash, 2, 5)
			c2.AddBalance(addrB, 1)

			// Implicit pending flush starts at journalMark=1 and MUST fail rather than skip A.
			if err := c2.FlushPendingDomainChanges(5); err == nil {
				t.Fatal("R29-P2-01(B): FlushPendingDomainChanges skipped pre-capture entry at mark 0")
			}
			if _, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
				t.Fatal("R29-P2-01(B): Commit succeeded with un-flushed reconstructed prefix from mark 0")
			}

			// Flushing from mark 0 captures both A and B and unwinds cleanly to r1.
			if err := c2.FlushDomainChangesSince(0, 5); err != nil {
				t.Fatalf("R29-P2-01(B): FlushDomainChangesSince(0) failed: %v", err)
			}
			r2, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatalf("R29-P2-01(B): Commit failed: %v", err)
			}
			if err := w.Write(); err != nil {
				t.Fatal(err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("R29-P2-01(B): MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			uParent, err := statedomains.UnwindMuHashCommitment(
				disk,
				statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
				statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
				r1,
			)
			if err != nil || uParent != r1 {
				t.Fatalf("R29-P2-01(B): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
			}
			checkS, err := New(r1, db)
			if err != nil {
				t.Fatal(err)
			}
			if checkS.GetBalance(addrA) != 100 || checkS.GetBalance(addrB) != 100 {
				t.Fatalf("R29-P2-01(B): unwound balances A=%d B=%d, want (100,100)", checkS.GetBalance(addrA), checkS.GetBalance(addrB))
			}
		})

		t.Run(mode+"/C_state_only_without_capture_still_commits", func(t *testing.T) {
			disk, db, _, _, c2 := setupCopies(t, execCopy)
			c2.AddBalance(addrA, 50)
			r2, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
			if err != nil {
				t.Fatalf("R29-P2-01(C): state-only Commit without temporal capture failed: %v", err)
			}
			if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
				t.Fatalf("R29-P2-01(C): MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
			}
			checkS, err := New(r2, db)
			if err != nil {
				t.Fatal(err)
			}
			if got := checkS.GetBalance(addrA); got != 150 {
				t.Fatalf("R29-P2-01(C): committed balance=%d want 150", got)
			}
		})
	}
}

// Round-30 R29-P2-02: A copy derived from an unflushed, pending, or mutated
// standalone atomic CommitScope MUST be blocked from authoritative temporal
// history publication (direct flush and DomainChangeStage) both before and
// after SetAccountKVIndexStore rebinding, writing zero rows or posting entries
// to durable storage while preserving read-only speculative preview, clean
// scope rebind, and disposable-batch workflows.
func TestRound30_R29P202_UnflushedScopeCopyCannotPublishTemporalHistoryToDurableStore(t *testing.T) {
	addrA := testAddr(0xd3)
	b1Hash := tcommon.Hash{31: 1}
	b2Hash := tcommon.Hash{31: 2}
	txRange2 := &rawdb.StateTxRange{BlockNum: 2, BlockHash: b2Hash, BeginTxNum: 2, EndTxNum: 5}
	rowCfg := DefaultStateDomainChangePublicationConfig()
	rowCfg.WriteBlock = nil

	snapshotDB := func(t *testing.T, db ethdb.Database) map[string][]byte {
		t.Helper()
		snap := make(map[string][]byte)
		it := db.NewIterator(nil, nil)
		defer it.Release()
		for it.Next() {
			snap[string(it.Key())] = append([]byte(nil), it.Value()...)
		}
		if err := it.Error(); err != nil {
			t.Fatal(err)
		}
		return snap
	}

	assertDBUnchanged := func(t *testing.T, db ethdb.Database, before map[string][]byte, label string) {
		t.Helper()
		after := snapshotDB(t, db)
		if len(after) != len(before) {
			t.Fatalf("%s: durable DB key count changed (%d -> %d)", label, len(before), len(after))
		}
		for k, v := range before {
			av, ok := after[k]
			if !ok || !bytes.Equal(v, av) {
				t.Fatalf("%s: durable DB key %x was mutated or deleted", label, []byte(k))
			}
		}
	}

	setupBlock1 := func(t *testing.T) (ethdb.Database, *Database, tcommon.Hash) {
		t.Helper()
		disk := ethrawdb.NewMemoryDatabase()
		db := NewDatabase(disk)
		t.Cleanup(func() { _ = db.Close() })
		s1, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s1.CreateAccount(addrA, corepb.AccountType_Normal)
		s1.AddBalance(addrA, 100)
		r1, _, err := s1.CommitWithStatsOptions(CommitOptions{BlockNumber: 1, BlockHash: b1Hash, CommitmentTxNum: 1})
		if err != nil {
			t.Fatal(err)
		}
		return disk, db, r1
	}

	t.Run("A_post_rebind_direct_and_stage_publish_blocked_with_zero_disk_writes_preview_intact", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		parent.AddBalance(addrA, 25)
		if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:       2,
			BlockHash:         b2Hash,
			ParentHash:        b1Hash,
			CommitmentTxNum:   2,
			FlushLatestDomain: func() error { return nil },
		}); err != nil {
			t.Fatal(err)
		}
		if got := cp.GetBalance(addrA); got != 125 {
			t.Fatalf("expected borrowed speculative read 125, got %d", got)
		}
		scope.Discard()
		cp.SetAccountKVIndexStore(disk)
		beforeDisk := snapshotDB(t, disk)

		cp.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		mark := cp.DomainChangeJournalMark()
		cp.AddBalance(addrA, 5)

		// Read-only speculative preview (forPreview=true) MUST stay intact and write nothing to disk.
		preview, err := cp.collectDomainChangesSince(mark, 5)
		if err != nil {
			t.Fatalf("R29-P2-02(A): read-only preview unexpectedly failed: %v", err)
		}
		if len(preview) == 0 {
			t.Fatal("R29-P2-02(A): expected speculative preview delta for 125->130")
		}
		assertDBUnchanged(t, disk, beforeDisk, "R29-P2-02(A) preview")

		// Authoritative direct publication paths MUST reject and leave disk completely untouched.
		if err := cp.FlushPendingDomainChanges(5); err == nil {
			t.Fatal("R29-P2-02(A): FlushPendingDomainChanges succeeded on unflushed-scope rebound copy")
		}
		if err := cp.FlushDomainChangesSince(mark, 5); err == nil {
			t.Fatal("R29-P2-02(A): FlushDomainChangesSince succeeded on unflushed-scope rebound copy")
		}
		if _, err := cp.appendDomainChangesSince(nil, mark, 5); err == nil {
			t.Fatal("R29-P2-02(A): non-preview appendDomainChangesSince succeeded on unflushed-scope rebound copy")
		}

		// DomainChangeStage paths MUST also fail closed before writing anything.
		st, err := cp.BeginDomainChangeStageFromMarkWithConfig(disk, txRange2, 0, rowCfg)
		if err == nil {
			if err := st.FlushOrdinal(0, 0); err == nil {
				t.Fatal("R29-P2-02(A): stage FlushOrdinal succeeded on unflushed-scope rebound copy")
			}
			if err := st.FlushFinal(); err == nil {
				t.Fatal("R29-P2-02(A): stage FlushFinal succeeded on unflushed-scope rebound copy")
			}
			if _, _, _, _, err := st.CollectFinal(); err == nil {
				t.Fatal("R29-P2-02(A): stage CollectFinal succeeded on unflushed-scope rebound copy")
			}
		}

		if _, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R29-P2-02(A): Commit succeeded on unflushed-scope rebound copy")
		}

		assertDBUnchanged(t, disk, beforeDisk, "R29-P2-02(A) rejected publish+commit")
		if rows := readBlockDomainChangesForTest(t, disk, 2); len(rows) != 0 {
			t.Fatalf("R29-P2-02(A): expected 0 durable block-2 history rows, got %d", len(rows))
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r1 {
			t.Fatalf("R29-P2-02(A): durable MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r1.Hex())
		}
	})

	t.Run("B_pre_rebind_mutated_scope_blocks_preexisting_stage_direct_flush_and_nested_copy", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		// Start stage BEFORE parent mutates the borrowed scope.
		st, err := cp.BeginDomainChangeStageWithConfig(disk, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		beforeDisk := snapshotDB(t, disk)

		parent.AddBalance(addrA, 25)
		if _, _, err := parent.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:       2,
			BlockHash:         b2Hash,
			ParentHash:        b1Hash,
			CommitmentTxNum:   2,
			FlushLatestDomain: func() error { return nil },
		}); err != nil {
			t.Fatal(err)
		}
		if got := cp.GetBalance(addrA); got != 125 {
			t.Fatalf("expected borrowed speculative read 125, got %d", got)
		}
		scope.Discard()

		// Still pre-rebind (borrowedAtomicBuffer == true, scope.commits == 1 != 0).
		cp.AddBalance(addrA, 5)
		if err := st.FlushFinal(); err == nil {
			t.Fatal("R29-P2-02(B): pre-existing stage FlushFinal succeeded pre-rebind after borrowed scope mutated")
		}
		if err := cp.FlushPendingDomainChanges(5); err == nil {
			t.Fatal("R29-P2-02(B): FlushPendingDomainChanges succeeded pre-rebind after borrowed scope mutated")
		}

		// Nested copy taken BEFORE rebind MUST inherit copiedFromUnflushedAtomicScope immediately.
		c2, err := cp.Copy()
		if err != nil {
			t.Fatal(err)
		}
		if !c2.copiedFromUnflushedAtomicScope {
			t.Fatal("R29-P2-02(B): nested copy taken pre-rebind from mutated borrowed scope did not latch copiedFromUnflushedAtomicScope")
		}
		c2.SetAccountKVIndexStore(disk)
		c2.BeginDomainChangeJournalCapture(disk, 2, b2Hash, 2, 5)
		c2.AddBalance(addrA, 3)
		if err := c2.FlushPendingDomainChanges(5); err == nil {
			t.Fatal("R29-P2-02(B): nested copy published history after rebind")
		}
		if _, _, err := c2.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5}); err == nil {
			t.Fatal("R29-P2-02(B): nested copy committed after rebind")
		}

		assertDBUnchanged(t, disk, beforeDisk, "R29-P2-02(B) pre-rebind & nested copy")
	})

	t.Run("C_clean_scope_rebind_and_disposable_batch_workflows_unaffected", func(t *testing.T) {
		disk, db, r1 := setupBlock1(t)
		parent, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		scope := parent.NewCommitScope()
		defer scope.Discard()

		// Clean speculative copy with disposable batch works while scope has 0 commits.
		specCopy, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		tmpBatch := disk.NewBatch()
		specCopy.BeginDomainChangeJournalCapture(tmpBatch, 2, b2Hash, 2, 5)
		specCopy.AddBalance(addrA, 7)
		if err := specCopy.FlushPendingDomainChanges(5); err != nil {
			t.Fatalf("R29-P2-02(C): clean disposable-batch flush unexpectedly failed: %v", err)
		}

		// Clean-scope rebind copy publishes stage history and commits cleanly with exact unwind.
		cp, err := parent.Copy()
		if err != nil {
			t.Fatal(err)
		}
		cp.SetAccountKVIndexStore(disk)
		w := disk.NewBatch()
		st, err := cp.BeginDomainChangeStageWithConfig(w, txRange2, rowCfg)
		if err != nil {
			t.Fatal(err)
		}
		cp.AddBalance(addrA, 15)
		if err := st.FlushFinal(); err != nil {
			t.Fatalf("R29-P2-02(C): clean-rebind FlushFinal failed: %v", err)
		}
		r2, _, err := cp.CommitWithStatsOptions(CommitOptions{BlockNumber: 2, BlockHash: b2Hash, ParentHash: b1Hash, CommitmentTxNum: 5})
		if err != nil {
			t.Fatalf("R29-P2-02(C): clean-rebind Commit failed: %v", err)
		}
		if err := w.Write(); err != nil {
			t.Fatal(err)
		}
		if rebuilt, err := statedomains.RebuildMuHashCommitment(disk); err != nil || rebuilt != r2 {
			t.Fatalf("R29-P2-02(C): MuHash=%s err=%v want=%s", rebuilt.Hex(), err, r2.Hex())
		}
		uParent, err := statedomains.UnwindMuHashCommitment(
			disk,
			statedomains.CommitmentIdentity{BlockNum: 2, BlockHash: b2Hash, ParentHash: b1Hash, TxNum: 5},
			statedomains.CommitmentIdentity{BlockNum: 1, BlockHash: b1Hash, TxNum: 1},
			r1,
		)
		if err != nil || uParent != r1 {
			t.Fatalf("R29-P2-02(C): unwind=%s err=%v want=%s", uParent.Hex(), err, r1.Hex())
		}
		checkS, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		if got := checkS.GetBalance(addrA); got != 100 {
			t.Fatalf("R29-P2-02(C): unwound balance=%d want 100", got)
		}
	})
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
			if n := s2.changeSet.flushedStorageSlotCount(ag); n != 1 {
				t.Fatalf("cycle %d after write: flushedStorageSlotCount=%d, want 1", i, n)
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
			if n := s2.changeSet.flushedStorageSlotCount(ag); n != 0 {
				t.Fatalf("cycle %d after opt clear: flushedStorageSlotCount=%d, want 0", i, n)
			}
		}
		// R18-P3-03 upgraded unchanged-layout individual opt clears from O(N)
		// secondary-index scans to O(1) point lookups (0 secondary visits!).
		if s2.changeSet.flushedSlotSecondaryVisits != 0 {
			t.Fatalf("flushedSlotSecondaryVisits=%d, want 0 (O(1) targeted point lookup)", s2.changeSet.flushedSlotSecondaryVisits)
		}
		if s2.changeSet.dirtyStorageScanVisits > cycles {
			t.Fatalf("dirtyStorageScanVisits=%d, want <= %d", s2.changeSet.dirtyStorageScanVisits, cycles)
		}
		if len(s2.changeSet.flushedStorageSlots) != 0 || len(s2.changeSet.flushedStorageSlotHeads) != 0 {
			t.Fatalf("post-clear slot indexes not empty: primary=%d secondary=%d",
				len(s2.changeSet.flushedStorageSlots), len(s2.changeSet.flushedStorageSlotHeads))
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
		if len(s2.changeSet.flushedPhysicalKV) != 0 || len(s2.changeSet.flushedKVByAddrGenHead) != 0 {
			t.Fatalf("post-batch-delete indexes not cleared: phys=%d byAG=%d",
				len(s2.changeSet.flushedPhysicalKV), len(s2.changeSet.flushedKVByAddrGenHead))
		}
	})

}

// previewFlush inspects deduplication without leaving an outstanding writer.
func (c *storagePreimageCache) previewFlush(records []StoragePreimageRecord, checkCache bool) ([]pendingStoragePreimageWrite, int) {
	rows, hits, coord, _ := c.prepareFlush(records, checkCache)
	c.abortWrite(coord, nil)
	return rows, hits
}
