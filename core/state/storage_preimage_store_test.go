package state

import (
	"errors"
	"slices"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type preimageCountingDB struct {
	ethdb.Database
	batchWrites int
	putKeys     int
	injectErr   error
}

type preimageCountingBatch struct {
	ethdb.Batch
	parent *preimageCountingDB
	puts   int
}

func (db *preimageCountingDB) NewBatch() ethdb.Batch {
	return &preimageCountingBatch{
		Batch:  db.Database.NewBatch(),
		parent: db,
	}
}

func (db *preimageCountingDB) NewBatchWithSize(size int) ethdb.Batch {
	return &preimageCountingBatch{
		Batch:  db.Database.NewBatchWithSize(size),
		parent: db,
	}
}

func (b *preimageCountingBatch) Put(key, value []byte) error {
	if len(key) >= 4 && string(key[:4]) == "sp1-" {
		b.puts++
	}
	return b.Batch.Put(key, value)
}

func (b *preimageCountingBatch) Write() error {
	if b.puts > 0 {
		if b.parent.injectErr != nil {
			return b.parent.injectErr
		}
		b.parent.batchWrites++
		b.parent.putKeys += b.puts
	}
	return b.Batch.Write()
}

func newPreimageTestState(t *testing.T, cfg DatabaseConfig) (*StateDB, *preimageCountingDB, *Database) {
	t.Helper()
	disk := &preimageCountingDB{Database: ethrawdb.NewMemoryDatabase()}
	db := NewDatabaseWithConfig(disk, cfg)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	return s, disk, db
}

func TestStoragePreimageDisabledWritesNothing(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{})
	if s.RecordStoragePreimagesEnabled() {
		t.Fatal("expected preimage recording disabled by default")
	}

	addr := testAddr(10)
	slot1 := tcommon.HexToHash("0x1111111111111111111111111111111111111111111111111111111111111111")
	slot2 := tcommon.HexToHash("0x2222222222222222222222222222222222222222222222222222222222222222")
	slot3 := tcommon.HexToHash("0x3333333333333333333333333333333333333333333333333333333333333333")
	val := tcommon.Hash{31: 99}

	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetState(addr, slot1, val)

	c := s.BeginLegacyTVMStorageCommit(addr, true)
	phys2 := s.LegacyTVMStorageRowKey(addr, slot2)
	if err := c.WriteRowWithSlot(slot2, phys2, val, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatalf("WriteRowWithSlot: %v", err)
	}

	tvmStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if err := tvmStore.Write(s, addr, slot3, val); err != nil {
		t.Fatalf("TVMStorage.Write: %v", err)
	}

	if _, err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	has, err := rawdb.HasAnyStateStoragePreimages(disk)
	if err != nil {
		t.Fatalf("HasAnyStateStoragePreimages: %v", err)
	}
	if has || disk.putKeys != 0 {
		t.Fatalf("disabled mode persisted preimages: has=%v putKeys=%d", has, disk.putKeys)
	}
}

func TestStoragePreimageAllPathsAndMuHashParity(t *testing.T) {
	runSequence := func(t *testing.T, record bool) (roots []tcommon.Hash, disk *preimageCountingDB) {
		t.Helper()
		s, diskDB, db := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: record})
		disk = diskDB

		addrV0 := testAddr(20)
		addrV1 := testAddr(21)
		addrOpt := testAddr(22)
		addrRecreate := testAddr(23)

		slotDirect := tcommon.HexToHash("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20")
		slotLegacyV0 := tcommon.HexToHash("0xaa000000000000000000000000000000bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
		slotLegacyV1 := tcommon.HexToHash("0xcc112233445566778899aabbccddeeff00112233445566778899aabbccddeeff")
		slotOpt := tcommon.HexToHash("0xdeadbeefdeadbeefdeadbeefdeadbeef00000000000000000000000000000007")
		slotGen0 := tcommon.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000aa")
		slotGen1 := tcommon.HexToHash("0x00000000000000000000000000000000000000000000000000000000000000bb")

		val1 := tcommon.Hash{31: 1}
		val2 := tcommon.Hash{31: 2}

		// Block 1: SetState, legacy V0, legacy V1, optimized 48B, and gen=0 contract.
		s.CreateAccount(addrV0, corepb.AccountType_Contract)
		s.SetContract(addrV0, &contractpb.SmartContract{ContractAddress: addrV0.Bytes(), Version: 0})
		s.SetState(addrV0, slotDirect, val1)
		cV0 := s.BeginLegacyTVMStorageCommit(addrV0, true)
		physV0 := s.LegacyTVMStorageRowKey(addrV0, slotLegacyV0)
		if err := cV0.WriteRowWithSlot(slotLegacyV0, physV0, val1, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatalf("cV0.WriteRowWithSlot: %v", err)
		}

		s.CreateAccount(addrV1, corepb.AccountType_Contract)
		s.SetContract(addrV1, &contractpb.SmartContract{ContractAddress: addrV1.Bytes(), Version: 1})
		cV1 := s.BeginLegacyTVMStorageCommit(addrV1, true)
		physV1 := s.LegacyTVMStorageRowKey(addrV1, slotLegacyV1)
		if err := cV1.WriteRowWithSlot(slotLegacyV1, physV1, val2, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatalf("cV1.WriteRowWithSlot: %v", err)
		}

		s.CreateAccount(addrOpt, corepb.AccountType_Contract)
		tvmStore := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
		if err := tvmStore.Write(s, addrOpt, slotOpt, val1); err != nil {
			t.Fatalf("TVMStorage.Write: %v", err)
		}

		s.CreateAccount(addrRecreate, corepb.AccountType_Contract)
		cRec := s.BeginLegacyTVMStorageCommit(addrRecreate, true)
		physGen0 := s.LegacyTVMStorageRowKey(addrRecreate, slotGen0)
		if err := cRec.WriteRowWithSlot(slotGen0, physGen0, val1, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatalf("gen0 WriteRowWithSlot: %v", err)
		}

		r1, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit block 1: %v", err)
		}
		roots = append(roots, r1)

		// Block 2: SSTORE(0) deletion + DeleteAccount/recreate generation bump.
		s, err = New(r1, db)
		if err != nil {
			t.Fatalf("reopen block 2: %v", err)
		}
		cV0Del := s.BeginLegacyTVMStorageCommit(addrV0, true)
		if err := cV0Del.WriteRowWithSlot(slotLegacyV0, physV0, tcommon.Hash{}, val1, true, true, nil); err != nil {
			t.Fatalf("SSTORE(0) WriteRowWithSlot: %v", err)
		}
		s.DeleteAccount(addrRecreate)
		r2, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit block 2: %v", err)
		}
		roots = append(roots, r2)

		// Block 3: Recreate addrRecreate at generation=1 and write a new slot.
		s, err = New(r2, db)
		if err != nil {
			t.Fatalf("reopen block 3: %v", err)
		}
		s.CreateAccount(addrRecreate, corepb.AccountType_Contract)
		cRec1 := s.BeginLegacyTVMStorageCommit(addrRecreate, true)
		physGen1 := s.LegacyTVMStorageRowKey(addrRecreate, slotGen1)
		if err := cRec1.WriteRowWithSlot(slotGen1, physGen1, val2, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatalf("gen1 WriteRowWithSlot: %v", err)
		}
		r3, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit block 3: %v", err)
		}
		roots = append(roots, r3)

		if record {
			metaV0 := &contractpb.SmartContract{ContractAddress: addrV0.Bytes(), Version: 0}
			metaV1 := &contractpb.SmartContract{ContractAddress: addrV1.Bytes(), Version: 1}
			physDirect := LegacyStorageRowKey(addrV0, slotDirect, metaV0)
			physV0Check := LegacyStorageRowKey(addrV0, slotLegacyV0, metaV0)
			physV1Check := LegacyStorageRowKey(addrV1, slotLegacyV1, metaV1)
			optKeyCheck := OptimizedStorageRowKey(addrOpt, slotOpt, nil)
			physGen0Check := LegacyStorageRowKey(addrRecreate, slotGen0, nil)
			physGen1Check := LegacyStorageRowKey(addrRecreate, slotGen1, nil)

			checks := []struct {
				name  string
				owner tcommon.Address
				gen   uint64
				phys  []byte
				want  tcommon.Hash
			}{
				{"direct SetState", addrV0, 0, physDirect[:], slotDirect},
				{"legacy V0 retained after SSTORE(0)", addrV0, 0, physV0Check[:], slotLegacyV0},
				{"legacy V1 hashed slot", addrV1, 0, physV1Check[:], slotLegacyV1},
				{"optimized 48B key", addrOpt, 0, optKeyCheck, slotOpt},
				{"recreate gen=0 retained", addrRecreate, 0, physGen0Check[:], slotGen0},
				{"recreate gen=1 recorded", addrRecreate, 1, physGen1Check[:], slotGen1},
			}
			for _, tc := range checks {
				got, ok, err := rawdb.ReadStateStoragePreimage(disk, tc.owner, tc.gen, tc.phys)
				if err != nil || !ok || got != tc.want {
					t.Errorf("%s: got (%s, ok=%v, err=%v), want (%s, true, nil)", tc.name, got.Hex(), ok, err, tc.want.Hex())
				}
			}
		}
		return roots, disk
	}

	rootsOff, _ := runSequence(t, false)
	rootsOn, _ := runSequence(t, true)
	if len(rootsOff) != len(rootsOn) {
		t.Fatalf("root count mismatch: %d vs %d", len(rootsOff), len(rootsOn))
	}
	for i := range rootsOff {
		if rootsOff[i] != rootsOn[i] {
			t.Fatalf("MuHash root diverged at block %d: off=%s on=%s", i+1, rootsOff[i].Hex(), rootsOn[i].Hex())
		}
	}
}

func TestStoragePreimageProposal99And102Migration(t *testing.T) {
	for _, tc := range []struct {
		name               string
		protectLegacyReads bool
		wantOnPureRead     bool
	}{
		{"proposal99_read_migrates", false, true},
		{"proposal102_read_does_not_migrate", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, disk, db := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
			addr := testAddr(30)
			slot := tcommon.HexToHash("0xabcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789")
			val := tcommon.Hash{31: 77}
			legacyKey := LegacyStorageRowKey(addr, slot, nil)
			optKey := OptimizedStorageRowKey(addr, slot, nil)

			// Seed legacy row via raw KV (simulating pre-flag historical sync).
			s.CreateAccount(addr, corepb.AccountType_Contract)
			if err := s.SetAccountKV(addr, kvdomains.ContractStorage, legacyKey[:], val[:]); err != nil {
				t.Fatalf("seed legacy kv: %v", err)
			}
			root, err := s.Commit()
			if err != nil {
				t.Fatalf("seed commit: %v", err)
			}

			// Pure read block.
			s, err = New(root, db)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			store := &TVMStorage{Optimize: true, ProtectLegacyReads: tc.protectLegacyReads}
			got, exists, _, err := store.Read(s, addr, slot)
			if err != nil || !exists || got != val {
				t.Fatalf("Read: got=%s exists=%v err=%v", got.Hex(), exists, err)
			}
			root, err = s.Commit()
			if err != nil {
				t.Fatalf("read commit: %v", err)
			}

			gotOpt, okOpt, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optKey)
			if err != nil {
				t.Fatalf("read opt preimage: %v", err)
			}
			gotLeg, okLeg, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, legacyKey[:])
			if err != nil {
				t.Fatalf("read legacy preimage: %v", err)
			}
			if okOpt != tc.wantOnPureRead || okLeg != tc.wantOnPureRead {
				t.Fatalf("after pure read: okOpt=%v okLeg=%v, want %v", okOpt, okLeg, tc.wantOnPureRead)
			}
			if tc.wantOnPureRead && (gotOpt != slot || gotLeg != slot) {
				t.Fatalf("preimage mismatch: opt=%s leg=%s want=%s", gotOpt.Hex(), gotLeg.Hex(), slot.Hex())
			}

			// Explicit SSTORE(0) write under Proposal 102 must record both keys.
			if tc.protectLegacyReads {
				s, err = New(root, db)
				if err != nil {
					t.Fatalf("reopen write: %v", err)
				}
				store2 := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
				if _, _, _, err := store2.Read(s, addr, slot); err != nil {
					t.Fatalf("Read before write: %v", err)
				}
				if err := store2.Write(s, addr, slot, tcommon.Hash{}); err != nil {
					t.Fatalf("Write zero: %v", err)
				}
				if _, err := s.Commit(); err != nil {
					t.Fatalf("write commit: %v", err)
				}
				if g, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, optKey); err != nil || !ok || g != slot {
					t.Fatalf("after write opt preimage: (%s, %v, %v), want %s", g.Hex(), ok, err, slot.Hex())
				}
				if g, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, legacyKey[:]); err != nil || !ok || g != slot {
					t.Fatalf("after write legacy preimage: (%s, %v, %v), want %s", g.Hex(), ok, err, slot.Hex())
				}
			}
		})
	}
}

func TestStoragePreimageRevertAndNestedSnapshot(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(40)
	s.CreateAccount(addr, corepb.AccountType_Contract)

	keptSlot := tcommon.Hash{0: 1, 31: 1}
	revSetState := tcommon.Hash{0: 2, 31: 2}
	revLegacy := tcommon.Hash{0: 3, 31: 3}
	revOpt := tcommon.Hash{0: 4, 31: 4}
	revFwd := tcommon.Hash{0: 5, 31: 5}
	val := tcommon.Hash{31: 88}

	s.SetState(addr, keptSlot, val)
	markAfterKept := s.StoragePreimageCount()
	if markAfterKept == 0 {
		t.Fatal("expected keptSlot preimage buffered")
	}

	snap := s.Snapshot()
	s.SetState(addr, revSetState, val)
	c := s.BeginLegacyTVMStorageCommit(addr, true)
	physRevLegacy := s.LegacyTVMStorageRowKey(addr, revLegacy)
	if err := c.WriteRowWithSlot(revLegacy, physRevLegacy, val, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatalf("WriteRowWithSlot: %v", err)
	}
	store := &TVMStorage{Optimize: true, ProtectLegacyReads: true}
	if err := store.Write(s, addr, revOpt, val); err != nil {
		t.Fatalf("TVMStorage.Write: %v", err)
	}
	physRevFwd := s.LegacyTVMStorageRowKey(addr, revFwd)
	rec, _ := makeStoragePreimageRecord(addr, 0, physRevFwd[:], revFwd)
	s.RecordStoragePreimages([]StoragePreimageRecord{rec})

	if s.StoragePreimageCount() <= markAfterKept {
		t.Fatal("expected reverted writes to increase buffered preimage count before revert")
	}

	s.RevertToSnapshot(snap)
	if got := s.StoragePreimageCount(); got != markAfterKept {
		t.Fatalf("StoragePreimageCount after revert = %d, want %d", got, markAfterKept)
	}

	if _, err := s.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	physKept := LegacyStorageRowKey(addr, keptSlot, nil)
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKept[:]); err != nil || !ok || got != keptSlot {
		t.Fatalf("kept preimage: (%s, %v, %v), want %s", got.Hex(), ok, err, keptSlot.Hex())
	}
	for _, absent := range [][]byte{
		LegacyStorageRowKey(addr, revSetState, nil).Bytes(),
		physRevLegacy[:],
		OptimizedStorageRowKey(addr, revOpt, nil),
		physRevFwd[:],
	} {
		if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, absent); err != nil || ok {
			t.Fatalf("reverted preimage leaked: phys=%x got=%s ok=%v err=%v", absent, got.Hex(), ok, err)
		}
	}
}

func TestStoragePreimageCollidingLegacyV0AcrossBlocks(t *testing.T) {
	s, disk, db := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(50)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0})

	// Two distinct slots sharing identical low 16 bytes -> same legacy V0 physical row key.
	slotA := tcommon.HexToHash("0x11111111111111111111111111111111deadbeefcafebabe0123456789abcdef")
	slotB := tcommon.HexToHash("0x22222222222222222222222222222222deadbeefcafebabe0123456789abcdef")
	physA := s.LegacyTVMStorageRowKey(addr, slotA)
	physB := s.LegacyTVMStorageRowKey(addr, slotB)
	if physA != physB {
		t.Fatalf("expected legacy V0 collision: %s vs %s", physA.Hex(), physB.Hex())
	}

	writeBlock := func(root tcommon.Hash, slot, val tcommon.Hash) tcommon.Hash {
		t.Helper()
		var err error
		if root != (tcommon.Hash{}) {
			s, err = New(root, db)
			if err != nil {
				t.Fatalf("New: %v", err)
			}
		}
		c := s.BeginLegacyTVMStorageCommit(addr, false)
		if err := c.WriteRowWithSlot(slot, physA, val, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatalf("WriteRowWithSlot: %v", err)
		}
		nextRoot, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit: %v", err)
		}
		got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physA[:])
		if err != nil || !ok || got != slot {
			t.Fatalf("after writing %s: got (%s, ok=%v, err=%v)", slot.Hex(), got.Hex(), ok, err)
		}
		return nextRoot
	}

	// Block 1: slotA -> Block 2: slotB -> Block 3: slotA again.
	// Block 3 must NOT falsely hit a stale slotA cache entry from Block 1.
	r1 := writeBlock(tcommon.Hash{}, slotA, tcommon.Hash{31: 1})
	r2 := writeBlock(r1, slotB, tcommon.Hash{31: 2})
	_ = writeBlock(r2, slotA, tcommon.Hash{31: 3})
}

func TestStoragePreimageDedupCacheZeroCacheAndCrashSafety(t *testing.T) {
	t.Run("dedup_skips_repeat_block_writes", func(t *testing.T) {
		s, disk, db := newPreimageTestState(t, DatabaseConfig{
			RecordStoragePreimages:        true,
			StoragePreimageCacheSizeBytes: 1 << 20,
		})
		addr := testAddr(60)
		slot := tcommon.Hash{31: 9}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		phys := s.LegacyTVMStorageRowKey(addr, slot)

		// Block 1: write same slot multiple times in one block -> coalesced to 1 Put.
		c := s.BeginLegacyTVMStorageCommit(addr, false)
		for i := 1; i <= 5; i++ {
			if err := c.WriteRowWithSlot(slot, phys, tcommon.Hash{31: byte(i)}, tcommon.Hash{}, false, false, nil); err != nil {
				t.Fatalf("write %d: %v", i, err)
			}
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatalf("Commit block 1: %v", err)
		}
		if disk.batchWrites != 1 || disk.putKeys != 1 {
			t.Fatalf("block 1 writes: batches=%d keys=%d, want 1/1", disk.batchWrites, disk.putKeys)
		}

		// Block 2: same slot again -> 100% cache hit, 0 Pebble batches!
		s2, err := New(r1, db)
		if err != nil {
			t.Fatalf("New block 2: %v", err)
		}
		c2 := s2.BeginLegacyTVMStorageCommit(addr, false)
		if err := c2.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 99}, tcommon.Hash{31: 5}, true, true, nil); err != nil {
			t.Fatalf("block 2 write: %v", err)
		}
		if _, err := s2.Commit(); err != nil {
			t.Fatalf("Commit block 2: %v", err)
		}
		if disk.batchWrites != 1 || disk.putKeys != 1 {
			t.Fatalf("block 2 should hit dedup cache: batches=%d keys=%d, want 1/1", disk.batchWrites, disk.putKeys)
		}
	})

	t.Run("disable_cache_writes_every_block", func(t *testing.T) {
		s, disk, db := newPreimageTestState(t, DatabaseConfig{
			RecordStoragePreimages:        true,
			StoragePreimageCacheSizeBytes: DisableStoragePreimageCache,
		})
		addr := testAddr(61)
		slot := tcommon.Hash{31: 10}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		phys := s.LegacyTVMStorageRowKey(addr, slot)

		c := s.BeginLegacyTVMStorageCommit(addr, false)
		if err := c.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 1}, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatal(err)
		}
		r1, err := s.Commit()
		if err != nil {
			t.Fatal(err)
		}
		s2, err := New(r1, db)
		if err != nil {
			t.Fatal(err)
		}
		c2 := s2.BeginLegacyTVMStorageCommit(addr, false)
		if err := c2.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 2}, tcommon.Hash{31: 1}, true, true, nil); err != nil {
			t.Fatal(err)
		}
		if _, err := s2.Commit(); err != nil {
			t.Fatal(err)
		}
		if disk.batchWrites != 2 || disk.putKeys != 2 {
			t.Fatalf("cache-disabled writes: batches=%d keys=%d, want 2/2", disk.batchWrites, disk.putKeys)
		}
	})

	t.Run("batch_error_does_not_pollute_cache", func(t *testing.T) {
		s, disk, _ := newPreimageTestState(t, DatabaseConfig{
			RecordStoragePreimages:        true,
			StoragePreimageCacheSizeBytes: 1 << 20,
		})
		addr := testAddr(62)
		slot := tcommon.Hash{31: 11}
		s.CreateAccount(addr, corepb.AccountType_Contract)
		phys := s.LegacyTVMStorageRowKey(addr, slot)

		c := s.BeginLegacyTVMStorageCommit(addr, false)
		if err := c.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 1}, tcommon.Hash{}, false, false, nil); err != nil {
			t.Fatal(err)
		}
		disk.injectErr = errors.New("simulated disk write failure")
		if _, err := s.Commit(); err == nil {
			t.Fatal("expected Commit to fail on injected batch error")
		}
		if _, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:]); err != nil || ok {
			t.Fatalf("failed batch should not persist preimage: ok=%v err=%v", ok, err)
		}

		// Clear injected error and retry: cache must not have admitted the failed write.
		disk.injectErr = nil
		if _, err := s.Commit(); err != nil {
			t.Fatalf("retry Commit: %v", err)
		}
		got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:])
		if err != nil || !ok || got != slot {
			t.Fatalf("after retry: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, slot.Hex())
		}
	})
}

func TestStoragePreimageDeferFoldAsyncCommit(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(70)
	slot := tcommon.HexToHash("0x4242424242424242424242424242424242424242424242424242424242424242")
	s.CreateAccount(addr, corepb.AccountType_Contract)
	phys := s.LegacyTVMStorageRowKey(addr, slot)
	c := s.BeginLegacyTVMStorageCommit(addr, true)
	if err := c.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 5}, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatal(err)
	}

	// Simulate --sync.async-commit (deferFold with CommitScope).
	scope := s.NewCommitScope()
	defer scope.Discard()
	s.SetDeferFold(true)
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1, DeepAsync: true}); err != nil {
		t.Fatalf("Commit with deferFold: %v", err)
	}
	if s.StoragePreimageCount() != 0 {
		t.Fatalf("expected buffered preimages cleared after deferFold Commit, got %d", s.StoragePreimageCount())
	}
	// Before Fold and FlushLatest, sp1- must NOT leak to DiskDB().
	if _, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:]); err != nil || ok {
		t.Fatalf("deferFold leaked preimage to disk before Fold/FlushLatest: ok=%v err=%v", ok, err)
	}
	captured := s.TakeCapturedFold()
	if captured == nil {
		t.Fatal("expected deferred commit to capture fold")
	}
	if _, err := captured.Fold(s.accountKVIndex()); err != nil {
		t.Fatalf("captured.Fold: %v", err)
	}
	gotLayer, okLayer, err := rawdb.ReadStateStoragePreimage(s.accountKVIndex(), addr, 0, phys[:])
	if err != nil || !okLayer || gotLayer != slot {
		t.Fatalf("deferFold layer preimage after Fold: got (%s, ok=%v, err=%v), want %s", gotLayer.Hex(), okLayer, err, slot.Hex())
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("scope.FlushLatest: %v", err)
	}
	got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:])
	if err != nil || !ok || got != slot {
		t.Fatalf("deferFold disk preimage after FlushLatest: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, slot.Hex())
	}

	// A synchronous block following a handoff borrows once, then returns the
	// buffer itself because there is no CapturedCommit to release it.
	slot2 := tcommon.Hash{31: 0x12}
	s.SetState(addr, slot2, tcommon.Hash{31: 1})
	if s.storagePreimagesPoolPtr == nil {
		t.Fatal("expected the next block to borrow a preimage buffer")
	}
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 2}); err != nil {
		t.Fatalf("synchronous commit after handoff: %v", err)
	}
	if s.storagePreimages != nil || s.storagePreimagesPoolPtr != nil || s.storagePreimagesPreferPool {
		t.Fatal("synchronous commit retained the borrowed buffer or pool preference")
	}
	if err := scope.FlushLatest(); err != nil {
		t.Fatalf("scope.FlushLatest synchronous block 2: %v", err)
	}
	phys2 := LegacyStorageRowKey(addr, slot2, nil)
	if got2, ok2, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys2[:]); err != nil || !ok2 || got2 != slot2 {
		t.Fatalf("synchronous disk preimage after FlushLatest: got (%s, ok=%v, err=%v), want %s", got2.Hex(), ok2, err, slot2.Hex())
	}
}

func TestStoragePreimageHistoricalViewNeverCaptures(t *testing.T) {
	s, _, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	if !s.shouldCaptureStoragePreimages() {
		t.Fatal("expected normal StateDB to capture preimages")
	}
	s.accountKVLatestReader = historicalLatestView{blockNum: 100}
	if s.shouldCaptureStoragePreimages() {
		t.Fatal("expected historicalLatestView StateDB to never capture preimages")
	}
}

// STATE-06: Commit through a blockbuffer layer followed by Discard (fork rollback)
// must leak zero sp1- rows to DiskDB() and must not poison storagePreimageCache
// for a subsequent canonical commit writing a colliding legacy physical key.
func TestStoragePreimageBlockBufferDiscardNoLeakAndCollidingRetry(t *testing.T) {
	s, disk, db := newPreimageTestState(t, DatabaseConfig{
		RecordStoragePreimages:        true,
		StoragePreimageCacheSizeBytes: 1 << 20,
	})
	addr := testAddr(71)
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetContract(addr, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0})
	root0, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}

	slotA := tcommon.HexToHash("0x11111111111111111111111111111111deadbeefcafebabe0123456789abcdef")
	slotB := tcommon.HexToHash("0x22222222222222222222222222222222deadbeefcafebabe0123456789abcdef")
	phys := LegacyStorageRowKey(addr, slotA, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0})
	if phys != LegacyStorageRowKey(addr, slotB, &contractpb.SmartContract{ContractAddress: addr.Bytes(), Version: 0}) {
		t.Fatal("expected colliding legacy V0 physical keys")
	}

	// Unsolidified fork block in blockbuffer -> Commit -> Discard.
	buf := blockbuffer.New(disk)
	buf.BeginBlock(tcommon.Hash{31: 1}, 1)
	forkState, err := New(root0, db)
	if err != nil {
		t.Fatal(err)
	}
	forkState.SetAccountKVIndexStore(buf)
	cFork := forkState.BeginLegacyTVMStorageCommit(addr, false)
	if err := cFork.WriteRowWithSlot(slotA, phys, tcommon.Hash{31: 1}, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := forkState.Commit(); err != nil {
		t.Fatalf("fork commit into blockbuffer: %v", err)
	}
	// Present in blockbuffer layer, absent on DiskDB().
	if got, ok, err := rawdb.ReadStateStoragePreimage(buf, addr, 0, phys[:]); err != nil || !ok || got != slotA {
		t.Fatalf("blockbuffer preimage: got (%s, %v, %v), want %s", got.Hex(), ok, err, slotA.Hex())
	}
	if _, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:]); err != nil || ok {
		t.Fatalf("unsolidified fork leaked sp1- to DiskDB: ok=%v err=%v", ok, err)
	}
	buf.Discard()

	// Canonical commit writing slotA (and later colliding slotB) must persist cleanly.
	canon, err := New(root0, db)
	if err != nil {
		t.Fatal(err)
	}
	cCanon := canon.BeginLegacyTVMStorageCommit(addr, false)
	if err := cCanon.WriteRowWithSlot(slotA, phys, tcommon.Hash{31: 2}, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatal(err)
	}
	root1, err := canon.Commit()
	if err != nil {
		t.Fatalf("canonical commit slotA: %v", err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:]); err != nil || !ok || got != slotA {
		t.Fatalf("canonical slotA preimage missing (cache poisoned?): got (%s, %v, %v)", got.Hex(), ok, err)
	}

	canon2, err := New(root1, db)
	if err != nil {
		t.Fatal(err)
	}
	cCanon2 := canon2.BeginLegacyTVMStorageCommit(addr, false)
	if err := cCanon2.WriteRowWithSlot(slotB, phys, tcommon.Hash{31: 3}, tcommon.Hash{31: 2}, true, true, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := canon2.Commit(); err != nil {
		t.Fatalf("canonical commit colliding slotB: %v", err)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:]); err != nil || !ok || got != slotB {
		t.Fatalf("canonical colliding slotB preimage: got (%s, %v, %v), want %s", got.Hex(), ok, err, slotB.Hex())
	}
}

// STATE-06: Failed Commit after prepareAccountCommitPlanWithArena must truncate
// unjournaled commit-time preimage records from s.storagePreimages.
func TestStoragePreimageFailedCommitTruncatesUnjournaled(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(72)
	slot := tcommon.Hash{31: 7}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	s.SetState(addr, slot, tcommon.Hash{31: 99})
	preCommitCount := s.StoragePreimageCount()
	if preCommitCount != 1 {
		t.Fatalf("preCommitCount=%d, want 1", preCommitCount)
	}

	// Inject a commit failure during FlushLatest (after prepareAccountCommitPlanWithArena
	// appended an unjournaled recordStoragePreimageForCommit entry).
	disk.injectErr = errors.New("injected commit failure")
	if _, err := s.Commit(); err == nil {
		t.Fatal("expected Commit to fail")
	}
	disk.injectErr = nil
	if got := s.StoragePreimageCount(); got != preCommitCount {
		t.Fatalf("unjournaled preimage records leaked on failed Commit: got %d, want %d", got, preCommitCount)
	}
}

// STATE-06: CapturedCommit.Release() without Fold writes zero sp1- rows.
func TestStoragePreimageCapturedCommitReleaseWritesNothing(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(73)
	slot := tcommon.Hash{31: 8}
	s.CreateAccount(addr, corepb.AccountType_Contract)
	phys := s.LegacyTVMStorageRowKey(addr, slot)
	c := s.BeginLegacyTVMStorageCommit(addr, true)
	if err := c.WriteRowWithSlot(slot, phys, tcommon.Hash{31: 5}, tcommon.Hash{}, false, false, nil); err != nil {
		t.Fatal(err)
	}

	scope := s.NewCommitScope()
	defer scope.Discard()
	s.SetDeferFold(true)
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1, DeepAsync: true}); err != nil {
		t.Fatalf("deferFold Commit: %v", err)
	}
	captured := s.TakeCapturedFold()
	if captured == nil {
		t.Fatal("expected captured fold")
	}
	captured.Release()
	if has, err := rawdb.HasAnyStateStoragePreimages(disk); err != nil || has {
		t.Fatalf("CapturedCommit.Release leaked sp1- to disk: has=%v err=%v", has, err)
	}
}

func TestStoragePreimageJournalSlabRevertAndReset(t *testing.T) {
	s, disk, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
	addr := testAddr(74)
	s.CreateAccount(addr, corepb.AccountType_Contract)

	slotKeep := tcommon.Hash{31: 1}
	slotNext := tcommon.Hash{31: 3}

	s.SetState(addr, slotKeep, tcommon.Hash{31: 11})
	snap := s.Snapshot()
	// Exceed both the 128-entry slab chunk size and the 16-chunk retention cap (2048 entries).
	const revertCount = 2100
	for i := 0; i < revertCount; i++ {
		var sl tcommon.Hash
		sl[28] = 0xaa
		sl[29] = byte(i >> 8)
		sl[30] = byte(i)
		sl[31] = 2
		s.SetState(addr, sl, tcommon.Hash{31: byte(i%250 + 1)})
	}
	if s.StoragePreimageCount() != 1+revertCount {
		t.Fatalf("pre-revert count = %d, want %d", s.StoragePreimageCount(), 1+revertCount)
	}
	s.RevertToSnapshot(snap)
	if s.StoragePreimageCount() != 1 {
		t.Fatalf("post-revert count = %d, want 1", s.StoragePreimageCount())
	}

	if _, err := s.Commit(); err != nil {
		t.Fatalf("Commit block 1: %v", err)
	}
	physKeep := LegacyStorageRowKey(addr, slotKeep, nil)
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physKeep[:]); err != nil || !ok || got != slotKeep {
		t.Fatalf("slotKeep preimage: got (%s, %v, %v), want %s", got.Hex(), ok, err, slotKeep.Hex())
	}
	var firstReverted tcommon.Hash
	firstReverted[28] = 0xaa
	firstReverted[31] = 2
	physRev := LegacyStorageRowKey(addr, firstReverted, nil)
	if _, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physRev[:]); err != nil || ok {
		t.Fatalf("reverted slot preimage leaked: ok=%v err=%v", ok, err)
	}

	// Verify slab chunk retention bound was enforced by journal.reset() during Commit,
	// then reuse the SAME StateDB & journal across another block with nested revert.
	if gotChunks := len(s.journal.storagePreimageChanges.chunks); gotChunks > journalSlabMaxRetained {
		t.Fatalf("retained storagePreimageChanges chunks = %d, want <= %d", gotChunks, journalSlabMaxRetained)
	}
	s.SetState(addr, slotNext, tcommon.Hash{31: 22})
	snap2 := s.Snapshot()
	for i := 0; i < 150; i++ {
		var sl tcommon.Hash
		sl[28] = 0xbb
		sl[30] = byte(i)
		s.SetState(addr, sl, tcommon.Hash{31: byte(i%250 + 1)})
	}
	s.RevertToSnapshot(snap2)
	if _, err := s.Commit(); err != nil {
		t.Fatalf("Commit block 2 on reused journal: %v", err)
	}
	physNext := LegacyStorageRowKey(addr, slotNext, nil)
	if got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, physNext[:]); err != nil || !ok || got != slotNext {
		t.Fatalf("slotNext preimage: got (%s, %v, %v), want %s", got.Hex(), ok, err, slotNext.Hex())
	}
}

type trackingBufferPreimageTarget struct {
	*blockbuffer.Buffer
	mutationBatchCalls int
	newBatchCalls      int
}

func (t *trackingBufferPreimageTarget) NewBatch() ethdb.Batch {
	t.newBatchCalls++
	return t.Buffer.NewBatch()
}

func (t *trackingBufferPreimageTarget) ApplyMutationBatch(count, totalKeyBytes, totalValBytes int, next func(i int) (key, val []byte, del bool)) error {
	t.mutationBatchCalls++
	return t.Buffer.ApplyMutationBatch(count, totalKeyBytes, totalValBytes, next)
}

type closingTrackingBatch struct {
	ethdb.Batch
	putErrAt int
	puts     int
	closed   int
}

func (b *closingTrackingBatch) Put(key, value []byte) error {
	b.puts++
	if b.putErrAt > 0 && b.puts == b.putErrAt {
		return errors.New("injected batch put error")
	}
	return b.Batch.Put(key, value)
}

func (b *closingTrackingBatch) Close() {
	b.closed++
	b.Batch.Close()
}

type closingTrackingBatcher struct {
	ethdb.KeyValueStore
	putErrAt int
	last     *closingTrackingBatch
}

func (b *closingTrackingBatcher) NewBatch() ethdb.Batch {
	tb := &closingTrackingBatch{Batch: b.KeyValueStore.NewBatch(), putErrAt: b.putErrAt}
	b.last = tb
	return tb
}

func TestWriteStoragePreimageRecordsPrefersMutationBatchAndClosesBatcher(t *testing.T) {
	disk := rawdb.NewMemoryDatabase()
	buf := blockbuffer.New(disk)
	buf.BeginBlock(tcommon.Hash{31: 9}, 9)
	target := &trackingBufferPreimageTarget{Buffer: buf}

	addr := testAddr(79)
	slot := tcommon.Hash{31: 0x42}
	phys := LegacyStorageRowKey(addr, slot, nil)
	var rec StoragePreimageRecord
	rec.Owner = addr
	rec.Generation = 0
	rec.PhysicalKeyLen = tcommon.HashLength
	copy(rec.PhysicalKey[:], phys[:])
	rec.RawSlot = slot
	records := []StoragePreimageRecord{rec}
	toWrite := []pendingStoragePreimageWrite{{idx: 0}}

	if err := writeStoragePreimageRecords(target, records, toWrite); err != nil {
		t.Fatalf("writeStoragePreimageRecords(Buffer): %v", err)
	}
	if target.mutationBatchCalls != 1 || target.newBatchCalls != 0 {
		t.Fatalf("expected ApplyMutationBatch=1 NewBatch=0, got ApplyMutationBatch=%d NewBatch=%d", target.mutationBatchCalls, target.newBatchCalls)
	}
	if got, ok, err := rawdb.ReadStateStoragePreimage(buf, addr, 0, phys[:]); err != nil || !ok || got != slot {
		t.Fatalf("preimage in buffer = (%s, %v, %v), want %s", got.Hex(), ok, err, slot.Hex())
	}

	// Batcher fallback must always invoke batch.Close() on both success and Put error.
	batcherOK := &closingTrackingBatcher{KeyValueStore: rawdb.NewMemoryDatabase()}
	if err := writeStoragePreimageRecords(batcherOK, records, toWrite); err != nil {
		t.Fatalf("writeStoragePreimageRecords(Batcher ok): %v", err)
	}
	if batcherOK.last == nil || batcherOK.last.closed != 1 {
		t.Fatalf("expected batch.Close() once on success, got %v", batcherOK.last)
	}
	batcherErr := &closingTrackingBatcher{KeyValueStore: rawdb.NewMemoryDatabase(), putErrAt: 1}
	if err := writeStoragePreimageRecords(batcherErr, records, toWrite); err == nil {
		t.Fatal("expected error from failing batch.Put")
	}
	if batcherErr.last == nil || batcherErr.last.closed != 1 {
		t.Fatalf("expected batch.Close() once on Put error, got %v", batcherErr.last)
	}
}

func TestStoragePreimageDeferredHandoffGuardsAndRace(t *testing.T) {
	t.Run("sync_commit_never_pools", func(t *testing.T) {
		s, _, _ := newPreimageTestState(t, DatabaseConfig{RecordStoragePreimages: true})
		addr := testAddr(80)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, tcommon.Hash{31: 1}, tcommon.Hash{31: 2})
		if _, err := s.Commit(); err != nil {
			t.Fatalf("sync Commit: %v", err)
		}
		if s.storagePreimagesPreferPool || s.storagePreimagesPoolPtr != nil {
			t.Fatalf("sync commit touched preimage pool: prefer=%v ptr=%v", s.storagePreimagesPreferPool, s.storagePreimagesPoolPtr)
		}
	})

	t.Run("error_rollback_before_handoff_preserves_preCommitPreimageLen", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		defer disk.Close()
		buf := blockbuffer.New(disk)
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		defer db.Close()
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.SetAccountKVIndexStore(buf)
		scope := s.NewCommitScope()
		defer scope.Close()

		addr := testAddr(81)
		slotKeep := tcommon.Hash{31: 0x11}
		slotZero := tcommon.Hash{31: 0x22}
		slotRollbackOnly := tcommon.Hash{31: 0x33}
		buf.BeginBlock(tcommon.Hash{31: 1}, 1)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slotKeep, tcommon.Hash{31: 9})
		// Put a rollback-only record between survivors so premature in-place
		// compaction would overwrite it even if rollback restores the length.
		physRO := LegacyStorageRowKey(addr, slotRollbackOnly, nil)
		recRO, ok := makeStoragePreimageRecord(addr, 0, physRO[:], slotRollbackOnly)
		if !ok {
			t.Fatal("makeStoragePreimageRecord failed")
		}
		recRO.terminalDeleteRollbackOnly = true
		s.RecordStoragePreimages([]StoragePreimageRecord{recRO})
		s.SetState(addr, slotZero, tcommon.Hash{31: 8})
		s.SetState(addr, slotZero, tcommon.Hash{})
		before := slices.Clone(s.storagePreimages)
		if len(before) < 3 || before[0].RawSlot != slotKeep || before[1] != recRO || before[2].RawSlot != slotZero {
			t.Fatalf("missing interleaved rollback-only fixture: %+v", before)
		}

		injected := errors.New("injected deferFold flush failure")
		s.SetDeferFold(true)
		_, _, err = s.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber:       1,
			BlockHash:         tcommon.Hash{31: 1},
			FlushLatestDomain: func() error { return injected },
		})
		if !errors.Is(err, injected) {
			t.Fatalf("failing deferFold commit err = %v, want %v", err, injected)
		}
		if !slices.Equal(s.storagePreimages, before) {
			t.Fatalf("post-error storagePreimages = %+v, want %+v", s.storagePreimages, before)
		}
		if failedLayer, ok := buf.NewestInflight(); ok {
			buf.DiscardInflight(failedLayer)
		}

		// Retry on a fresh block layer must succeed and persist slotKeep.
		buf.BeginBlock(tcommon.Hash{31: 1}, 1)
		s.SetDeferFold(true)
		if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber: 1,
			BlockHash:   tcommon.Hash{31: 1},
		}); err != nil {
			t.Fatalf("retry deferFold commit: %v", err)
		}
		capCommit := s.TakeCapturedFold()
		defer capCommit.Release()
		// Commit-time records may follow the original survivors.
		want := slices.Concat(before[:1], before[2:])
		if got := capCommit.storagePreimages; len(got) < len(want) || !slices.Equal(got[:len(want)], want) {
			t.Fatalf("retry preimages = %+v, want prefix %+v", got, want)
		}
		layer, active := buf.NewestInflight()
		if !active {
			t.Fatal("missing inflight view on retry")
		}
		var view blockbuffer.LayerView
		buf.ViewLayerInto(layer, &view)
		if _, err := capCommit.Fold(&view); err != nil {
			t.Fatalf("retry Fold: %v", err)
		}
		if err := buf.CommitInflight(layer); err != nil {
			t.Fatalf("CommitInflight: %v", err)
		}
		physKeep := LegacyStorageRowKey(addr, slotKeep, nil)
		if got, ok, err := rawdb.ReadStateStoragePreimage(buf, addr, 0, physKeep[:]); err != nil || !ok || got != slotKeep {
			t.Fatalf("slotKeep after retry = (%s, %v, %v), want %s", got.Hex(), ok, err, slotKeep.Hex())
		}
		if _, ok, err := rawdb.ReadStateStoragePreimage(buf, addr, 0, physRO[:]); err != nil || ok {
			t.Fatalf("rollback-only preimage after retry: found=%v err=%v", ok, err)
		}
	})

	t.Run("r15_r16_compaction_and_resetJournal_detach", func(t *testing.T) {
		disk := ethrawdb.NewMemoryDatabase()
		defer disk.Close()
		buf := blockbuffer.New(disk)
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		defer db.Close()
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.SetAccountKVIndexStore(buf)
		scope := s.NewCommitScope()
		defer scope.Close()

		addr := testAddr(82)
		slotKeep := tcommon.Hash{31: 0x31}
		slotRollbackOnly := tcommon.Hash{31: 0x32}
		buf.BeginBlock(tcommon.Hash{31: 1}, 1)
		s.CreateAccount(addr, corepb.AccountType_Contract)
		s.SetState(addr, slotKeep, tcommon.Hash{31: 7})
		// Inject a synthetic terminalDeleteRollbackOnly record alongside slotKeep.
		physRO := LegacyStorageRowKey(addr, slotRollbackOnly, nil)
		recRO, ok := makeStoragePreimageRecord(addr, 0, physRO[:], slotRollbackOnly)
		if !ok {
			t.Fatal("makeStoragePreimageRecord failed")
		}
		recRO.terminalDeleteRollbackOnly = true
		s.storagePreimages = append(s.storagePreimages, recRO)

		s.SetDeferFold(true)
		if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{
			BlockNumber: 1,
			BlockHash:   tcommon.Hash{31: 1},
		}); err != nil {
			t.Fatalf("deferFold commit: %v", err)
		}
		// P0 Guard 2: s.storagePreimages and poolPtr must be detached before resetJournal().
		if s.storagePreimages != nil || s.storagePreimagesPoolPtr != nil {
			t.Fatalf("StateDB retained preimage slice after deferFold detach: len=%d ptr=%v", len(s.storagePreimages), s.storagePreimagesPoolPtr)
		}
		capCommit := s.TakeCapturedFold()
		defer capCommit.Release()
		// Commit may legitimately append additional commit-time records for
		// slotKeep (deduplicated at flush); the invariant is that EVERY
		// rollback-only record is filtered and slotKeep survives intact (not
		// zeroed by resetJournal()).
		if len(capCommit.storagePreimages) == 0 {
			t.Fatal("captured preimages empty after compaction")
		}
		sawKeep := false
		for i, rec := range capCommit.storagePreimages {
			if rec.terminalDeleteRollbackOnly || rec.RawSlot == slotRollbackOnly {
				t.Fatalf("captured[%d] retained rollback-only record: %+v", i, rec)
			}
			if rec == (StoragePreimageRecord{}) {
				t.Fatalf("captured[%d] zeroed by resetJournal", i)
			}
			if rec.RawSlot == slotKeep {
				sawKeep = true
			}
		}
		if !sawKeep {
			t.Fatalf("captured preimages missing slotKeep: %+v", capCommit.storagePreimages)
		}
		buf.CommitBlock()
	})

	t.Run("release_independent_of_batch_nil_double_release_and_oversized", func(t *testing.T) {
		// Synthetic CapturedCommit with batch == nil MUST still recycle poolPtr.
		buf := make([]StoragePreimageRecord, 2, 16)
		buf[0] = StoragePreimageRecord{RawSlot: tcommon.Hash{31: 0xaa}}
		ptr := &buf
		capNilBatch := &CapturedCommit{
			batch:                   nil,
			storagePreimages:        buf,
			storagePreimagesPoolPtr: ptr,
		}
		capNilBatch.Release()
		if capNilBatch.storagePreimages != nil || capNilBatch.storagePreimagesPoolPtr != nil {
			t.Fatal("Release did not clear storagePreimages/poolPtr when batch == nil")
		}
		if len(*ptr) != 0 || (*ptr)[:1][0] != (StoragePreimageRecord{}) {
			t.Fatal("Release did not zero and reset pooled preimage slice when batch == nil")
		}
		// Second Release MUST be a safe idempotent no-op.
		capNilBatch.Release()

		// Zero-touch deferFold commit + double Release.
		disk := ethrawdb.NewMemoryDatabase()
		defer disk.Close()
		bb := blockbuffer.New(disk)
		db := NewDatabaseWithConfig(disk, DatabaseConfig{RecordStoragePreimages: true})
		defer db.Close()
		s, err := New(tcommon.Hash{}, db)
		if err != nil {
			t.Fatal(err)
		}
		s.SetAccountKVIndexStore(bb)
		scope := s.NewCommitScope()
		defer scope.Close()
		bb.BeginBlock(tcommon.Hash{31: 1}, 1)
		s.SetDeferFold(true)
		if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{BlockNumber: 1, BlockHash: tcommon.Hash{31: 1}}); err != nil {
			t.Fatalf("zero-touch deferFold commit: %v", err)
		}
		zeroCap := s.TakeCapturedFold()
		zeroCap.Release()
		zeroCap.Release()
		bb.CommitBlock()

		// Oversized cap (> storagePreimageMaxRetainedCap) MUST be dropped, not pooled.
		bigBuf := make([]StoragePreimageRecord, 1, storagePreimageMaxRetainedCap+1)
		bigBuf[0] = StoragePreimageRecord{RawSlot: tcommon.Hash{31: 0xbb}}
		bigPtr := &bigBuf
		releaseStoragePreimageSlice(bigPtr)
		if *bigPtr != nil {
			t.Fatal("oversized preimage buffer was not dropped")
		}
	})

	t.Run("concurrent_deferFold_fold_and_release_under_race", func(t *testing.T) {
		runSeq := func(t *testing.T, async bool) ([]tcommon.Hash, map[string]tcommon.Hash) {
			t.Helper()
			mem := ethrawdb.NewMemoryDatabase()
			defer mem.Close()
			bb := blockbuffer.New(mem)
			if async {
				bb.SetMaxInflight(8)
			}
			db := NewDatabaseWithConfig(mem, DatabaseConfig{RecordStoragePreimages: true})
			defer db.Close()
			s, err := New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatal(err)
			}
			s.SetAccountKVIndexStore(bb)
			sc := s.NewCommitScope()
			defer sc.Close()

			const blocks = 32
			roots := make([]tcommon.Hash, blocks)
			addr := testAddr(83)
			var submit func(uint64, *CapturedCommit)
			var finish func()
			if async {
				submit, finish = startTestFoldWorker(t, bb, roots)
				defer finish()
			}

			for i := uint64(1); i <= blocks; i++ {
				bh := tcommon.Hash{31: byte(i)}
				ph := tcommon.Hash{31: byte(i - 1)}
				bb.BeginBlock(bh, i)
				if i == 1 {
					s.CreateAccount(addr, corepb.AccountType_Contract)
				}
				slotA := tcommon.Hash{30: 1, 31: byte(i)}
				slotB := tcommon.Hash{30: 2, 31: byte(i)}
				s.SetState(addr, slotA, tcommon.Hash{31: byte(i)})
				if i%4 == 0 {
					// Transient rollback-only delete mixed with real writes.
					s.SetState(addr, slotB, tcommon.Hash{31: 0xfe})
					s.SetState(addr, slotB, tcommon.Hash{})
				}
				if async {
					s.SetDeferFold(true)
				}
				r, _, err := s.CommitWithStatsOptionsInScope(sc, CommitOptions{
					BlockNumber:     i,
					BlockHash:       bh,
					ParentHash:      ph,
					CommitmentTxNum: i * 10,
				})
				if err != nil {
					t.Fatalf("block %d commit: %v", i, err)
				}
				if async {
					submit(i, s.TakeCapturedFold())
				} else {
					bb.CommitBlock()
					roots[i-1] = r
				}
			}
			if async {
				finish()
			}
			if err := bb.FlushUpTo(blocks, mem); err != nil {
				t.Fatalf("FlushUpTo: %v", err)
			}
			gotPreimages := make(map[string]tcommon.Hash)
			it := mem.NewIterator([]byte("sp1-"), nil)
			defer it.Release()
			for it.Next() {
				var slot tcommon.Hash
				copy(slot[:], it.Value())
				gotPreimages[string(it.Key())] = slot
			}
			if err := it.Error(); err != nil {
				t.Fatal(err)
			}
			return roots, gotPreimages
		}

		syncRoots, syncPreimages := runSeq(t, false)
		asyncRoots, asyncPreimages := runSeq(t, true)
		for i := range syncRoots {
			if syncRoots[i] != asyncRoots[i] {
				t.Fatalf("block %d root mismatch: sync=%x async=%x", i+1, syncRoots[i], asyncRoots[i])
			}
		}
		if len(syncPreimages) == 0 || len(syncPreimages) != len(asyncPreimages) {
			t.Fatalf("preimage count mismatch: sync=%d async=%d", len(syncPreimages), len(asyncPreimages))
		}
		for k, want := range syncPreimages {
			if got, ok := asyncPreimages[k]; !ok || got != want {
				t.Fatalf("preimage %x mismatch: got=(%x,%v) want=%x", []byte(k), got, ok, want)
			}
		}
	})
}
