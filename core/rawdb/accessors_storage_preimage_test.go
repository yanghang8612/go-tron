package rawdb

import (
	"bytes"
	"testing"

	"github.com/tronprotocol/go-tron/common"
)

func TestStateStoragePreimageRoundTripAndIteration(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()

	hasAny, err := HasAnyStateStoragePreimages(db)
	if err != nil || hasAny {
		t.Fatalf("empty db HasAnyStateStoragePreimages = (%v, %v), want (false, nil)", hasAny, err)
	}

	contractA := common.Address{0x41, 0xaa, 0x01}
	contractB := common.Address{0x41, 0xbb, 0x02}
	legacyKey := common.Hash{0x11, 0x22, 0x33}
	optKey := bytes.Repeat([]byte{0x44}, StateStoragePreimageOptimizedKeyLen)
	slot1 := common.Hash{0x01, 0x02, 0x03, 31: 0x09}
	slot2 := common.Hash{0xaa, 0xbb, 31: 0x0a}
	slotB := common.Hash{0xcc, 31: 0x0b}

	// Write legacy 32B key and optimized 48B key under contractA gen 0, plus another under gen 1 and contractB.
	if err := WriteStateStoragePreimage(db, contractA, 0, legacyKey[:], slot1); err != nil {
		t.Fatal(err)
	}
	if err := WriteStateStoragePreimage(db, contractA, 0, optKey, slot2); err != nil {
		t.Fatal(err)
	}
	if err := WriteStateStoragePreimage(db, contractA, 1, legacyKey[:], slot2); err != nil {
		t.Fatal(err)
	}
	if err := WriteStateStoragePreimage(db, contractB, 0, legacyKey[:], slotB); err != nil {
		t.Fatal(err)
	}

	hasAny, err = HasAnyStateStoragePreimages(db)
	if err != nil || !hasAny {
		t.Fatalf("populated db HasAnyStateStoragePreimages = (%v, %v), want (true, nil)", hasAny, err)
	}

	// Verify point lookups (including network-prefix-independent AccountID resolution).
	altPrefixA := contractA.AccountID().Address(0x00)
	if got, ok, err := ReadStateStoragePreimage(db, altPrefixA, 0, legacyKey[:]); err != nil || !ok || got != slot1 {
		t.Fatalf("ReadStateStoragePreimage legacy = (%x, %v, %v), want (%x, true, nil)", got, ok, err, slot1)
	}
	if got, ok, err := ReadStateStoragePreimage(db, contractA, 0, optKey); err != nil || !ok || got != slot2 {
		t.Fatalf("ReadStateStoragePreimage optimized = (%x, %v, %v), want (%x, true, nil)", got, ok, err, slot2)
	}
	if got, ok, err := ReadStateStoragePreimage(db, contractA, 1, legacyKey[:]); err != nil || !ok || got != slot2 {
		t.Fatalf("ReadStateStoragePreimage gen=1 = (%x, %v, %v), want (%x, true, nil)", got, ok, err, slot2)
	}
	if _, ok, err := ReadStateStoragePreimage(db, contractA, 2, legacyKey[:]); err != nil || ok {
		t.Fatalf("ReadStateStoragePreimage absent = (%v, %v), want (false, nil)", ok, err)
	}

	// Reject malformed physical key lengths.
	if err := WriteStateStoragePreimage(db, contractA, 0, []byte{1, 2, 3}, slot1); err == nil {
		t.Fatal("expected error for 3-byte physical key")
	}

	// Per-(owner, generation) prefix iteration isolates contractA gen=0 cleanly.
	var gen0Count int
	if err := IterateStateStoragePreimages(db, contractA, 0, func(phys []byte, slot common.Hash) (bool, error) {
		gen0Count++
		switch len(phys) {
		case StateStoragePreimageLegacyKeyLen:
			if !bytes.Equal(phys, legacyKey[:]) || slot != slot1 {
				t.Fatalf("unexpected legacy row (%x -> %x)", phys, slot)
			}
		case StateStoragePreimageOptimizedKeyLen:
			if !bytes.Equal(phys, optKey) || slot != slot2 {
				t.Fatalf("unexpected optimized row (%x -> %x)", phys, slot)
			}
		default:
			t.Fatalf("unexpected physical key len %d", len(phys))
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if gen0Count != 2 {
		t.Fatalf("IterateStateStoragePreimages(contractA, 0) count = %d, want 2", gen0Count)
	}

	// Full iteration visits all 4 rows.
	var total int
	if err := IterateAllStateStoragePreimages(db, func(_ common.AccountID, _ uint64, _ []byte, _ common.Hash) (bool, error) {
		total++
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if total != 4 {
		t.Fatalf("IterateAllStateStoragePreimages count = %d, want 4", total)
	}
}
