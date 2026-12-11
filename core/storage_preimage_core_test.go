package core

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
)

func TestWriteHistoryBlockHashRecordsStoragePreimage(t *testing.T) {
	for _, tc := range []struct {
		name     string
		optimize bool
	}{
		{"legacy", false},
		{"optimized_proposal102", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := state.NewDatabaseWithConfig(disk, state.DatabaseConfig{
				RecordStoragePreimages: true,
			})
			defer db.Close()

			statedb, err := state.New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatalf("state.New: %v", err)
			}
			dp := state.NewDynamicProperties()
			deployHistoryBlockHash(statedb, dp)
			if tc.optimize {
				dp.Set("allow_optimize_tvm_storage_key", 1)
			}

			blockNum := uint64(42)
			parentHash := tcommon.HexToHash("0xfeedfacecafebeef0123456789abcdef0123456789abcdef0123456789abcdef")
			writeHistoryBlockHash(statedb, dp, blockNum, parentHash)

			if _, err := statedb.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}

			wantSlot := uint64ToDataWord((blockNum - 1) % historyServeWindow)
			legacyKey := state.LegacyStorageRowKey(historyStorageAddress, wantSlot, nil)
			if got, ok, err := rawdb.ReadStateStoragePreimage(disk, historyStorageAddress, 0, legacyKey[:]); err != nil || !ok || got != wantSlot {
				t.Fatalf("legacy history preimage: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, wantSlot.Hex())
			}
			if tc.optimize {
				optKey := state.OptimizedStorageRowKey(historyStorageAddress, wantSlot, nil)
				if got, ok, err := rawdb.ReadStateStoragePreimage(disk, historyStorageAddress, 0, optKey); err != nil || !ok || got != wantSlot {
					t.Fatalf("optimized history preimage: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, wantSlot.Hex())
				}
			}
		})
	}
}

func TestCanonicalPublicationWriteSealCarriesStoragePreimages(t *testing.T) {
	addr := tcommon.Address{0: 0x41, 20: 99}
	slot := tcommon.HexToHash("0x0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20")
	phys := state.LegacyStorageRowKey(addr, slot, nil)
	var rec state.StoragePreimageRecord
	rec.Owner = addr
	rec.Generation = 0
	rec.PhysicalKeyLen = rawdb.StateStoragePreimageLegacyKeyLen
	copy(rec.PhysicalKey[:], phys[:])
	rec.RawSlot = slot

	source := &discardShadowTaskResult{}
	canonical := &discardShadowTaskResult{
		storagePreimages: []state.StoragePreimageRecord{rec},
	}
	seal, err := newCanonicalPublicationWriteSeal("VM", source, canonical)
	if err != nil {
		t.Fatalf("newCanonicalPublicationWriteSeal: %v", err)
	}
	if len(seal.storagePreimages) != 1 || seal.storagePreimages[0] != rec {
		t.Fatalf("seal.storagePreimages = %+v, want [%+v]", seal.storagePreimages, rec)
	}

	disk := ethrawdb.NewMemoryDatabase()
	db := state.NewDatabaseWithConfig(disk, state.DatabaseConfig{RecordStoragePreimages: true})
	defer db.Close()
	statedb, err := state.New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatalf("state.New: %v", err)
	}
	statedb.RecordStoragePreimages(seal.storagePreimages)
	if _, err := statedb.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	got, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, phys[:])
	if err != nil || !ok || got != slot {
		t.Fatalf("persisted sealed preimage: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, slot.Hex())
	}
}
