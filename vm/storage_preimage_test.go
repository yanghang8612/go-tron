package vm

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func buildSSTOREBytecode(slot, value tcommon.Hash, revertAfter bool) []byte {
	code := make([]byte, 0, 72)
	code = append(code, byte(PUSH32))
	code = append(code, value[:]...)
	code = append(code, byte(PUSH32))
	code = append(code, slot[:]...)
	code = append(code, byte(SSTORE))
	if revertAfter {
		code = append(code, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(REVERT))
	} else {
		code = append(code, byte(STOP))
	}
	return code
}

func TestTVMStoragePreimageEndToEndLegacyAndOptimized(t *testing.T) {
	for _, tc := range []struct {
		name               string
		optimize           bool
		protectLegacyReads bool
		contractVersion    int32
	}{
		{"legacy_v0", false, false, 0},
		{"legacy_v1", false, false, 1},
		{"proposal102_optimized", true, true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			disk := ethrawdb.NewMemoryDatabase()
			db := state.NewDatabaseWithConfig(disk, state.DatabaseConfig{
				RecordStoragePreimages: true,
			})
			defer db.Close()

			sdb, err := state.New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatalf("state.New: %v", err)
			}

			caller := tcommon.Address{0: 0x41, 20: 0x20}
			target := tcommon.Address{0: 0x41, 20: 0x21}
			revertTarget := tcommon.Address{0: 0x41, 20: 0x22}

			committedSlot := tcommon.HexToHash("0x9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a4b3c2d1e0f1234")
			revertedSlot := tcommon.HexToHash("0x11223344556677889900aabbccddeeff102030405060708090a0b0c0d0e0f001")
			val := tcommon.HexToHash("0x000000000000000000000000000000000000000000000000000000000000cafe")

			sdb.CreateAccount(caller, corepb.AccountType_Normal)
			sdb.CreateAccount(target, corepb.AccountType_Contract)
			sdb.SetContract(target, &contractpb.SmartContract{ContractAddress: target.Bytes(), Version: tc.contractVersion})
			sdb.SetCode(target, buildSSTOREBytecode(committedSlot, val, false))

			sdb.CreateAccount(revertTarget, corepb.AccountType_Contract)
			sdb.SetContract(revertTarget, &contractpb.SmartContract{ContractAddress: revertTarget.Bytes(), Version: tc.contractVersion})
			sdb.SetCode(revertTarget, buildSSTOREBytecode(revertedSlot, val, true))

			cfg := TVMConfig{
				OptimizeStorage:           tc.optimize,
				ProtectLegacyStorageReads: tc.protectLegacyReads,
			}

			// 1. Committed SSTORE call.
			tvmOK := NewTVM(sdb, nil, caller, 1, 1000, tcommon.Address{}, 1, cfg)
			if _, _, err := tvmOK.Call(caller, target, nil, 1_000_000, 0); err != nil {
				t.Fatalf("committed Call failed: %v", err)
			}

			// 2. Reverted SSTORE call (must NOT leave a preimage in sp1-).
			tvmRev := NewTVM(sdb, nil, caller, 1, 1000, tcommon.Address{}, 1, cfg)
			if _, _, err := tvmRev.Call(caller, revertTarget, nil, 1_000_000, 0); err != ErrExecutionReverted {
				t.Fatalf("expected ErrExecutionReverted, got %v", err)
			}

			if _, err := sdb.Commit(); err != nil {
				t.Fatalf("Commit: %v", err)
			}
			reopened, err := state.New(tcommon.Hash{}, db)
			if err != nil {
				t.Fatalf("reopen state: %v", err)
			}
			if gotVal := reopened.GetState(target, committedSlot); gotVal != val {
				t.Fatalf("committed storage value = %s, want %s", gotVal.Hex(), val.Hex())
			}

			meta := &contractpb.SmartContract{ContractAddress: target.Bytes(), Version: tc.contractVersion}
			var committedPhys, revertedPhys []byte
			if tc.optimize {
				committedPhys = state.OptimizedStorageRowKey(target, committedSlot, meta)
				revertedPhys = state.OptimizedStorageRowKey(revertTarget, revertedSlot, meta)
			} else {
				legC := state.LegacyStorageRowKey(target, committedSlot, meta)
				legR := state.LegacyStorageRowKey(revertTarget, revertedSlot, meta)
				committedPhys = legC[:]
				revertedPhys = legR[:]
			}

			got, ok, err := rawdb.ReadStateStoragePreimage(disk, target, 0, committedPhys)
			if err != nil || !ok || got != committedSlot {
				t.Fatalf("committed slot preimage: got (%s, ok=%v, err=%v), want %s", got.Hex(), ok, err, committedSlot.Hex())
			}
			if gotRev, okRev, err := rawdb.ReadStateStoragePreimage(disk, revertTarget, 0, revertedPhys); err != nil || okRev {
				t.Fatalf("reverted slot preimage leaked: got (%s, ok=%v, err=%v)", gotRev.Hex(), okRev, err)
			}
		})
	}
}
