package vm

import (
	"bytes"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestExtCodeHashMetadataBeforeAndAfterProposal102(t *testing.T) {
	for _, tc := range []struct {
		name          string
		code          []byte
		initialHash   []byte
		cacheAfter102 bool
	}{
		{"empty", nil, nil, false},
		{"stop", []byte{byte(STOP)}, nil, true},
		{"nonzero", []byte{byte(JUMPDEST), byte(STOP)}, nil, true},
		{"zero hash", []byte{byte(STOP)}, make([]byte, 32), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, protected := range []bool{false, true} {
				tvm := newTestEVMWithConfig(t, TVMConfig{ProtectLegacyStorageReads: protected})
				addr := tcommon.Address{0: 0x41, 20: 0x42}
				tvm.StateDB.SetContract(addr, &contractpb.SmartContract{
					ContractAddress: addr.Bytes(),
					CodeHash:        tc.initialHash,
				})
				tvm.StateDB.SetCode(addr, tc.code)
				want := tcommon.Keccak256(tc.code)
				if len(tc.initialHash) > 0 {
					want = tcommon.BytesToHash(tc.initialHash)
				}
				if got := tvm.extCodeHash(addr); got != want {
					t.Fatalf("protected=%v: hash=%x, want=%x", protected, got, want)
				}
				var wantCached []byte
				if !protected || tc.cacheAfter102 {
					wantCached = want.Bytes()
				}
				if got := tvm.StateDB.GetContract(addr).GetCodeHash(); !bytes.Equal(got, wantCached) {
					t.Fatalf("protected=%v: cached hash=%x, want=%x", protected, got, wantCached)
				}
			}
		})
	}
}

func TestExtCodeHashUsesContractRuntimeFastPathAfterCommit(t *testing.T) {
	tvm := newTestEVMWithConfig(t, TVMConfig{ProtectLegacyStorageReads: true})
	contract := tcommon.Address{0: 0x41, 20: 0x43}
	eoa := tcommon.Address{0: 0x41, 20: 0x44}
	code := []byte{byte(JUMPDEST), byte(STOP)}
	wantHash := tcommon.Keccak256(code)

	tvm.StateDB.CreateAccount(contract, 2)
	tvm.StateDB.SetCode(contract, code)
	tvm.StateDB.SetContract(contract, &contractpb.SmartContract{
		OriginAddress:   eoa.Bytes(),
		ContractAddress: contract.Bytes(),
		CodeHash:        wantHash.Bytes(),
		Version:         1,
	})
	if _, err := tvm.StateDB.Commit(); err != nil {
		t.Fatal(err)
	}

	// Steady-state contract with persisted CodeHash returns exact hash without
	// materializing full SmartContract metadata.
	if got := tvm.extCodeHash(contract); got != wantHash {
		t.Fatalf("extCodeHash(contract) = %x, want %x", got, wantHash)
	}
	// Missing / EOA address returns emptyCodeHash.
	if got := tvm.extCodeHash(eoa); got != emptyCodeHash {
		t.Fatalf("extCodeHash(eoa) = %x, want %x", got, emptyCodeHash)
	}

	// Corrupt ContractMetadata row must poison StateDB.Error() (fail-closed parity).
	corrupt := tcommon.Address{0: 0x41, 20: 0x45}
	tvm.StateDB.CreateAccount(corrupt, 2)
	if err := tvm.StateDB.SetAccountKV(corrupt, kvdomains.ContractMetadata, []byte("meta"), []byte{0xff, 0xfe}); err != nil {
		t.Fatal(err)
	}
	if _, err := tvm.StateDB.Commit(); err != nil {
		t.Fatal(err)
	}
	_ = tvm.extCodeHash(corrupt)
	if tvm.StateDB.Error() == nil {
		t.Fatal("extCodeHash on corrupt ContractMetadata did not poison StateDB.Error()")
	}
}
