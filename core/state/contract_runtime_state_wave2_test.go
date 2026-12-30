package state

import (
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// P1-15: ReadContractState must preserve TIP-1327 dynamic-energy ContractState
// across SELFDESTRUCT (DeleteAccount + Commit) and CREATE2 recreation (generation 1).
func TestWave2_ContractRuntimeStateSurvivesSelfDestructCreate2(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := tcommon.Address{0x41, 0xaa, 0xbb}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	cs := types.NewContractStateFromPB(&contractpb.ContractState{
		EnergyUsage:  500_000,
		EnergyFactor: 4_000,
		UpdateCycle:  12,
	})
	if err := sdb.WriteContractState(addr, cs); err != nil {
		t.Fatalf("WriteContractState: %v", err)
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Simulate SELFDESTRUCT in block N.
	sdb.DeleteAccount(addr)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Simulate CREATE2 recreation in block N+1 (bumps accountKVGeneration to 1).
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	if obj := sdb.getStateObject(addr); obj == nil || obj.accountKVGeneration != 1 {
		t.Fatalf("expected recreated generation=1, got %+v", obj)
	}
	got := sdb.ReadContractState(addr)
	if got == nil {
		t.Fatal("ReadContractState returned nil after SELFDESTRUCT+CREATE2")
	}
	if got.EnergyFactor() != 4_000 || got.EnergyUsage() != 500_000 || got.UpdateCycle() != 12 {
		t.Fatalf("preserved ContractState = %+v, want factor=4000 usage=500000 cycle=12", got.Proto())
	}
}
