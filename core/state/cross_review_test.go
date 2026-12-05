package state

import (
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// TestCrossReview_SelfDestructPersistsFinalBlockDynamicEnergy verifies codex
// VM #1 / Core #8: when a contract updates its TIP-1327 ContractRuntimeState
// AND executes SELFDESTRUCT in the SAME block N, Commit must persist that final
// block's dynamic-energy usage so a later CREATE2 recreation in block N+1 reads
// the updated usage rather than stale pre-block-N state.
func TestCrossReview_SelfDestructPersistsFinalBlockDynamicEnergy(t *testing.T) {
	diskdb := ethrawdb.NewMemoryDatabase()
	sdb := NewDatabase(diskdb)
	addr := tcommon.Address{0x41, 0x99, 0x88, 0x77}

	// Block 1: deploy contract with initial dynamic energy usage 100.
	st1, err := New(tcommon.Hash{}, sdb)
	if err != nil {
		t.Fatal(err)
	}
	st1.CreateAccount(addr, corepb.AccountType_Contract)
	if err := st1.WriteContractState(addr, types.NewContractStateFromPB(&contractpb.ContractState{
		EnergyUsage:  100,
		EnergyFactor: 10_000,
		UpdateCycle:  1,
	})); err != nil {
		t.Fatal(err)
	}
	root1, err := st1.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Block 2: contract updates dynamic energy usage to 555_000 AND self-destructs.
	st2, err := New(root1, sdb)
	if err != nil {
		t.Fatal(err)
	}
	if err := st2.WriteContractState(addr, types.NewContractStateFromPB(&contractpb.ContractState{
		EnergyUsage:  555_000,
		EnergyFactor: 12_000,
		UpdateCycle:  2,
	})); err != nil {
		t.Fatal(err)
	}
	st2.DeleteAccount(addr)
	root2, err := st2.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// Block 3: CREATE2 recreates the contract (bumping accountKVGeneration) and
	// reads ContractRuntimeState — must observe Block 2's 555_000 usage & 12_000 factor!
	st3, err := New(root2, sdb)
	if err != nil {
		t.Fatal(err)
	}
	st3.CreateAccount(addr, corepb.AccountType_Contract)
	cs := st3.ReadContractState(addr)
	if cs == nil {
		t.Fatal("ReadContractState after later-block CREATE2 returned nil")
	}
	if cs.EnergyUsage() != 555_000 || cs.EnergyFactor() != 12_000 || cs.UpdateCycle() != 2 {
		t.Fatalf("ReadContractState = (usage=%d, factor=%d, cycle=%d), want (555000, 12000, 2)",
			cs.EnergyUsage(), cs.EnergyFactor(), cs.UpdateCycle())
	}
}
