package vm

import (
	"bytes"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestNewTVMAllocatesNewContractSetLazily(t *testing.T) {
	tvm := NewTVM(nil, nil, tcommon.Address{}, 1, 2, tcommon.Address{}, 3, TVMConfig{})
	if tvm.newContracts != nil {
		t.Fatal("NewTVM eagerly allocated the new-contract set")
	}
	addr := tcommon.Address{0x41, 0x22}
	if tvm.isNewContract(addr) {
		t.Fatal("nil new-contract set reported a contract as new")
	}
	if wasNew := tvm.markNewContract(addr); wasNew {
		t.Fatal("first mark reported an existing new contract")
	}
	if tvm.newContracts == nil || !tvm.isNewContract(addr) {
		t.Fatal("first mark did not lazily allocate and record the contract")
	}
	if wasNew := tvm.markNewContract(addr); !wasNew {
		t.Fatal("second mark did not report the existing new contract")
	}
	err := ErrExecutionReverted
	tvm.revertNewContractsOnError(0, &err)
	if tvm.isNewContract(addr) {
		t.Fatal("restoring an unmarked contract left a stale mark")
	}
}

func TestReleaseTVMDetachesResultsAndClearsExecutionState(t *testing.T) {
	first := NewTVM(nil, nil, tcommon.Address{0x41, 1}, 7, 9, tcommon.Address{0x41, 2}, 3, TVMConfig{})
	first.Depth = 5
	first.Nonce = 11
	first.EnergyPenaltyTotal = 12
	first.Logs = []Log{{Data: []byte("stable-log")}}
	first.InternalTransactions = []*corepb.InternalTransaction{{Hash: []byte("stable-internal")}}
	first.newContracts = map[tcommon.Address]bool{{0x41, 3}: true}
	first.internalTxHashStack = append(first.internalTxHashStack, tcommon.Hash{4})

	logs := first.Logs
	internalTransactions := first.InternalTransactions
	ReleaseTVM(first)
	// A duplicate release must be harmless; otherwise one pointer can enter the
	// pool twice and be handed to concurrent executions.
	ReleaseTVM(first)

	second := NewTVM(nil, nil, tcommon.Address{0x41, 5}, 13, 15, tcommon.Address{0x41, 6}, 17, TVMConfig{})
	defer ReleaseTVM(second)
	if second.Depth != 0 || second.Nonce != 0 || second.EnergyPenaltyTotal != 0 || len(second.Logs) != 0 || len(second.InternalTransactions) != 0 {
		t.Fatalf("borrowed TVM retained execution state: depth=%d nonce=%d penalty=%d logs=%d internal=%d",
			second.Depth, second.Nonce, second.EnergyPenaltyTotal, len(second.Logs), len(second.InternalTransactions))
	}
	if second.newContracts != nil || len(second.internalTxHashStack) != 0 {
		t.Fatalf("borrowed TVM retained private scratch: contracts=%d hashStack=%d",
			len(second.newContracts), len(second.internalTxHashStack))
	}
	if second.interpreter == nil || second.interpreter.tvm != second {
		t.Fatal("borrowed interpreter was not rebound to its TVM")
	}
	if !bytes.Equal(logs[0].Data, []byte("stable-log")) {
		t.Fatalf("transferred log changed after release: %q", logs[0].Data)
	}
	if !bytes.Equal(internalTransactions[0].Hash, []byte("stable-internal")) {
		t.Fatalf("transferred internal transaction changed after release: %q", internalTransactions[0].Hash)
	}
}

func TestNewTVMConfig_AllFalseByDefault(t *testing.T) {
	dp := state.NewDynamicProperties()
	cfg := NewTVMConfig(0, dp)
	if cfg.TransferTrc10 || cfg.Constantinople || cfg.Solidity059 || cfg.Istanbul ||
		cfg.Freeze || cfg.ShieldedToken || cfg.Vote || cfg.StakingV2 || cfg.London ||
		cfg.Compatibility || cfg.DynamicEnergy || cfg.EnergyAdjustment || cfg.Shanghai || cfg.Blob || cfg.Cancun ||
		cfg.SelfdestructRestrict || cfg.Prague || cfg.Osaka || cfg.MultiSign || cfg.OptimizedReturnValueOfChainId {
		t.Fatal("expected all VM fork flags false by default")
	}
}

func TestNewTVMConfig_IstanbulEnabled(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowTvmIstanbul(true)
	cfg := NewTVMConfig(0, dp)
	if !cfg.Istanbul {
		t.Fatal("expected Istanbul=true after enabling allow_tvm_istanbul")
	}
	if cfg.Constantinople {
		t.Fatal("Constantinople should remain false")
	}
}

func TestNewTVMConfig_ConstantinopleEnabled(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowTvmConstantinople(true)
	cfg := NewTVMConfig(0, dp)
	if !cfg.Constantinople {
		t.Fatal("expected Constantinople=true")
	}
}

func TestNewTVMConfig_LondonEnabled(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowTvmLondon(true)
	cfg := NewTVMConfig(0, dp)
	if !cfg.London {
		t.Fatal("expected London=true")
	}
}

func TestNewTVMConfig_NilDynProps(t *testing.T) {
	cfg := NewTVMConfig(0, nil)
	if cfg.TransferTrc10 || cfg.Constantinople || cfg.Solidity059 || cfg.Istanbul ||
		cfg.Freeze || cfg.ShieldedToken || cfg.Vote || cfg.StakingV2 || cfg.London ||
		cfg.Compatibility || cfg.DynamicEnergy || cfg.EnergyAdjustment || cfg.Shanghai || cfg.Blob || cfg.Cancun ||
		cfg.SelfdestructRestrict || cfg.Prague || cfg.Osaka || cfg.MultiSign || cfg.OptimizedReturnValueOfChainId {
		t.Fatal("expected all false with nil DynProps")
	}
}

func TestNewTVMConfig_StakingV2FollowsUnfreezeDelay(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowNewResourceModel(true)
	cfg := NewTVMConfig(0, dp)
	if cfg.StakingV2 {
		t.Fatal("StakingV2 TVM gate must stay false until unfreeze_delay_days is set")
	}
	dp.SetUnfreezeDelayDays(14)
	cfg = NewTVMConfig(0, dp)
	if !cfg.StakingV2 {
		t.Fatal("StakingV2 TVM gate should follow supportUnfreezeDelay")
	}
	if !cfg.NewResourceModelPower {
		t.Fatal("NewResourceModelPower should require both new resource model and unfreeze delay")
	}
}

func TestNewTVMConfig_LateForksEnabled(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.SetAllowEnergyAdjustment(true)
	dp.SetAllowTvmShanghai(true)
	dp.SetAllowTvmSelfdestructRestriction(true)
	dp.SetAllowTvmPrague(true)
	dp.SetAllowTvmOsaka(true)
	cfg := NewTVMConfig(0, dp)
	if !cfg.EnergyAdjustment || !cfg.Shanghai || !cfg.SelfdestructRestrict || !cfg.Prague || !cfg.Osaka {
		t.Fatalf("late VM fork flags not reflected: %+v", cfg)
	}
}

func TestSkipInternalTransactionsPreservesNonceCreateAddressAndState(t *testing.T) {
	run := func(skip bool) (nonce uint64, createdAddr tcommon.Address, ret []byte, energyLeft uint64, internalCount int) {
		tvm, sdb, dp := newTestTVMWithDB(t)
		defer ReleaseTVM(tvm)
		caller := tcommon.Address{0x41, 0x10}
		outer := tcommon.Address{0x41, 0x20}
		inner := tcommon.Address{0x41, 0x21}
		sdb.CreateAccount(caller, corepb.AccountType_Normal)
		sdb.CreateAccount(outer, corepb.AccountType_Contract)
		sdb.CreateAccount(inner, corepb.AccountType_Contract)
		sdb.AddBalance(caller, 1_000_000)
		sdb.AddBalance(outer, 1_000_000)

		// Inner contract returns 0x2a.
		innerCode := []byte{
			byte(PUSH1), 0x2a, byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		}
		sdb.SetCode(inner, innerCode)

		// Outer contract:
		// 1) CALL inner (increments Nonce to 1 and records internal call when not skipped)
		// 2) CREATE empty runtime contract (uses Nonce==1 for address, increments Nonce to 2)
		// 3) Return created contract address (32 bytes).
		outerCode := []byte{
			// CALL(gas=50000, addr=inner, value=10, inOff=0, inSize=0, outOff=0, outSize=0)
			byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(PUSH1), 0x00,
			byte(PUSH1), 0x0a,
			byte(PUSH20),
		}
		outerCode = append(outerCode, inner[1:]...)
		outerCode = append(outerCode,
			byte(PUSH2), 0xc3, 0x50,
			byte(CALL), byte(POP),
			// CREATE(value=0, offset=0, size=1) with initcode [STOP] at mem[0]=0x00
			byte(PUSH1), 0x01, byte(PUSH1), 0x00, byte(PUSH1), 0x00, byte(CREATE),
			byte(PUSH1), 0x00, byte(MSTORE),
			byte(PUSH1), 0x20, byte(PUSH1), 0x00, byte(RETURN),
		)
		sdb.SetCode(outer, outerCode)

		cfg := TVMConfig{Constantinople: true, MultiSign: true, SkipInternalTransactions: skip}
		execTVM := NewTVM(sdb, dp, caller, 100, 1_700_000_000_000, tcommon.Address{}, 1, cfg)
		defer ReleaseTVM(execTVM)
		execTVM.SetRootTransactionID(tcommon.Hash{1: 0xaa, 31: 0x55})
		gotRet, left, err := execTVM.Call(caller, outer, nil, 500_000, 0)
		if err != nil {
			t.Fatalf("skip=%v Call failed: %v", skip, err)
		}
		var addr tcommon.Address
		addr[0] = 0x41
		copy(addr[1:], gotRet[12:32])
		if addr == (tcommon.Address{0x41}) {
			t.Fatalf("skip=%v expected non-zero created contract address", skip)
		}
		return execTVM.Nonce, addr, gotRet, left, len(execTVM.InternalTransactions)
	}

	nonceKeep, addrKeep, retKeep, energyKeep, countKeep := run(false)
	nonceSkip, addrSkip, retSkip, energySkip, countSkip := run(true)
	if countKeep == 0 {
		t.Fatal("expected recorded internal transactions when SkipInternalTransactions=false")
	}
	if countSkip != 0 {
		t.Fatalf("expected 0 internal transactions when SkipInternalTransactions=true, got %d", countSkip)
	}
	if nonceSkip != nonceKeep || addrSkip != addrKeep || !bytes.Equal(retSkip, retKeep) || energySkip != energyKeep {
		t.Fatalf("SkipInternalTransactions diverged: keep=(nonce=%d addr=%x energy=%d) skip=(nonce=%d addr=%x energy=%d)",
			nonceKeep, addrKeep, energyKeep, nonceSkip, addrSkip, energySkip)
	}
}
