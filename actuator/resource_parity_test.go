package actuator

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/crypto"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
)

func TestUnfreezeQueueReadErrorsAndIsolation(t *testing.T) {
	owner := makeTestAddr(1)
	for _, cancel := range []bool{false, true} {
		for _, corruptQueue := range []bool{false, true} {
			ctx := newTestContext(t, corepb.Transaction_Contract_CancelAllUnfreezeV2Contract, &contractpb.CancelAllUnfreezeV2Contract{OwnerAddress: owner[:]}, 0)
			ctx.DynProps.SetUnfreezeDelayDays(14)
			seedAccount(ctx.State, owner, 1)
			ctx.State.AddUnfreezeV2(owner, corepb.ResourceCode_ENERGY, 10, 1)
			domain, key := kvdomains.AccountVotesAux, make([]byte, 4)
			if corruptQueue {
				domain, key = kvdomains.AccountUnfrozenV2Aux, make([]byte, 8)
			}
			if err := ctx.State.SetAccountKV(owner, domain, key, []byte{0xff}); err != nil {
				t.Fatal(err)
			}
			var err error
			if cancel {
				_, err = (&CancelAllUnfreezeV2Actuator{}).Execute(ctx)
			} else {
				ctx.Tx = makeWithdrawExpireUnfreezeTx(1)
				err = (&WithdrawExpireUnfreezeActuator{}).Validate(ctx)
			}
			if (err != nil) != corruptQueue || (ctx.State.Error() != nil) != corruptQueue {
				t.Fatalf("cancel %v corrupt queue %v: %v, state %v", cancel, corruptQueue, err, ctx.State.Error())
			}
		}
	}
}

func TestUnfreezeArithmeticAndNegativeV1(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), makeWithdrawExpireUnfreezeTx(1))
	owner := makeTestAddr(1)
	seedAccount(ctx.State, owner, 0)
	ctx.DynProps.SetUnfreezeDelayDays(14)
	for _, amount := range []int64{math.MaxInt64, math.MaxInt64, 5} {
		ctx.State.AddUnfreezeV2(owner, corepb.ResourceCode_ENERGY, amount, 1)
	}
	a := &WithdrawExpireUnfreezeActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("wrapped sum should be 3: %v", err)
	}
	ctx.State.AddBalance(owner, math.MaxInt64-2)
	if err := a.Validate(ctx); err == nil {
		t.Fatal("final credit overflow accepted")
	}
	ctx.Tx = makeUnfreezeBalanceTx(1, corepb.ResourceCode_ENERGY, nil)
	ctx.State.GetAccount(owner).AddFrozenEnergy(-1, 1)
	if err := (&UnfreezeBalanceActuator{}).Validate(ctx); err == nil {
		t.Fatal("negative V1 stake accepted")
	}
}

func TestDelegationRollbackSameJournalLength(t *testing.T) {
	owner, receiver := makeTestAddr(1), makeTestAddr(2)
	ctx := newTestContext(t, corepb.Transaction_Contract_UnDelegateResourceContract, &contractpb.UnDelegateResourceContract{
		OwnerAddress: owner[:], ReceiverAddress: receiver[:], Resource: corepb.ResourceCode_ENERGY, Balance: 1_000_000,
	}, 0)
	seedAccount(ctx.State, owner, 0)
	seedAccount(ctx.State, receiver, 0)
	ctx.DynProps.SetAllowDelegateResource(true)
	ctx.DynProps.SetUnfreezeDelayDays(14)
	ctx.State.AddDelegatedFrozenV2(owner, corepb.ResourceCode_ENERGY, 3_000_000)
	ctx.State.AddAcquiredDelegatedFrozenV2(receiver, corepb.ResourceCode_ENERGY, 3_000_000)
	put := func(amount int64) {
		if err := ctx.State.WriteDelegatedResourceV2(owner, receiver, false, &rawdb.DelegatedResource{
			From: owner, To: receiver, FrozenBalanceForEnergy: amount, ExpireTimeForEnergy: 99,
		}); err != nil {
			t.Fatal(err)
		}
	}
	snap := ctx.State.Snapshot()
	put(1_000_000)
	a := &UnDelegateResourceActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	mark := ctx.State.JournalMark()
	ctx.State.RevertToSnapshot(snap)
	put(3_000_000)
	if ctx.State.JournalMark() != mark {
		t.Fatal("fixture did not recreate journal length")
	}
	if _, err := a.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	row := ctx.State.ReadDelegatedResourceV2(owner, receiver, false)
	if row == nil || row.FrozenBalanceForEnergy != 2_000_000 || row.ExpireTimeForEnergy != 0 {
		t.Fatalf("live unlocked row: %+v", row)
	}
	put(2_000_000)
	ctx.Tx = newTestContext(t, corepb.Transaction_Contract_DelegateResourceContract, &contractpb.DelegateResourceContract{
		OwnerAddress: owner[:], ReceiverAddress: receiver[:], Resource: corepb.ResourceCode_ENERGY, Balance: 1_000_000,
	}, 0).Tx
	if _, err := (&DelegateResourceActuator{}).Execute(ctx); err != nil {
		t.Fatal(err)
	}
	row = ctx.State.ReadDelegatedResourceV2(owner, receiver, false)
	if row.ExpireTimeForEnergy != 0 || row.FrozenBalanceForEnergy != 3_000_000 {
		t.Fatalf("updated row: %+v", row)
	}
}

func TestRewardSnapshotPresenceAndPropagation(t *testing.T) {
	owner := makeTestAddr(1)
	for _, present := range []bool{false, true} {
		ctx := setupContext(t, setupStateDB(t), nil)
		seedAccount(ctx.State, owner, 1)
		ctx.DynProps.SetChangeDelegation(true)
		ctx.DynProps.SetCurrentCycleNumber(0)
		if present {
			if err := ctx.State.WriteCycleAccountVote(0, owner[:], nil); err != nil {
				t.Fatal(err)
			}
		}
		if err := withdrawReward(ctx.DB, ctx.State, ctx.DynProps, owner); err != nil {
			t.Fatal(err)
		}
		if got := ctx.State.ReadBeginCycle(owner[:]); (got == 0) != present {
			t.Fatalf("present %v, begin %d", present, got)
		}
	}
	for _, tc := range []struct {
		a  Actuator
		tx *types.Transaction
	}{
		{&VoteWitnessActuator{}, makeVoteTx(1, nil)},
		{&WithdrawBalanceActuator{}, makeWithdrawBalanceTx(1)},
		{&UnfreezeBalanceActuator{}, makeUnfreezeBalanceTx(1, corepb.ResourceCode_ENERGY, nil)},
		{&UnfreezeBalanceV2Actuator{}, makeUnfreezeV2Tx(1, 1, corepb.ResourceCode_ENERGY)},
	} {
		ctx := setupContext(t, setupStateDB(t), tc.tx)
		seedAccount(ctx.State, owner, 1)
		ctx.DynProps.SetChangeDelegation(true)
		if err := ctx.State.SetAccountKV(owner, kvdomains.AccountVotesAux, make([]byte, 4), []byte{0xff}); err != nil {
			t.Fatal(err)
		}
		mark := ctx.State.JournalMark()
		if _, err := tc.a.Execute(ctx); err == nil || ctx.State.Error() == nil || ctx.State.JournalMark() != mark {
			t.Fatalf("%T swallowed reward error or changed state: %v", tc.a, err)
		}
	}
}

func requireEnergyOverflow(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if got := recover(); got == nil {
			t.Error("expected arithmetic overflow")
		} else if _, ok := got.(*common.ArithmeticOverflowError); !ok {
			t.Fatalf("wrong panic %T: %v", got, got)
		}
	}()
	fn()
}

func TestRepositoryEnergyAndFloatRatioArithmetic(t *testing.T) {
	owner := makeTestAddr(1)
	ctx := newEnergyBillCtx(t, owner)
	seedAccount(ctx.State, owner, 100)
	ctx.State.GetAccount(owner).AddFrozenEnergy(params.TRXPrecision, 1000)
	ctx.DynProps.SetAllowNewReward(true)
	ctx.DynProps.SetTotalEnergyCurrentLimit(5000)
	ctx.DynProps.SetTotalEnergyWeight(0)
	if got := availableAccountEnergyForBill(ctx.State, ctx.DynProps, owner, 0); got != 0 {
		t.Fatalf("processor limit %d", got)
	}
	if got := availableAccountEnergyForVM(ctx.State, ctx.DynProps, owner, 0); got != math.MaxInt64 {
		t.Fatalf("repository limit %d", got)
	}
	// First overflow is the frozen-energy plus fee-limit allowance. The
	// smaller fee limit then exercises the independent balance addition.
	for _, fee := range []int64{2_000_000, 100} {
		requireEnergyOverflow(t, func() { accountEnergyLimitWithFloatRatio(ctx, owner, fee, 0) })
	}
	ctx.DynProps.SetAllowHardenResourceCalculation(true)
	requireEnergyOverflow(t, func() { availableAccountEnergyForVM(ctx.State, ctx.DynProps, owner, 0) })
	requireEnergyOverflow(t, func() { mulDivInt64Exact(1, 1, 0, "test") })
}

func TestLegacyEnergyWindowAndMissingOriginReceipt(t *testing.T) {
	owner := makeTestAddr(1)
	ctx := newEnergyBillCtx(t, owner)
	ctx.DynProps.SetLatestBlockHeaderNumber(1)
	ctx.DynProps.SetAllowTvmFreeze(true)
	ctx.DynProps.SetAllowTvmConstantinople(true)
	seedAccount(ctx.State, owner, 10_000)
	ctx.State.GetAccount(owner).AddFrozenEnergy(params.TRXPrecision, 1000)
	ctx.DynProps.SetTotalEnergyWeight(1)
	ctx.DynProps.SetTotalEnergyCurrentLimit(200)
	ctx.State.SetEnergyWindow(owner, 20, false)
	ctx.State.SetEnergyUsage(owner, 100)
	ctx.State.SetLatestConsumeTimeForEnergy(owner, 32)
	contract := makeTestAddr(2)
	ctx.State.SetContract(contract, &contractpb.SmartContract{OriginAddress: makeTestAddr(3).Bytes()})
	result := &Result{ContractRet: 1}
	if _, err := triggerEnergyLimit(ctx, owner, contract, 1_000_000, 0, result); err != nil {
		t.Fatal(err)
	}
	if !result.HasCallerEnergyLeft || result.CallerEnergyLeft != 150 {
		t.Fatalf("caller stake left %d", result.CallerEnergyLeft)
	}
	if err := billCallerSide(ctx, result, owner, 125); err != nil {
		t.Fatal(err)
	}
	if result.EnergyUsed != 125 || result.EnergyFee != 0 {
		t.Fatalf("stake %d fee %d", result.EnergyUsed, result.EnergyFee)
	}
}

func TestVMTriggerRollbackAndFailedPrecharge(t *testing.T) {
	ctx := newNegativeOriginLimitCtx(t, 50, 5)
	caller, addr := common.Address{0x41, 0x10}, common.Address{0x41, 0x30}
	a := &VMActuator{}
	change := func(limit int64) {
		sc := ctx.State.GetContract(addr)
		copy := &contractpb.SmartContract{OriginAddress: sc.OriginAddress, ContractAddress: addr[:], ConsumeUserResourcePercent: 50, OriginEnergyLimit: limit}
		ctx.State.SetContract(addr, copy)
	}
	snap := ctx.State.Snapshot()
	change(99)
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	mark := ctx.State.JournalMark()
	ctx.State.RevertToSnapshot(snap)
	change(-1)
	if ctx.State.JournalMark() != mark {
		t.Fatal("fixture did not recreate journal length")
	}
	if _, err := a.Execute(ctx); err == nil {
		t.Fatal("rollback reused stale contract")
	}
	if ctx.State.GetEnergyUsage(caller) != 0 || ctx.State.JournalMark() != mark {
		t.Fatal("failed Execute left precharge state")
	}
	if err := a.Validate(ctx); err == nil || !strings.Contains(err.Error(), "originEnergyLimit can't be < 0") {
		t.Fatalf("negative origin limit validation: %v", err)
	}
	change(0)
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("stored zero origin limit should default to 10_000_000: %v", err)
	}
}

func TestSmartContractValidationOrderAndRevertOwnership(t *testing.T) {
	owner := makeTestAddr(1)
	ctx := newTestContext(t, corepb.Transaction_Contract_CreateSmartContract, &contractpb.CreateSmartContract{
		OwnerAddress: owner[:], NewContract: &contractpb.SmartContract{OriginAddress: owner[:]},
	}, -1)
	enableVM(ctx)
	seedAccount(ctx.State, owner, 1)
	addr := generateContractAddress(ctx.Tx, owner)
	seedAccount(ctx.State, addr, 0)
	if err := (&VMActuator{}).Validate(ctx); err == nil || !strings.Contains(err.Error(), crypto.AddressToBase58(addr)) {
		t.Fatalf("collision order/format: %v", err)
	}
	ctx = newTestContext(t, corepb.Transaction_Contract_UpdateSettingContract, &contractpb.UpdateSettingContract{OwnerAddress: owner[:], ConsumeUserResourcePercent: 101}, 0)
	seedAccount(ctx.State, owner, 1)
	if err := (&UpdateSettingActuator{}).Validate(ctx); err == nil || !strings.Contains(err.Error(), "percent") {
		t.Fatalf("percent check: %v", err)
	}
	ctx = newTestContext(t, corepb.Transaction_Contract_UpdateEnergyLimitContract, &contractpb.UpdateEnergyLimitContract{OwnerAddress: owner[:]}, 0)
	seedAccount(ctx.State, owner, 1)
	ctx.DynProps.SetLatestBlockHeaderNumber(blockNumForEnergyLimit)
	if err := (&UpdateEnergyLimitActuator{}).Validate(ctx); err == nil || !strings.Contains(err.Error(), "origin_energy_limit") {
		t.Fatalf("origin limit check: %v", err)
	}
	ctx = newTestContext(t, corepb.Transaction_Contract_ClearABIContract, &contractpb.ClearABIContract{OwnerAddress: owner[:]}, 0)
	ctx.DynProps.SetAllowTvmConstantinople(true)
	if err := (&ClearABIActuator{}).Validate(ctx); err == nil || !strings.Contains(err.Error(), "owner account") {
		t.Fatalf("owner check: %v", err)
	}
	message := runtimeMessageFromError(vm.ErrExecutionReverted)
	message[0] = 'X'
	if !bytes.Equal(runtimeMessageFromError(vm.ErrExecutionReverted), []byte("REVERT opcode executed")) {
		t.Fatal("revert message is shared")
	}
}
