package actuator

import (
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

func TestV483_ProposalForkGatesMainnetAndNile(t *testing.T) {
	v483Proposals := []int64{100, 101, 103, 104}

	// Mainnet: VERSION_4_8_2_4 = 39 rejected; VERSION_4_8_3 = 40 accepted.
	for _, id := range v483Proposals {
		ctx, act := newProposalCreateValidationContext(t, map[int64]int64{id: 1})
		ctx.PrevBlockTime = 1_800_000_000_000
		markProposalForkVersionPassed(t, ctx, 39)
		if err := act.Validate(ctx); err == nil {
			t.Fatalf("mainnet proposal %d accepted at version 39; want VERSION_4_8_3 (40) gate", id)
		}
		markProposalForkVersionPassed(t, ctx, 40)
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("mainnet proposal %d rejected at version 40: %v", id, err)
		}
	}

	// Nile: VERSION_4_8_2_4_PQ1 = 40 (70%) rejected; VERSION_4_8_3_PQ1 = 41 (80%) accepted.
	for _, id := range v483Proposals {
		ctx, act := newProposalCreateValidationContext(t, map[int64]int64{id: 1})
		ctx.GenesisHash = params.NileGenesisHash
		ctx.PrevBlockTime = 1_800_000_000_000
		markProposalForkVersionPassed(t, ctx, 40)
		if err := act.Validate(ctx); err == nil {
			t.Fatalf("nile proposal %d accepted at version 40; want VERSION_4_8_3_PQ1 (41) gate", id)
		}
		markProposalForkVersionPassed(t, ctx, 41)
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("nile proposal %d rejected at version 41: %v", id, err)
		}
	}

	// Verify Version483 helper for Mainnet vs Nile.
	if got := forks.Version483(false); got != 40 {
		t.Fatalf("Version483(mainnet) = %d, want 40", got)
	}
	if got := forks.Version483(true); got != 41 {
		t.Fatalf("Version483(nile) = %d, want 41", got)
	}
}

func TestV483_Proposal101StepwiseCloseExchangeAndLockout(t *testing.T) {
	newCtx := func(paramsMap map[int64]int64, currentClose int64) (*Context, *ProposalCreateActuator) {
		ctx, act := newProposalCreateValidationContext(t, paramsMap)
		ctx.PrevBlockTime = 1_800_000_000_000
		markProposalForkVersionPassed(t, ctx, 36)
		markProposalForkVersionPassed(t, ctx, 40)
		ctx.DynProps.Set("close_exchange", currentClose)
		return ctx, act
	}

	// Valid stepwise transitions: 0->1 and 1->2.
	for _, tc := range []struct {
		cur, next int64
		wantOK    bool
	}{
		{0, 1, true},
		{0, 2, false},
		{0, 0, false},
		{1, 2, true},
		{1, 1, false},
		{1, 0, false},
		{2, 2, false},
		{2, 1, false},
		{2, 3, false},
	} {
		ctx, act := newCtx(map[int64]int64{101: tc.next}, tc.cur)
		err := act.Validate(ctx)
		if tc.wantOK && err != nil {
			t.Fatalf("close_exchange %d->%d rejected: %v", tc.cur, tc.next, err)
		}
		if !tc.wantOK && err == nil {
			t.Fatalf("close_exchange %d->%d accepted; want error", tc.cur, tc.next)
		}
	}

	// Proposals 12 (EXCHANGE_CREATE_FEE) and 98 (ALLOW_HARDEN_EXCHANGE_CALCULATION)
	// are locked out once close_exchange >= 1.
	for _, id := range []int64{12, 98} {
		val := int64(1)
		if id == 12 {
			val = 1_024_000_000
		}
		ctx0, act0 := newCtx(map[int64]int64{id: val}, 0)
		if err := act0.Validate(ctx0); err != nil {
			t.Fatalf("proposal %d should be valid when close_exchange=0: %v", id, err)
		}
		ctx1, act1 := newCtx(map[int64]int64{id: val}, 1)
		if err := act1.Validate(ctx1); err == nil {
			t.Fatalf("proposal %d accepted when close_exchange=1; want rejection", id)
		}
	}
}

func TestV483_CloseExchangeActuatorEnforcement(t *testing.T) {
	// Seed a real exchange while close_exchange == 0.
	createContract := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, createContract))
	createAct := &ExchangeCreateActuator{}
	if err := createAct.Validate(ctx); err != nil {
		t.Fatalf("initial ExchangeCreate Validate: %v", err)
	}
	if _, err := createAct.Execute(ctx); err != nil {
		t.Fatalf("initial ExchangeCreate Execute: %v", err)
	}

	// Phase 1 (close_exchange == 1): create/inject/transaction rejected; withdraw STILL allowed.
	ctx.DynProps.Set("close_exchange", 1)

	ctx.Tx = makeExchangeCreateTx(ownerExchAddr, createContract)
	if err := createAct.Validate(ctx); err == nil {
		t.Fatal("ExchangeCreate allowed at close_exchange=1")
	}

	injectAct := &ExchangeInjectActuator{}
	ctx.Tx = makeExchangeInjectTx(&contractpb.ExchangeInjectContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        100_000_000,
	})
	if err := injectAct.Validate(ctx); err == nil {
		t.Fatal("ExchangeInject allowed at close_exchange=1")
	}

	tradeAct := &ExchangeTransactionActuator{}
	ctx.Tx = makeExchangeTransactionTx(&contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        10_000_000,
		Expected:     1,
	})
	if err := tradeAct.Validate(ctx); err == nil {
		t.Fatal("ExchangeTransaction allowed at close_exchange=1")
	}

	withdrawAct := &ExchangeWithdrawActuator{}
	ctx.Tx = makeExchangeWithdrawTx(&contractpb.ExchangeWithdrawContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        100_000_000,
	})
	if err := withdrawAct.Validate(ctx); err != nil {
		t.Fatalf("ExchangeWithdraw should be allowed at close_exchange=1: %v", err)
	}

	// Phase 2 (close_exchange == 2): withdraw is also rejected.
	ctx.DynProps.Set("close_exchange", 2)
	if err := withdrawAct.Validate(ctx); err == nil {
		t.Fatal("ExchangeWithdraw allowed at close_exchange=2")
	}
}

func TestV483_Proposal104EnergyPreChargeAndCalcResetHardened(t *testing.T) {
	// 1. calcResetUsageHardened handles products > MaxInt64 without int64 wrap-around
	// and panics with ArithmeticOverflowError when quotient exceeds maxUsage.
	got := calcResetUsageHardened(
		1_000_000_000_000, 10_000_000_000, // currentUsage * currentSize > MaxInt64
		500_000_000_000, 10_000_000_000, // merged
		100_000_000_000, 10_000_000_000, // orig
		10_000_000_000, 1_000_000_000_000,
	)
	if got != 600_000_000_000 {
		t.Fatalf("calcResetUsageHardened = %d, want 600000000000", got)
	}

	panicked := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()
		calcResetUsageHardened(1000, 100, 100, 100, 100, 100, 100, 500)
	}()
	if !panicked {
		t.Fatal("expected calcResetUsageHardened to panic when quotient > maxUsage")
	}

	// 2. Zero-energy success under Proposal 104 writes back recovered/merged state
	// (TIP-945: do not skip write-back on zero-energy success when AllowTvmResourceOptimization).
	owner := tcommon.Address{0x41, 0x83, 0x04}
	ctx := newEnergyBillCtx(t, owner)
	ctx.DynProps.SetLatestBlockHeaderNumber(blockNumForEnergyLimit)
	ctx.DynProps.SetUnfreezeDelayDays(14)
	ctx.DynProps.SetAllowCancelAllUnfreezeV2(true)
	ctx.DynProps.Set("allow_tvm_resource_optimization", 1)
	ctx.State.CreateAccount(owner, corepb.AccountType_Normal)
	ctx.State.GetAccount(owner).AddFrozenEnergy(int64(10_000)*params.TRXPrecision, ctx.BlockTime+10_000_000)
	ctx.DynProps.SetTotalEnergyWeight(10_000)
	ctx.DynProps.SetTotalEnergyCurrentLimit(50_000)
	ctx.State.SetEnergyUsage(owner, 1_000)
	ctx.State.SetLatestConsumeTimeForEnergy(owner, ctx.HeadSlot-100)

	res := &Result{ContractRet: int32(corepb.Transaction_Result_SUCCESS), EnergyUsageTotal: 0}
	accountEnergyLimitWithFixRatio(ctx, owner, ctx.Tx.FeeLimit(), 0, res)
	if len(res.energyPreCharges) == 0 {
		t.Fatal("expected pre-charge record")
	}
	preMerged := ctx.State.GetEnergyUsage(owner)
	restoreEnergyPreCharges(ctx, res) // zero-energy success restore under TIP-945
	if gotUsage := ctx.State.GetEnergyUsage(owner); gotUsage >= preMerged {
		t.Fatalf("TIP-945 zero-energy success must subtract pre-charge: got=%d preMerged=%d", gotUsage, preMerged)
	}
	if gotTime := ctx.State.GetLatestConsumeTimeForEnergy(owner); gotTime != ctx.HeadSlot {
		t.Fatalf("latestConsumeTimeForEnergy = %d, want %d after TIP-945 restore", gotTime, ctx.HeadSlot)
	}
}
