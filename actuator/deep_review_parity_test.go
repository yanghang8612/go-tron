package actuator

import (
	"strings"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestDeepReview_MarketSellAsset64BitLongValueTruncation(t *testing.T) {
	// EXEC-CRIT-05: Maker order sells 100_000_000 of token 1000001 for 1 SUN TRX.
	// Taker order sells 184_467_440_738 SUN TRX for 1 of token 1000001.
	// Exact quotient = (184_467_440_738 * 100_000_000) / 1 = 2^64 + 90_448_384.
	// Java MarketUtils.multiplyAndDivide truncates via BigInteger.longValue() to
	// +90_448_384 < 100_000_000 (taker < maker), consuming all 184_467_440_738 SUN
	// from taker for fillBuy = 90_448_384 and leaving maker with 9_551_616 remaining.
	const tokenID = int64(1_000_001)
	statedb := setupStateDB(t)
	maker := makeTestAddr(1)
	taker := makeTestAddr(2)
	statedb.CreateAccount(maker, corepb.AccountType_Normal)
	statedb.CreateAccount(taker, corepb.AccountType_Normal)
	statedb.AddBalance(maker, 10_000_000)
	statedb.SetTRC10Balance(maker, tokenID, 100_000_000)
	statedb.AddBalance(taker, 200_000_000_000)
	writeMarketAssetIssue(t, statedb, tokenID)

	makerTx := makeMarketSellTx(1, []byte("1000001"), 100_000_000, []byte("_"), 1)
	makerCtx := setupContext(t, statedb, makerTx)
	makerCtx.DB = ethrawdb.NewMemoryDatabase()
	makerCtx.DynProps.SetAllowMarketTransaction(true)
	makerCtx.DynProps.SetAllowSameTokenName(true)
	makerCtx.DynProps.SetMarketSellFee(0)

	act := &MarketSellAssetActuator{}
	if err := act.Validate(makerCtx); err != nil {
		t.Fatalf("maker validate: %v", err)
	}
	if _, err := act.Execute(makerCtx); err != nil {
		t.Fatalf("maker execute: %v", err)
	}

	takerTx := makeMarketSellTx(2, []byte("_"), 184_467_440_738, []byte("1000001"), 1)
	takerCtx := setupContext(t, statedb, takerTx)
	takerCtx.DB = makerCtx.DB
	takerCtx.DynProps = makerCtx.DynProps
	if err := act.Validate(takerCtx); err != nil {
		t.Fatalf("taker validate: %v", err)
	}
	res, err := act.Execute(takerCtx)
	if err != nil {
		t.Fatalf("taker execute: %v", err)
	}
	if len(res.OrderDetails) != 1 {
		t.Fatalf("OrderDetails count = %d, want 1", len(res.OrderDetails))
	}
	if res.OrderDetails[0].FillBuyQuantity != 90_448_384 || res.OrderDetails[0].FillSellQuantity != 184_467_440_738 {
		t.Fatalf("OrderDetails[0] = (buy=%d, sell=%d), want (90448384, 184467440738)",
			res.OrderDetails[0].FillBuyQuantity, res.OrderDetails[0].FillSellQuantity)
	}
	if got := statedb.GetTRC10Balance(taker, tokenID); got != 90_448_384 {
		t.Fatalf("taker TRC10 = %d, want 90_448_384", got)
	}
	if got := statedb.GetBalance(maker); got != 10_000_000+184_467_440_738 {
		t.Fatalf("maker TRX = %d, want %d", got, 10_000_000+184_467_440_738)
	}
}

func TestDeepReview_FailedPrechargeAndNonVMZeroEnergyPreserveAccountStateRoot(t *testing.T) {
	// EXEC-HIGH-01: Stake 2.0 precharge on origin with uncommitted Allowance
	// must NOT leave dirty journal entries when trigger fails at 0 energy.
	t.Run("failed_zero_energy_trigger_reverts_precharge_journal", func(t *testing.T) {
		statedb := setupStateDB(t)
		origin := makeTestAddr(1)
		caller := makeTestAddr(2)
		contractAddr := makeTestAddr(3)
		statedb.CreateAccount(origin, corepb.AccountType_Normal)
		statedb.AddBalance(origin, 100_000_000)
		statedb.AddFreezeV2(origin, corepb.ResourceCode_ENERGY, 50_000_000)
		statedb.CreateAccount(caller, corepb.AccountType_Normal)
		statedb.AddBalance(caller, 100_000_000)
		statedb.AddFreezeV2(caller, corepb.ResourceCode_ENERGY, 50_000_000)
		statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
		statedb.SetContract(contractAddr, &contractpb.SmartContract{
			OriginAddress:              origin.Bytes(),
			ContractAddress:            contractAddr.Bytes(),
			ConsumeUserResourcePercent: 50,
			OriginEnergyLimit:          100_000,
		})
		statedb.SetCode(contractAddr, []byte{byte(vm.PUSH1), 0x01, byte(vm.STOP)})

		// Compute baseline root after setup, then grant Allowance outside StateDB
		// account-scalar write? Better: take baseline root at mark0, then run a
		// fee_limit=0 trigger (OOE at op 0 -> 0 energy used) from mark1 and assert
		// root from mark1 == baseline root!
		mark0 := statedb.JournalMark()
		baseRoot, err := statedb.JavaAccountStateRoot(common.Hash{}, mark0)
		if err != nil {
			t.Fatal(err)
		}
		statedb.SetAllowance(origin, 777_000)
		// Clear journal mark AFTER Allowance so only the trigger transaction is measured,
		// simulating an SR reward Allowance accumulated before this block/tx!
		mark1 := statedb.JournalMark()

		tsc := &contractpb.TriggerSmartContract{
			OwnerAddress:    caller.Bytes(),
			ContractAddress: contractAddr.Bytes(),
		}
		anyParam, _ := anypb.New(tsc)
		tx := setupTxFromContract(corepb.Transaction_Contract_TriggerSmartContract, anyParam, 0 /* fee_limit = 0 */)
		ctx := setupContext(t, statedb, tx)
		ctx.DynProps.SetUnfreezeDelayDays(14)
		ctx.DynProps.SetTotalEnergyWeight(100)
		ctx.DynProps.SetTotalEnergyCurrentLimit(1_000_000)

		act := &VMActuator{}
		res, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute: %v", err)
		}
		if res.ContractRet == int32(corepb.Transaction_Result_SUCCESS) || res.EnergyUsageTotal != 0 {
			t.Fatalf("expected failed 0-energy trigger, got ret=%d energy=%d", res.ContractRet, res.EnergyUsageTotal)
		}
		if err := PayEnergyBill(ctx, res); err != nil {
			t.Fatalf("PayEnergyBill: %v", err)
		}
		gotRoot, err := statedb.JavaAccountStateRoot(baseRoot, mark1)
		if err != nil {
			t.Fatal(err)
		}
		if gotRoot != baseRoot {
			t.Fatalf("JavaAccountStateRoot mutated by failed 0-energy precharge: got %x, want %x", gotRoot, baseRoot)
		}
	})

	// EXEC-MED-27: Non-VM transaction calling PayEnergyBill under Proposal 103
	// must NOT touch JavaAccountStateRoot.
	t.Run("non_vm_zero_energy_pay_bill_skips_mark_put", func(t *testing.T) {
		statedb := setupStateDB(t)
		caller := makeTestAddr(5)
		recipient := makeTestAddr(6)
		statedb.CreateAccount(caller, corepb.AccountType_Normal)
		baseRoot, err := statedb.JavaAccountStateRoot(common.Hash{}, statedb.JournalMark())
		if err != nil {
			t.Fatal(err)
		}
		statedb.SetAllowance(caller, 123_000)
		mark := statedb.JournalMark()

		tc := &contractpb.TransferContract{
			OwnerAddress: caller.Bytes(),
			ToAddress:    recipient.Bytes(),
			Amount:       1,
		}
		anyParam, _ := anypb.New(tc)
		tx := setupTxFromContract(corepb.Transaction_Contract_TransferContract, anyParam, 0)
		ctx := setupContext(t, statedb, tx)
		ctx.DynProps.SetUnfreezeDelayDays(14)
		ctx.DynProps.Set("allow_tvm_resource_optimization", 1)

		res := &Result{ContractRet: int32(corepb.Transaction_Result_SUCCESS), EnergyUsageTotal: 0}
		if err := PayEnergyBill(ctx, res); err != nil {
			t.Fatalf("PayEnergyBill: %v", err)
		}
		gotRoot, err := statedb.JavaAccountStateRoot(baseRoot, mark)
		if err != nil {
			t.Fatal(err)
		}
		if gotRoot != baseRoot {
			t.Fatalf("non-VM PayEnergyBill polluted JavaAccountStateRoot: got %x, want %x", gotRoot, baseRoot)
		}
	})
}

func TestDeepReview_ExchangeWithdrawPreHardenBigDecimalAndPreConstantinopleConstantCheck(t *testing.T) {
	// EXEC-HIGH-04: Pre-Proposal-98 (harden=false): (otherBalance=100011, quant=1, thisBalance=20000, anotherQuant=5)
	// exact = 5.00055 -> BigDecimal.divide(4, ROUND_HALF_UP) = 5.0006 -> (5.0006-5)/5 = 0.00012 > 0.0001 -> false!
	if exchangeWithdrawPreciseEnough(100011, 1, 20000, 5, false) {
		t.Fatal("pre-harden (100011, 1, 20000, 5) should fail BigDecimal(4, ROUND_HALF_UP) precision check")
	}

	// EXEC-MED-29: Pre-Constantinople TriggerSmartContract targeting constant ABI method is rejected.
	statedb := setupStateDB(t)
	caller := makeTestAddr(1)
	contractAddr := makeTestAddr(2)
	statedb.CreateAccount(caller, corepb.AccountType_Normal)
	statedb.CreateAccount(contractAddr, corepb.AccountType_Contract)
	abi := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{{
			Name:     "getVal",
			Type:     contractpb.SmartContract_ABI_Entry_Function,
			Constant: true,
		}},
	}
	statedb.SetContract(contractAddr, &contractpb.SmartContract{
		OriginAddress:   caller.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		Abi:             abi,
	})
	statedb.SetCode(contractAddr, []byte{byte(vm.STOP)})
	sigHash := common.Keccak256([]byte("getVal()"))
	sel := sigHash[:4]
	tsc := &contractpb.TriggerSmartContract{
		OwnerAddress:    caller.Bytes(),
		ContractAddress: contractAddr.Bytes(),
		Data:            sel,
	}
	anyParam, _ := anypb.New(tsc)
	tx := setupTxFromContract(corepb.Transaction_Contract_TriggerSmartContract, anyParam, 1_000_000)
	ctx := setupContext(t, statedb, tx)
	ctx.DynProps.SetAllowCreationOfContracts(true)
	ctx.DynProps.SetAllowTvmConstantinople(false)

	act := &VMActuator{}
	if err := act.Validate(ctx); err == nil || !strings.Contains(err.Error(), "cannot call constant method") {
		t.Fatalf("pre-Constantinople constant method Validate = %v, want cannot call constant method", err)
	}
	ctx.DynProps.SetAllowTvmConstantinople(true)
	if err := act.Validate(ctx); err != nil {
		t.Fatalf("post-Constantinople constant method Validate = %v, want nil", err)
	}

	// Verify committed clean contract path (covering View, Pure, Nonpayable, and
	// duplicate-selector first-entry-wins parity across commits without GetContract
	// clone). go-tron intentionally retains inline ContractMetadata.Abi in v1.0
	// (matching 2018-2019 pre-Constantinople java-tron 3.x when blocks #0..#10,794,990
	// were produced and locking MuHash3072 commitments; db-compare normalizes Abi
	// against java-tron 4.x's 2021 AbiStore split fe0a9a9fab).
	caller = makeTestAddr(11)
	committedContract := makeTestAddr(12)
	statedb.CreateAccount(caller, corepb.AccountType_Normal)
	statedb.CreateAccount(committedContract, corepb.AccountType_Contract)
	statedb.AddBalance(caller, 100_000_000)
	committedABI := &contractpb.SmartContract_ABI{
		Entrys: []*contractpb.SmartContract_ABI_Entry{
			{
				Name:            "peekPure",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				StateMutability: contractpb.SmartContract_ABI_Entry_Pure,
				Inputs:          []*contractpb.SmartContract_ABI_Entry_Param{{Type: "uint256"}},
			},
			{
				Name:            "mutateFirst",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				StateMutability: contractpb.SmartContract_ABI_Entry_Nonpayable,
				Inputs:          []*contractpb.SmartContract_ABI_Entry_Param{{Type: "uint256"}},
			},
			{
				Name:            "mutateFirst",
				Type:            contractpb.SmartContract_ABI_Entry_Function,
				Constant:        true,
				StateMutability: contractpb.SmartContract_ABI_Entry_View,
				Inputs:          []*contractpb.SmartContract_ABI_Entry_Param{{Type: "uint256"}},
			},
		},
	}
	statedb.SetContract(committedContract, &contractpb.SmartContract{
		OriginAddress:              caller.Bytes(),
		ContractAddress:            committedContract.Bytes(),
		Abi:                        committedABI,
		ConsumeUserResourcePercent: 100,
		OriginEnergyLimit:          10_000_000,
	})
	statedb.SetCode(committedContract, []byte{byte(vm.STOP)})
	if _, err := statedb.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	makeTriggerCtx := func(sig string) *Context {
		h := common.Keccak256([]byte(sig))
		data := make([]byte, 36)
		copy(data[:4], h[:4])
		p, _ := anypb.New(&contractpb.TriggerSmartContract{
			OwnerAddress:    caller.Bytes(),
			ContractAddress: committedContract.Bytes(),
			Data:            data,
		})
		c := setupContext(t, statedb, setupTxFromContract(corepb.Transaction_Contract_TriggerSmartContract, p, 10_000_000))
		c.DynProps.SetAllowCreationOfContracts(true)
		c.DynProps.SetAllowTvmConstantinople(false)
		return c
	}

	if err := act.Validate(makeTriggerCtx("peekPure(uint256)")); err == nil || !strings.Contains(err.Error(), "cannot call constant method") {
		t.Fatalf("committed Pure method pre-Constantinople Validate = %v, want cannot call constant method", err)
	}
	if err := act.Validate(makeTriggerCtx("mutateFirst(uint256)")); err != nil {
		t.Fatalf("committed duplicate-selector (nonpayable first) pre-Constantinople Validate = %v, want nil", err)
	}
}

func setupTxFromContract(ct corepb.Transaction_Contract_ContractType, param *anypb.Any, feeLimit int64) *types.Transaction {
	return types.NewTransactionFromPB(&corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			FeeLimit: feeLimit,
			Contract: []*corepb.Transaction_Contract{{
				Type:      ct,
				Parameter: param,
			}},
		},
	})
}
