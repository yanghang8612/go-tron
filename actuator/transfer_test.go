package actuator

import (
	"math"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"github.com/tronprotocol/go-tron/vm"
	"google.golang.org/protobuf/types/known/anypb"
)

var benchmarkTransferContract *contractpb.TransferContract

func makeTransferTx(from, to byte, amount int64) *types.Transaction {
	fromAddr := makeTestAddr(from)
	toAddr := makeTestAddr(to)
	transfer := &contractpb.TransferContract{
		OwnerAddress: fromAddr.Bytes(),
		ToAddress:    toAddr.Bytes(),
		Amount:       amount,
	}
	anyParam, _ := anypb.New(transfer)
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: anyParam,
				},
			},
		},
	}
	return types.NewTransactionFromPB(pb)
}

func TestTransferValidate_Success(t *testing.T) {
	statedb := setupStateDB(t)
	from := makeTestAddr(1)
	to := makeTestAddr(2)
	seedAccount(statedb, from, 10_000_000)
	seedAccount(statedb, to, 0)

	tx := makeTransferTx(1, 2, 5_000_000)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	if err := act.Validate(ctx); err != nil {
		t.Fatalf("validate should pass: %v", err)
	}
}

func TestTransferActuatorUsesTransactionContractCache(t *testing.T) {
	act := &TransferActuator{}
	firstCtx := &Context{Tx: makeTransferTx(1, 2, 11)}
	first, err := act.getContract(firstCtx)
	if err != nil {
		t.Fatal(err)
	}
	again, err := act.getContract(firstCtx)
	if err != nil {
		t.Fatal(err)
	}
	if again != first {
		t.Fatal("same transaction was decoded twice")
	}

	secondCtx := &Context{Tx: makeTransferTx(1, 2, 22)}
	second, err := act.getContract(secondCtx)
	if err != nil {
		t.Fatal(err)
	}
	if second == first || second.Amount != 22 {
		t.Fatalf("decoded contract did not follow replacement transaction: same=%v amount=%d", second == first, second.Amount)
	}
}

func BenchmarkTransferActuatorContractDecode(b *testing.B) {
	ctx := &Context{Tx: makeTransferTx(1, 2, 11)}
	decode := func() *contractpb.TransferContract {
		contract := ctx.Tx.Contract()
		decoded := new(contractpb.TransferContract)
		if err := contract.Parameter.UnmarshalTo(decoded); err != nil {
			b.Fatal(err)
		}
		return decoded
	}
	b.Run("decode-twice", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchmarkTransferContract = decode()
			benchmarkTransferContract = decode()
		}
	})
	b.Run("transaction-cache", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			benchmarkTransferContract, err = (&TransferActuator{}).getContract(ctx)
			if err != nil {
				b.Fatal(err)
			}
			benchmarkTransferContract, err = (&TransferActuator{}).getContract(ctx)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestTransferValidate_InsufficientBalance(t *testing.T) {
	statedb := setupStateDB(t)
	seedAccount(statedb, makeTestAddr(1), 100)
	seedAccount(statedb, makeTestAddr(2), 0)

	tx := makeTransferTx(1, 2, 5_000_000)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	if err := act.Validate(ctx); err == nil {
		t.Fatal("validate should fail for insufficient balance")
	}
}

func TestTransferValidate_NegativeAmount(t *testing.T) {
	statedb := setupStateDB(t)
	seedAccount(statedb, makeTestAddr(1), 10_000_000)

	tx := makeTransferTx(1, 2, -1)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	if err := act.Validate(ctx); err == nil {
		t.Fatal("validate should reject negative amount")
	}
}

func TestTransferValidate_SelfTransfer(t *testing.T) {
	statedb := setupStateDB(t)
	seedAccount(statedb, makeTestAddr(1), 10_000_000)

	tx := makeTransferTx(1, 1, 100)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	if err := act.Validate(ctx); err == nil {
		t.Fatal("validate should reject self-transfer")
	}
}

func TestTransferExecute_Success(t *testing.T) {
	statedb := setupStateDB(t)
	from := makeTestAddr(1)
	to := makeTestAddr(2)
	seedAccount(statedb, from, 10_000_000)
	seedAccount(statedb, to, 5_000_000)

	tx := makeTransferTx(1, 2, 3_000_000)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	result, err := act.Execute(ctx)
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	if result == nil {
		t.Fatal("result should not be nil")
	}

	if statedb.GetBalance(from) != 7_000_000 {
		t.Fatalf("from balance: expected 7000000, got %d", statedb.GetBalance(from))
	}
	if statedb.GetBalance(to) != 8_000_000 {
		t.Fatalf("to balance: expected 8000000, got %d", statedb.GetBalance(to))
	}
}

func TestTransferExecute_ReusesAndClearsResultSink(t *testing.T) {
	statedb := setupStateDB(t)
	seedAccount(statedb, makeTestAddr(1), 10_000_000)
	seedAccount(statedb, makeTestAddr(2), 5_000_000)

	sink := &Result{
		Fee:                    99,
		EnergyUsageTotal:       88,
		EnergyPenaltyTotal:     87,
		CancelUnfreezeV2Amount: map[string]int64{"BANDWIDTH": 77},
		ContractResult:         []byte{1, 2, 3},
		Logs:                   []vm.Log{{}},
		InternalTransactions:   []*corepb.InternalTransaction{{}},
		ContractResultPresent:  true,
		NetFeeForBandwidth:     true,
		HasCallerEnergyLeft:    true,
		HasOriginEnergyLeft:    true,
		ExchangeReceivedAmount: 66,
	}
	ctx := setupContext(t, statedb, makeTransferTx(1, 2, 3_000_000))
	ctx.ResultSink = sink

	result, err := (&TransferActuator{}).Execute(ctx)
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}
	if result != sink {
		t.Fatal("transfer did not return the block-local result sink")
	}
	want := Result{ContractRet: 1}
	if !reflect.DeepEqual(*result, want) {
		t.Fatalf("result sink retained fields from prior transaction:\n got: %#v\nwant: %#v", *result, want)
	}
}

func TestContextNewResultWithoutSinkReturnsIndependentResults(t *testing.T) {
	ctx := new(Context)
	first := ctx.newResult()
	second := ctx.newResult()
	if first == second {
		t.Fatal("nil-sink results unexpectedly alias")
	}
}

func TestTransferExecute_CreatesRecipient(t *testing.T) {
	statedb := setupStateDB(t)
	from := makeTestAddr(1)
	to := makeTestAddr(3)
	seedAccount(statedb, from, 10_000_000)

	tx := makeTransferTx(1, 3, 1_000_000)
	ctx := setupContext(t, statedb, tx)
	act := &TransferActuator{}

	_, err := act.Execute(ctx)
	if err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	if !statedb.AccountExists(to) {
		t.Fatal("recipient account should have been created")
	}
	if statedb.GetBalance(to) != 1_000_000 {
		t.Fatalf("to balance: expected 1000000, got %d", statedb.GetBalance(to))
	}
}

func TestTransferExecute_CreateAccountFeeBurnedNotCounted(t *testing.T) {
	// java-tron's TransferActuator deducts CreateNewAccountFeeInSystemContract
	// (proposal #12 default 0; here forced to 100k) from owner and routes it
	// to blackhole, but does NOT update total_create_account_cost — that
	// counter is bumped only by BandwidthProcessor's create_account_fee path
	// (mirrored in core.consumeBandwidthForCreateNewAccount).
	statedb := setupStateDB(t)
	from := makeTestAddr(1)
	seedAccount(statedb, from, 10_000_000)
	balanceBefore := statedb.GetBalance(from)

	tx := makeTransferTx(1, 0xAA, 1_000_000)
	ctx := setupContext(t, statedb, tx)
	ctx.DynProps.Set("create_new_account_fee_in_system_contract", int64(100_000))
	act := &TransferActuator{}

	if _, err := act.Execute(ctx); err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	if got := ctx.DynProps.TotalCreateAccountCost(); got != 0 {
		t.Fatalf("TotalCreateAccountCost should remain 0 (counter belongs to bandwidth path): got %d", got)
	}
	wantBalance := balanceBefore - 1_000_000 - 100_000
	if got := statedb.GetBalance(from); got != wantBalance {
		t.Fatalf("owner balance after fee burn: want %d, got %d", wantBalance, got)
	}
}

func TestTransferExecute_NoCounterWhenRecipientExists(t *testing.T) {
	statedb := setupStateDB(t)
	from := makeTestAddr(1)
	to := makeTestAddr(2)
	seedAccount(statedb, from, 10_000_000)
	seedAccount(statedb, to, 0)

	tx := makeTransferTx(1, 2, 1_000_000)
	ctx := setupContext(t, statedb, tx)
	ctx.DynProps.Set("create_new_account_fee_in_system_contract", int64(100_000))
	act := &TransferActuator{}

	if _, err := act.Execute(ctx); err != nil {
		t.Fatalf("execute failed: %v", err)
	}

	if got := ctx.DynProps.TotalCreateAccountCost(); got != 0 {
		t.Fatalf("TotalCreateAccountCost should remain 0: got %d", got)
	}
}

// TestTransferActuatorZeroSizedAndValidatedPlanFallback verifies EXEC-17:
// (a) TransferActuator stays zero-sized (0 heap allocs in CreateActuator),
// (b) canonical Validate -> Execute works for existing & new recipients (with create-account fee),
// (c) standalone Execute without Validate works,
// (d) intervening state mutation or swapped tx invalidates the cached plan cleanly.
func TestTransferActuatorZeroSizedAndValidatedPlanFallback(t *testing.T) {
	if sz := unsafe.Sizeof(TransferActuator{}); sz != 0 {
		t.Fatalf("TransferActuator size = %d bytes, want 0 (must stay zero-sized)", sz)
	}

	t.Run("canonical_validate_execute_existing_and_new", func(t *testing.T) {
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		existing := makeTestAddr(2)
		fresh := makeTestAddr(3)
		seedAccount(statedb, from, 10_000_000)
		seedAccount(statedb, existing, 500_000)

		tx1 := makeTransferTx(1, 2, 1_000_000)
		ctx := setupContext(t, statedb, tx1)
		act, err := CreateActuator(tx1)
		if err != nil {
			t.Fatal(err)
		}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate existing failed: %v", err)
		}
		res, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute existing failed: %v", err)
		}
		if res.Fee != 0 || statedb.GetBalance(from) != 9_000_000 || statedb.GetBalance(existing) != 1_500_000 {
			t.Fatalf("existing transfer result mismatch: fee=%d from=%d to=%d", res.Fee, statedb.GetBalance(from), statedb.GetBalance(existing))
		}

		// New recipient with create-account fee on reused ctx.
		ctx.DynProps.Set("create_new_account_fee_in_system_contract", int64(100_000))
		tx2 := makeTransferTx(1, 3, 2_000_000)
		ctx.Tx = tx2
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate fresh failed: %v", err)
		}
		res2, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute fresh failed: %v", err)
		}
		if res2.Fee != 100_000 || !statedb.AccountExists(fresh) || statedb.GetBalance(fresh) != 2_000_000 || statedb.GetBalance(from) != 6_900_000 {
			t.Fatalf("fresh transfer result mismatch: fee=%d from=%d to=%d", res2.Fee, statedb.GetBalance(from), statedb.GetBalance(fresh))
		}
	})

	t.Run("intervening_state_mutation_invalidates_plan", func(t *testing.T) {
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		to := makeTestAddr(2)
		seedAccount(statedb, from, 5_000_000)
		seedAccount(statedb, to, 0)

		tx := makeTransferTx(1, 2, 4_000_000)
		ctx := setupContext(t, statedb, tx)
		act := &TransferActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		// Mutate sender balance between Validate and Execute -> JournalMark changes!
		if err := statedb.SubBalance(from, 3_000_000); err != nil {
			t.Fatal(err)
		}
		if _, err := act.Execute(ctx); err == nil {
			t.Fatal("Execute must invalidate stale transferPlan after intervening state mutation")
		}
	})

	t.Run("different_tx_invalidates_plan", func(t *testing.T) {
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		to2 := makeTestAddr(2)
		to3 := makeTestAddr(3)
		seedAccount(statedb, from, 10_000_000)
		seedAccount(statedb, to2, 0)
		seedAccount(statedb, to3, 0)

		txA := makeTransferTx(1, 2, 1_000_000)
		txB := makeTransferTx(1, 3, 2_000_000)
		ctx := setupContext(t, statedb, txA)
		act := &TransferActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate txA failed: %v", err)
		}
		// Swap tx before Execute -> must execute txB, not cached txA.
		ctx.Tx = txB
		if _, err := act.Execute(ctx); err != nil {
			t.Fatalf("Execute txB failed: %v", err)
		}
		if statedb.GetBalance(to2) != 0 || statedb.GetBalance(to3) != 2_000_000 {
			t.Fatalf("swapped tx used stale plan: to2=%d to3=%d", statedb.GetBalance(to2), statedb.GetBalance(to3))
		}
	})

	t.Run("coalesced_maxint64_recipient_update_between_validate_and_execute", func(t *testing.T) {
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		to := makeTestAddr(2)
		seedAccount(statedb, from, 10_000_000)
		seedAccount(statedb, to, 1_000)

		// Open a snapshot (matching block/tx execution) and prime a balance journal
		// entry on `to` so a subsequent AddBalance coalesces in-place without
		// advancing StateDB.JournalMark().
		_ = statedb.Snapshot()
		statedb.AddBalance(to, 1)
		tx := makeTransferTx(1, 2, 1_000_000)
		ctx := setupContext(t, statedb, tx)
		act := &TransferActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		jmAfterValidate := statedb.JournalMark()

		// Coalesced balance update pushes recipient to math.MaxInt64 without
		// advancing JournalMark().
		statedb.AddBalance(to, math.MaxInt64-statedb.GetBalance(to))
		if statedb.JournalMark() != jmAfterValidate {
			t.Fatalf("test fixture did not coalesce balance journal entry: before=%d after=%d", jmAfterValidate, statedb.JournalMark())
		}

		if _, err := act.Execute(ctx); err == nil || !strings.Contains(err.Error(), "overflows int64") {
			t.Fatalf("Execute must reject recipient overflow after coalesced MaxInt64 update, got err=%v", err)
		}
		if got := statedb.GetBalance(to); got != math.MaxInt64 {
			t.Fatalf("recipient balance must remain MaxInt64 (not wrap), got %d", got)
		}
		if got := statedb.GetBalance(from); got != 10_000_000 {
			t.Fatalf("sender balance must be unchanged on overflow rejection, got %d", got)
		}
	})

	t.Run("dynprops_fee_mutation_between_validate_and_execute", func(t *testing.T) {
		// Sub-case 1: fee raised from 0 -> 50_000 (still affordable) must charge live 50_000.
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		fresh1 := makeTestAddr(0x41)
		seedAccount(statedb, from, 1_050_000)

		tx1 := makeTransferTx(1, 0x41, 1_000_000)
		ctx1 := setupContext(t, statedb, tx1)
		ctx1.DynProps.Set("create_new_account_fee_in_system_contract", int64(0))
		act := &TransferActuator{}
		if err := act.Validate(ctx1); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		ctx1.DynProps.Set("create_new_account_fee_in_system_contract", int64(50_000))
		res1, err := act.Execute(ctx1)
		if err != nil {
			t.Fatalf("Execute with affordable live fee failed: %v", err)
		}
		if res1.Fee != 50_000 || statedb.GetBalance(from) != 0 || statedb.GetBalance(fresh1) != 1_000_000 {
			t.Fatalf("Execute used stale fee: fee=%d from=%d to=%d", res1.Fee, statedb.GetBalance(from), statedb.GetBalance(fresh1))
		}

		// Sub-case 2: fee raised from 0 -> 100_000 (exceeds remaining balance) must fail cleanly.
		statedb2 := setupStateDB(t)
		fresh2 := makeTestAddr(0x42)
		seedAccount(statedb2, from, 1_050_000)
		tx2 := makeTransferTx(1, 0x42, 1_000_000)
		ctx2 := setupContext(t, statedb2, tx2)
		ctx2.DynProps.Set("create_new_account_fee_in_system_contract", int64(0))
		if err := act.Validate(ctx2); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		ctx2.DynProps.Set("create_new_account_fee_in_system_contract", int64(100_000))
		if _, err := act.Execute(ctx2); err == nil || !strings.Contains(err.Error(), "insufficient balance") {
			t.Fatalf("Execute must reject transfer when live DynProps fee exceeds sender balance, got err=%v", err)
		}
		if statedb2.AccountExists(fresh2) || statedb2.GetBalance(from) != 1_050_000 {
			t.Fatalf("failed Execute must not create account or mutate sender: exists=%v bal=%d", statedb2.AccountExists(fresh2), statedb2.GetBalance(from))
		}
	})

	t.Run("forbid_transfer_to_contract_flip_between_validate_and_execute", func(t *testing.T) {
		statedb := setupStateDB(t)
		from := makeTestAddr(1)
		contractTo := makeTestAddr(0x55)
		seedAccount(statedb, from, 10_000_000)
		statedb.CreateAccount(contractTo, corepb.AccountType_Contract)

		tx := makeTransferTx(1, 0x55, 1_000_000)
		ctx := setupContext(t, statedb, tx)
		ctx.DynProps.Set("forbid_transfer_to_contract", int64(0))
		act := &TransferActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate with forbid_transfer_to_contract=0 failed: %v", err)
		}

		// Flip ForbidTransferToContract to enabled before Execute.
		ctx.DynProps.Set("forbid_transfer_to_contract", int64(1))
		if _, err := act.Execute(ctx); err == nil || !strings.Contains(err.Error(), "cannot transfer TRX to a smart contract") {
			t.Fatalf("Execute must enforce live ForbidTransferToContract flag, got err=%v", err)
		}
		if statedb.GetBalance(from) != 10_000_000 || statedb.GetBalance(contractTo) != 0 {
			t.Fatalf("balances mutated on forbidden contract transfer: from=%d to=%d",
				statedb.GetBalance(from), statedb.GetBalance(contractTo))
		}
	})
}

func BenchmarkTransferValidateExecuteEXEC17(b *testing.B) {
	statedb := setupStateDB(b)
	from := makeTestAddr(1)
	to := makeTestAddr(2)
	seedAccount(statedb, from, 1_000_000_000_000)
	seedAccount(statedb, to, 1_000_000)

	tx := makeTransferTx(1, 2, 1_000)
	// Warm decoded contract cache as block processing does before actuator stage.
	if _, err := tx.DecodedContract(); err != nil {
		b.Fatal(err)
	}
	var sink Result
	ctx := setupContext(b, statedb, tx)
	ctx.ResultSink = &sink

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := statedb.Snapshot()
		act, err := CreateActuator(tx)
		if err != nil {
			b.Fatal(err)
		}
		if err := act.Validate(ctx); err != nil {
			b.Fatal(err)
		}
		if _, err := act.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		statedb.RevertToSnapshot(snap)
	}
}

// Suppress unused import warning for tcommon.
var _ tcommon.Address
