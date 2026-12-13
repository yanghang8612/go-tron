package actuator

import (
	"strings"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// ownerExchAddr is the test owner address (byte 0x41, last byte 0x02).
var ownerExchAddr = makeTestAddr(2)

func makeExchangeCreateTx(owner tcommon.Address, c *contractpb.ExchangeCreateContract) *types.Transaction {
	anyParam, _ := anypb.New(c)
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_ExchangeCreateContract,
					Parameter: anyParam,
				},
			},
		},
	}
	_ = owner
	return types.NewTransactionFromPB(pb)
}

func makeExchangeInjectTx(c *contractpb.ExchangeInjectContract) *types.Transaction {
	anyParam, _ := anypb.New(c)
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_ExchangeInjectContract,
					Parameter: anyParam,
				},
			},
		},
	}
	return types.NewTransactionFromPB(pb)
}

func makeExchangeWithdrawTx(c *contractpb.ExchangeWithdrawContract) *types.Transaction {
	anyParam, _ := anypb.New(c)
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_ExchangeWithdrawContract,
					Parameter: anyParam,
				},
			},
		},
	}
	return types.NewTransactionFromPB(pb)
}

func makeExchangeTransactionTx(c *contractpb.ExchangeTransactionContract) *types.Transaction {
	anyParam, _ := anypb.New(c)
	pb := &corepb.Transaction{
		RawData: &corepb.TransactionRaw{
			Contract: []*corepb.Transaction_Contract{
				{
					Type:      corepb.Transaction_Contract_ExchangeTransactionContract,
					Parameter: anyParam,
				},
			},
		},
	}
	return types.NewTransactionFromPB(pb)
}

// setupExchangeCtx creates a test context with an owner seeded with 3000 TRX + 1,000,000 TRC10.
// 3000 TRX covers the 1024 TRX create fee + up to 1000 TRX token deposit.
func setupExchangeCtx(t testing.TB, tx *types.Transaction) *Context {
	t.Helper()
	statedb := setupStateDB(t)
	seedAccount(statedb, ownerExchAddr, 3_000_000_000)
	statedb.SetTRC10BalanceLegacyAndV2(ownerExchAddr, []byte("1000001"), 1_000_001, 1_000_000)

	ctx := setupContext(t, statedb, tx)
	if err := ctx.State.WriteAssetIssueByName([]byte("1000001"), &contractpb.AssetIssueContract{
		Name: []byte("1000001"),
		Id:   "1000001",
	}); err != nil {
		t.Fatalf("WriteAssetIssueByName: %v", err)
	}
	if err := ctx.State.WriteAssetNameIndex([]byte("1000001"), 1_000_001); err != nil {
		t.Fatalf("WriteAssetNameIndex: %v", err)
	}
	return ctx
}

func TestExchangeCreateBasic(t *testing.T) {
	c := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000, // 1000 TRX
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, c))

	a := &ExchangeCreateActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	result, err := a.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if result.ContractRet != 1 {
		t.Fatalf("ContractRet should be 1")
	}

	// Exchange ID 1 should exist
	ex := ctx.State.ReadExchange(1)
	if ex == nil {
		t.Fatal("exchange not stored")
	}
	if ex.FirstTokenBalance != 1_000_000_000 {
		t.Fatalf("wrong FirstTokenBalance: %d", ex.FirstTokenBalance)
	}
	// latest_exchange_num should be 1 after first ExchangeCreate
	if ctx.DynProps.LatestExchangeNum() != 1 {
		t.Fatalf("expected latest_exchange_num=1, got %d", ctx.DynProps.LatestExchangeNum())
	}
	// Owner should have paid fee (1024 TRX = 1,024,000,000 sun) + first token balance (1000 TRX)
	expectedBalance := int64(3_000_000_000) - 1_000_000_000 - 1_024_000_000
	if ctx.State.GetBalance(ownerExchAddr) != expectedBalance {
		t.Fatalf("unexpected owner TRX balance: %d (expected %d)", ctx.State.GetBalance(ownerExchAddr), expectedBalance)
	}
}

func TestExchangeCreatePreSameTokenNameWritesLegacyAndV2(t *testing.T) {
	c := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("TOKEN"),
		FirstTokenBalance:  100,
		SecondTokenId:      []byte("_"),
		SecondTokenBalance: 1_000_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, c))
	ctx.State.SetTRC10BalanceLegacyAndV2(ownerExchAddr, []byte("TOKEN"), 1_000_001, 1_000_000)
	if err := ctx.State.WriteAssetIssueByName([]byte("TOKEN"), &contractpb.AssetIssueContract{
		Name: []byte("TOKEN"),
		Id:   "1000001",
	}); err != nil {
		t.Fatalf("WriteAssetIssueByName: %v", err)
	}
	if err := ctx.State.WriteAssetNameIndex([]byte("TOKEN"), 1_000_001); err != nil {
		t.Fatalf("WriteAssetNameIndex: %v", err)
	}

	a := &ExchangeCreateActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if _, err := a.Execute(ctx); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	legacy := ctx.State.ReadExchange(1)
	if legacy == nil {
		t.Fatal("legacy exchange not stored")
	}
	if string(legacy.FirstTokenId) != "TOKEN" {
		t.Fatalf("legacy token id: got %q", legacy.FirstTokenId)
	}
	v2 := ctx.State.ReadExchangeV2(1)
	if v2 == nil {
		t.Fatal("exchange-v2 not stored")
	}
	if string(v2.FirstTokenId) != "1000001" {
		t.Fatalf("v2 token id: got %q", v2.FirstTokenId)
	}
}

func TestExchangeCreatePreSameTokenNameNumericNameUsesNameIndex(t *testing.T) {
	c := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("123"),
		FirstTokenBalance:  100,
		SecondTokenId:      []byte("_"),
		SecondTokenBalance: 1_000_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, c))
	ctx.State.SetTRC10Balance(ownerExchAddr, 123, 0)
	ctx.State.SetTRC10BalanceLegacyAndV2(ownerExchAddr, []byte("123"), 1_000_001, 1_000_000)
	if err := ctx.State.WriteAssetIssueByName([]byte("123"), &contractpb.AssetIssueContract{
		Name: []byte("123"),
		Id:   "1000001",
	}); err != nil {
		t.Fatalf("WriteAssetIssueByName: %v", err)
	}
	if err := ctx.State.WriteAssetNameIndex([]byte("123"), 1_000_001); err != nil {
		t.Fatalf("WriteAssetNameIndex: %v", err)
	}

	a := &ExchangeCreateActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if _, err := a.Execute(ctx); err != nil {
		t.Fatalf("Execute: %v", err)
	}

	if got := ctx.State.GetTRC10Balance(ownerExchAddr, 1_000_001); got != 1_000_000-100 {
		t.Fatalf("name-index token balance: got %d want %d", got, 1_000_000-100)
	}
	if got := ctx.State.GetTRC10Balance(ownerExchAddr, 123); got != 0 {
		t.Fatalf("parsed-ID token balance must stay zero, got %d", got)
	}
	legacy := ctx.State.ReadExchange(1)
	if legacy == nil || string(legacy.FirstTokenId) != "123" {
		t.Fatalf("legacy exchange token id: %+v", legacy)
	}
	v2 := ctx.State.ReadExchangeV2(1)
	if v2 == nil || string(v2.FirstTokenId) != "1000001" {
		t.Fatalf("v2 exchange token id: %+v", v2)
	}
}

func TestExchangeTransactionAfterSameTokenNameReadsV2(t *testing.T) {
	c := &contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("1000001"),
		Quant:        1,
		Expected:     1,
	}
	ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
	ctx.DynProps.SetAllowSameTokenName(true)
	if err := ctx.State.WriteExchange(&corepb.Exchange{
		ExchangeId:         1,
		CreatorAddress:     ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("TOKEN"),
		FirstTokenBalance:  1_000,
		SecondTokenId:      []byte("_"),
		SecondTokenBalance: 1_000_000,
	}); err != nil {
		t.Fatalf("WriteExchange: %v", err)
	}
	if err := ctx.State.WriteExchangeV2(&corepb.Exchange{
		ExchangeId:         1,
		CreatorAddress:     ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("1000001"),
		FirstTokenBalance:  1_000,
		SecondTokenId:      []byte("_"),
		SecondTokenBalance: 1_000_000,
	}); err != nil {
		t.Fatalf("WriteExchangeV2: %v", err)
	}

	if err := (&ExchangeTransactionActuator{}).Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestExchangeInjectBasic(t *testing.T) {
	// First create an exchange
	createC := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, createC))
	(&ExchangeCreateActuator{}).Execute(ctx) //nolint

	// Give owner more tokens for injection
	ctx.State.AddBalance(ownerExchAddr, 500_000_000) // +500 TRX
	ctx.State.AddTRC10Balance(ownerExchAddr, 1_000_001, 500_000)

	// Inject 200 TRX
	injectC := &contractpb.ExchangeInjectContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        200_000_000, // 200 TRX
	}
	ctx.Tx = makeExchangeInjectTx(injectC)

	a := &ExchangeInjectActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	_, err := a.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	ex := ctx.State.ReadExchange(1)
	// 1000M + 200M = 1200M TRX in pool
	if ex.FirstTokenBalance != 1_200_000_000 {
		t.Fatalf("wrong FirstTokenBalance after inject: %d", ex.FirstTokenBalance)
	}
	// 500000 * 200M / 1000M = 100000 second token added → 600000
	if ex.SecondTokenBalance != 600_000 {
		t.Fatalf("wrong SecondTokenBalance after inject: %d", ex.SecondTokenBalance)
	}
}

func TestExchangeWithdrawBasic(t *testing.T) {
	// Create exchange with 1000M TRX and 500000 TRC10
	createC := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, createC))
	(&ExchangeCreateActuator{}).Execute(ctx) //nolint

	trxBefore := ctx.State.GetBalance(ownerExchAddr)
	trc10Before := ctx.State.GetTRC10Balance(ownerExchAddr, 1_000_001)

	// Withdraw 200M TRX
	withdrawC := &contractpb.ExchangeWithdrawContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        200_000_000,
	}
	ctx.Tx = makeExchangeWithdrawTx(withdrawC)

	a := &ExchangeWithdrawActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	_, err := a.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	// Owner gets back 200M TRX + proportional TRC10
	// proportional TRC10: 500000 * 200M / 1000M = 100000
	trxAfter := ctx.State.GetBalance(ownerExchAddr)
	trc10After := ctx.State.GetTRC10Balance(ownerExchAddr, 1_000_001)

	if trxAfter != trxBefore+200_000_000 {
		t.Fatalf("TRX after withdraw: got %d, want %d", trxAfter, trxBefore+200_000_000)
	}
	if trc10After != trc10Before+100_000 {
		t.Fatalf("TRC10 after withdraw: got %d, want %d", trc10After, trc10Before+100_000)
	}
	ex := ctx.State.ReadExchange(1)
	if ex.FirstTokenBalance != 800_000_000 || ex.SecondTokenBalance != 400_000 {
		t.Fatalf("exchange state wrong: %+v", ex)
	}
}

func TestExchangeTransactionBasic(t *testing.T) {
	// Create exchange: 1000M TRX / 500000 TRC10
	createC := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, createC))
	(&ExchangeCreateActuator{}).Execute(ctx) //nolint

	// Trader sells 100M TRX into the pool. The expected receive is computed
	// with the Bancor formula (see exchange_processor.go) — the same routine
	// the actuator runs, so any drift is caught here.
	ctx.State.AddBalance(ownerExchAddr, 200_000_000) // extra TRX to sell
	trc10Before := ctx.State.GetTRC10Balance(ownerExchAddr, 1_000_001)
	expectedReceive := newExchangeProcessor(false).exchange(1_000_000_000, 500_000, 100_000_000)

	txC := &contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        100_000_000,
		Expected:     1, // slippage tolerance (any nonzero payout is fine here)
	}
	ctx.Tx = makeExchangeTransactionTx(txC)

	a := &ExchangeTransactionActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	_, err := a.Execute(ctx)
	if err != nil {
		t.Fatalf("Execute: %v", err)
	}

	trc10After := ctx.State.GetTRC10Balance(ownerExchAddr, 1_000_001)
	if trc10After != trc10Before+expectedReceive {
		t.Fatalf("got %d TRC10, want %d (delta=%d)", trc10After, trc10Before+expectedReceive, expectedReceive)
	}

	// Check exchange pool updated.
	ex := ctx.State.ReadExchange(1)
	if ex.FirstTokenBalance != 1_100_000_000 {
		t.Fatalf("wrong FirstTokenBalance: %d", ex.FirstTokenBalance)
	}
	if ex.SecondTokenBalance != 500_000-expectedReceive {
		t.Fatalf("pool buy-side: got %d, want %d", ex.SecondTokenBalance, 500_000-expectedReceive)
	}
}

func TestExchangeProcessorHardenedOverflow(t *testing.T) {
	const maxInt64 = int64(^uint64(0) >> 1)
	if _, err := safeExchange(maxInt64, 1_000_000, 1); err == nil {
		t.Fatal("expected hardened exchange processor to reject balance+quant overflow")
	}
}

func TestExchangeTransactionHardenedRejectsBalanceOverflow(t *testing.T) {
	const maxInt64 = int64(^uint64(0) >> 1)
	c := &contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        1,
		Expected:     1,
	}
	ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
	ctx.DynProps.SetAllowHardenExchangeCalculation(true)
	ctx.DynProps.Set("exchange_balance_limit", maxInt64)
	ctx.State.WriteExchange(&corepb.Exchange{
		ExchangeId:         1,
		CreatorAddress:     ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  maxInt64,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 1_000_000,
	})

	if err := (&ExchangeTransactionActuator{}).Validate(ctx); err == nil {
		t.Fatal("expected hardened exchange transaction to reject balance overflow")
	}
}

func TestExchangeCreateRejectsNonNumericTokenIDAfterSameTokenName(t *testing.T) {
	c := &contractpb.ExchangeCreateContract{
		OwnerAddress:       ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("TOKEN"),
		FirstTokenBalance:  1,
		SecondTokenId:      []byte("_"),
		SecondTokenBalance: 1,
	}
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, c))
	ctx.DynProps.SetAllowSameTokenName(true)

	err := (&ExchangeCreateActuator{}).Validate(ctx)
	if err == nil || !strings.Contains(err.Error(), "not a valid number") {
		t.Fatalf("expected non-numeric token id rejection, got %v", err)
	}
}

func TestExchangeOperationRejectsNonNumericTokenIDAfterSameTokenName(t *testing.T) {
	tests := []struct {
		name     string
		tx       *types.Transaction
		validate func(*Context) error
	}{
		{
			name: "transaction",
			tx: makeExchangeTransactionTx(&contractpb.ExchangeTransactionContract{
				OwnerAddress: ownerExchAddr.Bytes(),
				ExchangeId:   1,
				TokenId:      []byte("TOKEN"),
				Quant:        1,
				Expected:     1,
			}),
			validate: (&ExchangeTransactionActuator{}).Validate,
		},
		{
			name: "inject",
			tx: makeExchangeInjectTx(&contractpb.ExchangeInjectContract{
				OwnerAddress: ownerExchAddr.Bytes(),
				ExchangeId:   1,
				TokenId:      []byte("TOKEN"),
				Quant:        1,
			}),
			validate: (&ExchangeInjectActuator{}).Validate,
		},
		{
			name: "withdraw",
			tx: makeExchangeWithdrawTx(&contractpb.ExchangeWithdrawContract{
				OwnerAddress: ownerExchAddr.Bytes(),
				ExchangeId:   1,
				TokenId:      []byte("TOKEN"),
				Quant:        1,
			}),
			validate: (&ExchangeWithdrawActuator{}).Validate,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := setupExchangeCtx(t, tt.tx)
			ctx.DynProps.SetAllowSameTokenName(true)
			ctx.State.WriteExchangeV2(&corepb.Exchange{
				ExchangeId:         1,
				CreatorAddress:     ownerExchAddr.Bytes(),
				FirstTokenId:       []byte("TOKEN"),
				FirstTokenBalance:  1_000,
				SecondTokenId:      []byte("_"),
				SecondTokenBalance: 1_000,
			})

			err := tt.validate(ctx)
			if err == nil || !strings.Contains(err.Error(), "not a valid number") {
				t.Fatalf("expected non-numeric token id rejection, got %v", err)
			}
		})
	}
}

// TestExchangeTransactionValidatedPlanParityAndFallback verifies EXEC-18:
// Validate -> Execute matches standalone Execute identically across
// (harden x strictMath) modes, and intervening pool mutations invalidate the
// cached quote so Execute recomputes against live state.
func TestExchangeTransactionValidatedPlanParityAndFallback(t *testing.T) {
	for _, harden := range []bool{false, true} {
		for _, strictMath := range []bool{false, true} {
			name := "unhardened"
			if harden {
				name = "hardened"
			}
			if strictMath {
				name += "_strictMath"
			}
			t.Run(name, func(t *testing.T) {
				run := func(withValidate bool) (int64, int64, int64) {
					c := &contractpb.ExchangeTransactionContract{
						OwnerAddress: ownerExchAddr.Bytes(),
						ExchangeId:   1,
						TokenId:      []byte("_"),
						Quant:        100_000_000,
						Expected:     1,
					}
					ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
					ctx.DynProps.SetAllowHardenExchangeCalculation(harden)
					ctx.DynProps.SetAllowStrictMath(strictMath)
					ctx.State.WriteExchange(&corepb.Exchange{
						ExchangeId:         1,
						CreatorAddress:     ownerExchAddr.Bytes(),
						FirstTokenId:       []byte("_"),
						FirstTokenBalance:  1_000_000_000,
						SecondTokenId:      []byte("1000001"),
						SecondTokenBalance: 500_000,
					})
					act := &ExchangeTransactionActuator{}
					if withValidate {
						if err := act.Validate(ctx); err != nil {
							t.Fatalf("Validate failed: %v", err)
						}
					}
					res, err := act.Execute(ctx)
					if err != nil {
						t.Fatalf("Execute failed: %v", err)
					}
					ex := ctx.State.ReadExchange(1)
					return res.ExchangeReceivedAmount, ex.FirstTokenBalance, ex.SecondTokenBalance
				}

				gotR, gotF, gotS := run(true)
				wantR, wantF, wantS := run(false)
				if gotR != wantR || gotF != wantF || gotS != wantS {
					t.Fatalf("Validate+Execute != standalone Execute: got=(%d,%d,%d) want=(%d,%d,%d)",
						gotR, gotF, gotS, wantR, wantF, wantS)
				}
			})
		}
	}

	t.Run("stale_plan_fallback_on_pool_mutation", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.DynProps.SetAllowStrictMath(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		cachedQuote := act.validated.receive

		// Mutate the pool before Execute -> must invalidate cached quote and recompute.
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 1_000_000, // doubled buy-side pool
		})
		res, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute after mutation failed: %v", err)
		}
		if res.ExchangeReceivedAmount <= cachedQuote {
			t.Fatalf("Execute reused stale quote %d instead of recomputing against doubled pool (got %d)",
				cachedQuote, res.ExchangeReceivedAmount)
		}
	})

	t.Run("snapshot_revert_replacement_reserves_equal_journal_mark", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.DynProps.SetAllowStrictMath(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})

		// Advance journal by 1 after taking a snapshot, validate, revert to the
		// snapshot, and perform a replacement exchange write so JournalMark()
		// matches Validate-time exactly while live reserves differ.
		snap := ctx.State.Snapshot()
		ctx.State.CreateAccount(makeTestAddr(0x7e), corepb.AccountType_Normal)
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		jmAtValidate := ctx.State.JournalMark()
		cachedQuote := act.validated.receive

		ctx.State.RevertToSnapshot(snap)
		const replacementBuyReserve = int64(2_000_000)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: replacementBuyReserve,
		})
		if ctx.State.JournalMark() != jmAtValidate {
			t.Fatalf("fixture requires equal JournalMark after revert+replacement write: got %d want %d",
				ctx.State.JournalMark(), jmAtValidate)
		}

		res, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute after revert+replacement failed: %v", err)
		}
		wantQuote, err := exchangeQuote(1_000_000_000, replacementBuyReserve, c.Quant, true, true)
		if err != nil {
			t.Fatal(err)
		}
		if res.ExchangeReceivedAmount != wantQuote || res.ExchangeReceivedAmount <= cachedQuote {
			t.Fatalf("Execute must recompute against replacement reserves: got=%d want=%d (stale=%d)",
				res.ExchangeReceivedAmount, wantQuote, cachedQuote)
		}
		ex := ctx.State.ReadExchange(1)
		if ex.FirstTokenBalance != 1_100_000_000 || ex.SecondTokenBalance != replacementBuyReserve-wantQuote {
			t.Fatalf("persisted reserves corrupted by stale exchange copy: first=%d second=%d want=(1100000000,%d)",
				ex.FirstTokenBalance, ex.SecondTokenBalance, replacementBuyReserve-wantQuote)
		}
	})

	t.Run("fallback_closed_pool", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		balBefore := ctx.State.GetBalance(ownerExchAddr)
		// Close pool before Execute.
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 0,
		})
		if _, err := act.Execute(ctx); err == nil || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("Execute on closed pool must fail, got err=%v", err)
		}
		if ctx.State.GetBalance(ownerExchAddr) != balBefore {
			t.Fatalf("owner balance mutated on closed-pool rejection")
		}
	})

	t.Run("fallback_removed_token", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		balBefore := ctx.State.GetBalance(ownerExchAddr)
		// Rewrite exchange so sell token "_" is no longer in the pool.
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("1000002"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		if _, err := act.Execute(ctx); err == nil || !strings.Contains(err.Error(), "token is not in exchange") {
			t.Fatalf("Execute after token removal must fail, got err=%v", err)
		}
		if ctx.State.GetBalance(ownerExchAddr) != balBefore {
			t.Fatalf("owner balance mutated on removed-token rejection")
		}
	})

	t.Run("fallback_reversed_token_order", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.DynProps.SetAllowStrictMath(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		// Reverse token positions so sell token "_" is now SecondTokenId with new reserves.
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("1000001"),
			FirstTokenBalance:  800_000,
			SecondTokenId:      []byte("_"),
			SecondTokenBalance: 1_000_000_000,
		})
		res, err := act.Execute(ctx)
		if err != nil {
			t.Fatalf("Execute on reversed pool failed: %v", err)
		}
		wantQuote, err := exchangeQuote(1_000_000_000, 800_000, c.Quant, true, true)
		if err != nil {
			t.Fatal(err)
		}
		if res.ExchangeReceivedAmount != wantQuote {
			t.Fatalf("reversed-pool receive=%d, want %d", res.ExchangeReceivedAmount, wantQuote)
		}
		ex := ctx.State.ReadExchange(1)
		if ex.FirstTokenBalance != 800_000-wantQuote || ex.SecondTokenBalance != 1_100_000_000 {
			t.Fatalf("reversed-pool reserves wrong: first=%d second=%d want=(%d,1100000000)",
				ex.FirstTokenBalance, ex.SecondTokenBalance, 800_000-wantQuote)
		}
	})

	t.Run("balance_limit_lowered_between_validate_and_execute", func(t *testing.T) {
		c := &contractpb.ExchangeTransactionContract{
			OwnerAddress: ownerExchAddr.Bytes(),
			ExchangeId:   1,
			TokenId:      []byte("_"),
			Quant:        100_000_000,
			Expected:     1,
		}
		ctx := setupExchangeCtx(t, makeExchangeTransactionTx(c))
		ctx.DynProps.SetAllowHardenExchangeCalculation(true)
		ctx.DynProps.SetAllowStrictMath(true)
		ctx.State.WriteExchange(&corepb.Exchange{
			ExchangeId:         1,
			CreatorAddress:     ownerExchAddr.Bytes(),
			FirstTokenId:       []byte("_"),
			FirstTokenBalance:  1_000_000_000,
			SecondTokenId:      []byte("1000001"),
			SecondTokenBalance: 500_000,
		})
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			t.Fatalf("Validate failed: %v", err)
		}
		balBefore := ctx.State.GetBalance(ownerExchAddr)

		// Lower ExchangeBalanceLimit below post-swap reserve (1_100_000_000) before Execute.
		ctx.DynProps.Set("exchange_balance_limit", int64(1_050_000_000))
		if _, err := act.Execute(ctx); err == nil || !strings.Contains(err.Error(), "token balance must less than") {
			t.Fatalf("Execute must reject when live ExchangeBalanceLimit is lowered, got err=%v", err)
		}
		if ctx.State.GetBalance(ownerExchAddr) != balBefore {
			t.Fatalf("owner balance mutated on balance-limit rejection")
		}
		ex := ctx.State.ReadExchange(1)
		if ex.FirstTokenBalance != 1_000_000_000 || ex.SecondTokenBalance != 500_000 {
			t.Fatalf("exchange reserves mutated on balance-limit rejection: first=%d second=%d",
				ex.FirstTokenBalance, ex.SecondTokenBalance)
		}
	})
}

func BenchmarkExchangeTransactionHardenedEXEC18(b *testing.B) {
	c := &contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr.Bytes(),
		ExchangeId:   1,
		TokenId:      []byte("_"),
		Quant:        100_000_000,
		Expected:     1,
	}
	tx := makeExchangeTransactionTx(c)
	if _, err := tx.DecodedContract(); err != nil {
		b.Fatal(err)
	}
	ctx := setupExchangeCtx(b, tx)
	ctx.DynProps.SetAllowHardenExchangeCalculation(true)
	ctx.DynProps.SetAllowStrictMath(true)
	ctx.State.WriteExchange(&corepb.Exchange{
		ExchangeId:         1,
		CreatorAddress:     ownerExchAddr.Bytes(),
		FirstTokenId:       []byte("_"),
		FirstTokenBalance:  1_000_000_000,
		SecondTokenId:      []byte("1000001"),
		SecondTokenBalance: 500_000,
	})

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := ctx.State.Snapshot()
		act := &ExchangeTransactionActuator{}
		if err := act.Validate(ctx); err != nil {
			b.Fatal(err)
		}
		if _, err := act.Execute(ctx); err != nil {
			b.Fatal(err)
		}
		ctx.State.RevertToSnapshot(snap)
	}
}
