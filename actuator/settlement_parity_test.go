package actuator

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type balanceOperation struct {
	address common.Address
	amount  int64
}

func checkSettlementTrace(t *testing.T, ctx *Context, a Actuator, want ...balanceOperation) *Result {
	t.Helper()
	id := ctx.Tx.Hash().Bytes()
	ctx.State.BeginBalanceTrace(1, nil, 0)
	ctx.State.BeginBalanceTraceTransaction(id, "test")
	result, err := a.Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	ctx.State.EndBalanceTraceTransaction("SUCCESS")
	ops := ctx.State.CopyLastBalanceTraceTransaction(id).GetOperation()
	if len(ops) != len(want) {
		t.Fatalf("operations %v, want %v", ops, want)
	}
	for i, op := range ops {
		if op.OperationIdentifier != int64(i) || !bytes.Equal(op.Address, want[i].address[:]) || op.Amount != want[i].amount {
			t.Fatalf("operation %d = %v, want %v", i, op, want[i])
		}
	}
	ctx.State.ClearBalanceTrace()
	return result
}

func TestTransferAndExchangeBalanceTraces(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), makeTransferTx(1, 2, 100))
	seedAccount(ctx.State, makeTestAddr(1), 1000)
	ctx.DynProps.Set("create_new_account_fee_in_system_contract", 7)
	ctx.DynProps.SetLatestBlockHeaderTimestamp(500)
	checkSettlementTrace(t, ctx, &TransferActuator{}, balanceOperation{makeTestAddr(1), -107},
		balanceOperation{ctx.State.BlackholeAddress(), 7}, balanceOperation{makeTestAddr(2), 100})
	if got := ctx.State.GetAccount(makeTestAddr(2)).CreateTime(); got != ctx.PrevBlockTime {
		t.Fatalf("create time %d", got)
	}

	ctx = exchangeCreateFixture(t, 7)
	checkSettlementTrace(t, ctx, &ExchangeCreateActuator{}, balanceOperation{ownerExchAddr, -107}, balanceOperation{ctx.State.BlackholeAddress(), 7})
	ctx = exchangeCreateFixture(t, -120)
	if err := (&ExchangeCreateActuator{}).Validate(ctx); err != nil {
		t.Fatal(err)
	}
	checkSettlementTrace(t, ctx, &ExchangeCreateActuator{}, balanceOperation{ownerExchAddr, 20})
}

func exchangeCreateFixture(t *testing.T, fee int64) *Context {
	t.Helper()
	ctx := setupExchangeCtx(t, makeExchangeCreateTx(ownerExchAddr, &contractpb.ExchangeCreateContract{
		OwnerAddress: ownerExchAddr[:], FirstTokenId: []byte("_"), FirstTokenBalance: 100,
		SecondTokenId: []byte("1000001"), SecondTokenBalance: 10,
	}))
	ctx.DynProps.SetExchangeCreateFee(fee)
	return ctx
}

func TestExchangeFeeAndHardenedArithmetic(t *testing.T) {
	ctx := exchangeCreateFixture(t, math.MaxInt64)
	act := &ExchangeCreateActuator{}
	if err := act.Validate(ctx); err == nil || !strings.Contains(err.Error(), "fee") {
		t.Fatalf("standalone fee check: %v", err)
	}
	ctx.DynProps.SetExchangeCreateFee(0)
	ctx.DynProps.SetLatestExchangeNum(math.MaxInt64)
	ctx.DynProps.SetAllowHardenExchangeCalculation(true)
	if _, err := act.Execute(ctx); err == nil {
		t.Fatal("hardened ID overflow accepted")
	}
	ctx.DynProps.SetAllowHardenExchangeCalculation(false)
	if res, err := act.Execute(ctx); err != nil || res.ExchangeID != math.MinInt64 {
		t.Fatalf("legacy ID: %+v %v", res, err)
	}
	ctx.State.AddBalance(ownerExchAddr, math.MaxInt64-ctx.State.GetBalance(ownerExchAddr))
	ctx.DynProps.SetAllowHardenExchangeCalculation(true)
	if err := creditExchangeToken(ctx, ownerExchAddr, []byte("_"), 1); err == nil {
		t.Fatal("hardened credit wrapped")
	}
	ctx.DynProps.SetAllowHardenExchangeCalculation(false)
	if err := creditExchangeToken(ctx, ownerExchAddr, []byte("_"), 1); err != nil || ctx.State.GetBalance(ownerExchAddr) != math.MinInt64 {
		t.Fatalf("legacy credit: %v", err)
	}
	for _, tx := range []struct {
		a Actuator
		c *Context
	}{
		{&ExchangeInjectActuator{}, setupExchangeCtx(t, makeExchangeInjectTx(&contractpb.ExchangeInjectContract{OwnerAddress: ownerExchAddr[:]}))},
		{&ExchangeWithdrawActuator{}, setupExchangeCtx(t, makeExchangeWithdrawTx(&contractpb.ExchangeWithdrawContract{OwnerAddress: ownerExchAddr[:]}))},
		{&ExchangeTransactionActuator{}, setupExchangeCtx(t, makeExchangeTransactionTx(&contractpb.ExchangeTransactionContract{OwnerAddress: ownerExchAddr[:]}))},
	} {
		tx.c.State.AddBalance(ownerExchAddr, -tx.c.State.GetBalance(ownerExchAddr)-1)
		if err := tx.a.Validate(tx.c); err == nil || !strings.Contains(err.Error(), "fee") {
			t.Fatalf("%T: %v", tx.a, err)
		}
	}
}

func TestMarketBalanceTraces(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), nil)
	ctx.DynProps.SetAllowSameTokenName(true)
	trx, token := []byte("_"), []byte("1000001")
	for _, b := range []byte{1, 2} {
		seedAccount(ctx.State, makeTestAddr(b), 0)
		ctx.State.SetTRC10Balance(makeTestAddr(b), 1000001, 100)
		ctx.Tx = makeMarketSellTx(b, token, 100, trx, 50)
		if _, err := (&MarketSellAssetActuator{}).Execute(ctx); err != nil {
			t.Fatal(err)
		}
	}
	owner, bh := makeTestAddr(3), ctx.State.BlackholeAddress()
	seedAccount(ctx.State, owner, 1000)
	ctx.DynProps.SetMarketSellFee(7)
	ctx.Tx = makeMarketSellTx(3, trx, 150, token, 300)
	res := checkSettlementTrace(t, ctx, &MarketSellAssetActuator{}, balanceOperation{bh, 7}, balanceOperation{makeTestAddr(1), 50}, balanceOperation{makeTestAddr(2), 50}, balanceOperation{owner, -157})
	ctx.Tx = makeMarketCancelTx(3, res.OrderID)
	ctx.DynProps.SetMarketCancelFee(9)
	checkSettlementTrace(t, ctx, &MarketCancelOrderActuator{}, balanceOperation{bh, 9}, balanceOperation{owner, 41})
	ctx.Tx = makeMarketSellTx(3, trx, 9, token, 1)
	res = checkSettlementTrace(t, ctx, &MarketSellAssetActuator{}, balanceOperation{bh, 7}, balanceOperation{owner, -16})
	ctx.Tx = makeMarketCancelTx(3, res.OrderID)
	checkSettlementTrace(t, ctx, &MarketCancelOrderActuator{}, balanceOperation{bh, 9})
}

func TestMarketZeroNetFillsCreateAssetKey(t *testing.T) {
	// The second fill is (2^32 - 3) * 2^32, whose signed low word is
	// -3 * 2^32. The first fill is +3 * 2^32.
	const r = int64(1 << 32)
	ctx := setupContext(t, setupStateDB(t), nil)
	ctx.DynProps.SetAllowSameTokenName(true)
	trx, token := []byte("_"), []byte("1000001")
	for i, qty := range []int64{3 * r, r} {
		b := byte(i + 1)
		seedAccount(ctx.State, makeTestAddr(b), 0)
		ctx.State.SetTRC10Balance(makeTestAddr(b), 1000001, qty)
		ctx.Tx = makeMarketSellTx(b, token, qty, trx, int64(2-i))
		if _, err := (&MarketSellAssetActuator{}).Execute(ctx); err != nil {
			t.Fatal(err)
		}
	}
	owner := makeTestAddr(3)
	seedAccount(ctx.State, owner, r)
	ctx.Tx = makeMarketSellTx(3, trx, r-1, token, 1)
	res, err := (&MarketSellAssetActuator{}).Execute(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.OrderDetails) != 2 || res.OrderDetails[0].FillBuyQuantity != 3*r || res.OrderDetails[1].FillBuyQuantity != -3*r {
		t.Fatalf("fills: %v", res.OrderDetails)
	}
	if val, ok := ctx.State.GetAccount(owner).Proto().GetAssetV2()[string(token)]; !ok || val != 0 {
		t.Fatalf("zero key = %d, present %v", val, ok)
	}
}

func TestMarketPriceOrderAndBookIntegrity(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), nil)
	token, trx := []byte("1000001"), []byte("_")
	pk := rawdb.PriceKey(6, 12)
	if err := ctx.State.WriteMarketOrderBook(token, trx, pk, &corepb.MarketOrderIdList{Tail: []byte{9}}); err != nil {
		t.Fatal(err)
	}
	for i, buy := range []int64{12, 3, 6, 12} {
		o := &corepb.MarketOrder{OrderId: []byte{byte(i + 1)}, SellTokenId: token, BuyTokenId: trx, SellTokenQuantity: 6, BuyTokenQuantity: buy}
		if err := addOrderToBook(ctx, o); err != nil {
			t.Fatal(err)
		}
		if err := ctx.State.WriteMarketOrder(o.OrderId, o); err != nil {
			t.Fatal(err)
		}
	}
	pl := ctx.State.ReadMarketPriceList(token, trx)
	if len(pl.Prices) != 3 {
		t.Fatal(pl)
	}
	for i, want := range [][2]int64{{2, 1}, {1, 1}, {1, 2}} {
		p := pl.Prices[i]
		if p.SellTokenQuantity != want[0] || p.BuyTokenQuantity != want[1] {
			t.Fatalf("prices %v", pl.Prices)
		}
	}
	if got := ctx.State.ReadMarketOrderBook(token, trx, pk); !bytes.Equal(got.Head, []byte{1}) || !bytes.Equal(got.Tail, []byte{4}) {
		t.Fatal(got)
	}
	if err := ctx.State.WriteMarketOrderBook(token, trx, pk, &corepb.MarketOrderIdList{Head: []byte{1}, Tail: []byte{99}}); err != nil {
		t.Fatal(err)
	}
	if err := addOrderToBook(ctx, ctx.State.ReadMarketOrder([]byte{1})); err == nil {
		t.Fatal("missing tail was ignored")
	}
	broken := ctx.State.ReadMarketOrder([]byte{1})
	broken.Next = []byte{99}
	if err := removeOrderFromBook(ctx.State, broken, pk); err == nil {
		t.Fatal("missing successor was ignored")
	}
}

func TestMarketEmptyBookCleanupAndMissingHead(t *testing.T) {
	for _, broken := range []bool{false, true} {
		ctx := setupContext(t, setupStateDB(t), nil)
		token, trx := []byte("1000001"), []byte("_")
		pk := rawdb.PriceKey(2, 1)
		if err := addOrderToBook(ctx, &corepb.MarketOrder{OrderId: []byte{1}, SellTokenId: token, BuyTokenId: trx, SellTokenQuantity: 2, BuyTokenQuantity: 1}); err != nil {
			t.Fatal(err)
		}
		if !broken {
			if err := ctx.State.WriteMarketOrderBook(token, trx, pk, &corepb.MarketOrderIdList{}); err != nil {
				t.Fatal(err)
			}
		}
		incoming := &corepb.MarketOrder{SellTokenId: trx, BuyTokenId: token, SellTokenQuantity: 1, BuyTokenQuantity: 2, SellTokenQuantityRemain: 1}
		_, _, err := matchOrder(ctx, incoming, makeTestAddr(1), 1, 0)
		if broken {
			if err == nil {
				t.Fatal("missing maker was ignored")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if ctx.State.ReadMarketPairPriceCount(token, trx) != 0 || len(ctx.State.ReadMarketPriceList(token, trx).Prices) != 0 || ctx.State.ReadMarketOrderBook(token, trx, pk) != nil {
			t.Fatal("empty price remains")
		}
	}
}

func TestFeePreflightAndMissingOwner(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), makeTransferTxWithSigs(1, 2, 100, 2))
	fee, err := ConsumeMultiSignFee(ctx)
	if err != nil || fee != ctx.DynProps.MultiSignFee() || ctx.State.AccountExists(makeTestAddr(1)) {
		t.Fatalf("receipt %d err %v", fee, err)
	}
	seedAccount(ctx.State, makeTestAddr(1), 100)
	seedAccount(ctx.State, ctx.State.BlackholeAddress(), math.MaxInt64)
	if err := burnFee(ctx, makeTestAddr(1), 1); err == nil || ctx.State.GetBalance(makeTestAddr(1)) != 100 {
		t.Fatal("blackhole overflow did not preserve owner balance")
	}
	if err := burnFee(ctx, makeTestAddr(1), 101); err != state.ErrInsufficientBalance {
		t.Fatalf("insufficient balance: %v", err)
	}
}

func TestExchangeSignedQuotientAndNegativeReserves(t *testing.T) {
	ctx := setupExchangeCtx(t, makeExchangeInjectTx(&contractpb.ExchangeInjectContract{
		OwnerAddress: ownerExchAddr[:], ExchangeId: 1, TokenId: []byte("_"), Quant: 1,
	}))
	ex := &corepb.Exchange{CreatorAddress: ownerExchAddr[:], ExchangeId: 1, FirstTokenId: []byte("_"), SecondTokenId: []byte("1000001"), FirstTokenBalance: -3, SecondTokenBalance: -5}
	if err := ctx.State.WriteExchange(ex); err != nil {
		t.Fatal(err)
	}
	// BigInteger.divide(-5,-3) truncates toward zero, giving one.
	a := &ExchangeInjectActuator{}
	if err := a.Validate(ctx); err != nil {
		t.Fatal(err)
	}
	res, err := a.Execute(ctx)
	if err != nil || res.ExchangeInjectAnotherAmount != 1 {
		t.Fatalf("signed injection: %+v %v", res, err)
	}
	ctx.DynProps.SetAllowHardenExchangeCalculation(true)
	ctx.Tx = makeExchangeTransactionTx(&contractpb.ExchangeTransactionContract{
		OwnerAddress: ownerExchAddr[:], ExchangeId: 1, TokenId: []byte("_"), Quant: 1, Expected: 1,
	})
	for _, reserves := range [][2]int64{{-100, 1000}, {100, -1000}} {
		ex.FirstTokenBalance, ex.SecondTokenBalance = reserves[0], reserves[1]
		if err := ctx.State.WriteExchange(ex); err != nil {
			t.Fatal(err)
		}
		swap := &ExchangeTransactionActuator{}
		if err := swap.Validate(ctx); err != errNegativeExchangeBalance {
			t.Fatalf("validate %v: %v", reserves, err)
		}
		if _, err := swap.Execute(ctx); err != errNegativeExchangeBalance {
			t.Fatalf("execute %v: %v", reserves, err)
		}
	}
}

func TestMarketReadErrorsPropagate(t *testing.T) {
	ctx := setupContext(t, setupStateDB(t), makeMarketSellTx(1, []byte("_"), 1, []byte("1000001"), 1))
	ctx.DynProps.SetAllowSameTokenName(true)
	seedAccount(ctx.State, makeTestAddr(1), 5)
	sell, buy := []byte("1000001"), []byte("_")
	if err := ctx.State.WriteMarketPriceList(sell, buy, &corepb.MarketPriceList{
		SellTokenId: sell, BuyTokenId: buy, Prices: []*corepb.MarketPrice{{SellTokenQuantity: 1, BuyTokenQuantity: 1}},
	}); err != nil {
		t.Fatal(err)
	}
	var key []byte
	if err := ctx.State.IterateAccountKV(common.SystemAccountAddress, kvdomains.SystemMarket, nil, func(k, v []byte) (bool, error) { key = bytes.Clone(k); return false, nil }); err != nil || len(key) == 0 {
		t.Fatalf("price fixture: %x %v", key, err)
	}
	if err := ctx.State.SystemKVPut(kvdomains.SystemMarket, key, []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	if _, err := (&MarketSellAssetActuator{}).Execute(ctx); err == nil || ctx.State.Error() == nil {
		t.Fatal("corrupt price list treated as absent")
	}
	if ctx.State.GetBalance(makeTestAddr(1)) != 5 {
		t.Fatal("taker debited before failed market read")
	}
}
