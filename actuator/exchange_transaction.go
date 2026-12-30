package actuator

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type exchangeTransactionValidation struct {
	ctx                *Context
	state              *state.StateDB
	tx                 *types.Transaction
	contract           *contractpb.ExchangeTransactionContract
	ownerAddr          common.Address
	exchangeID         int64
	firstTokenID       []byte
	secondTokenID      []byte
	firstTokenBalance  int64
	secondTokenBalance int64
	firstIsSell        bool
	receive            int64
	balanceLimit       int64
	allowSameTokenName bool
	allowStrictMath    bool
	harden             bool
}

func (v *exchangeTransactionValidation) matchesCtx(ctx *Context) bool {
	return v.ctx == ctx &&
		ctx != nil &&
		v.state == ctx.State &&
		ctx.State != nil &&
		v.tx != nil &&
		v.tx == ctx.Tx &&
		v.contract != nil &&
		ctx.DynProps != nil &&
		v.balanceLimit == ctx.DynProps.ExchangeBalanceLimit() &&
		v.allowSameTokenName == ctx.DynProps.AllowSameTokenName() &&
		v.allowStrictMath == ctx.DynProps.AllowStrictMath() &&
		v.harden == ctx.DynProps.AllowHardenExchangeCalculation()
}

func (v *exchangeTransactionValidation) matchesExchange(ex *corepb.Exchange) bool {
	return ex != nil &&
		v.exchangeID == ex.ExchangeId &&
		v.firstTokenBalance == ex.FirstTokenBalance &&
		v.secondTokenBalance == ex.SecondTokenBalance &&
		bytes.Equal(v.firstTokenID, ex.FirstTokenId) &&
		bytes.Equal(v.secondTokenID, ex.SecondTokenId)
}

func (v *exchangeTransactionValidation) reset() {
	*v = exchangeTransactionValidation{}
}

// ExchangeTransactionActuator handles ExchangeTransactionContract (type 44).
// It executes a swap using the Bancor connector-weight formula implemented in
// exchangeProcessor, mirroring java-tron's ExchangeTransactionActuator +
// ExchangeProcessor.
type ExchangeTransactionActuator struct {
	validated exchangeTransactionValidation
}

func (a *ExchangeTransactionActuator) getContract(ctx *Context) (*contractpb.ExchangeTransactionContract, error) {
	return decodedContract[*contractpb.ExchangeTransactionContract](ctx, "ExchangeTransactionContract")
}

// Validate checks all preconditions for an ExchangeTransaction swap.
// Mirrors ExchangeTransactionActuator.validate() in java-tron.
func (a *ExchangeTransactionActuator) Validate(ctx *Context) error {
	a.validated.reset()
	if ctx.DynProps != nil {
		if closeLevel := ctx.DynProps.CloseExchange(); closeLevel >= 1 {
			return fmt.Errorf("ExchangeTransactionContract is rejected by exchange close level %d", closeLevel)
		}
	}
	c, err := a.getContract(ctx)
	if err != nil {
		return err
	}
	ownerAddr, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return err
	}
	if !ctx.State.AccountExists(ownerAddr) {
		return errors.New("owner account does not exist")
	}
	if ctx.State.GetBalance(ownerAddr) < 0 {
		return errors.New("insufficient TRX for exchange fee")
	}
	ex := readExchangeForCurrentFork(ctx, c.ExchangeId)
	if ex == nil {
		return errors.New("exchange not found")
	}
	// Token must belong to the exchange (java line 174-176).
	if err := validateExchangeTokenID(ctx, c.TokenId, "token id"); err != nil {
		return err
	}
	firstIsSell := bytes.Equal(ex.FirstTokenId, c.TokenId)
	if !firstIsSell && !bytes.Equal(ex.SecondTokenId, c.TokenId) {
		return errors.New("token is not in exchange")
	}
	// tokenQuant > 0 (java line 178-180).
	if c.Quant <= 0 {
		return errors.New("token quant must greater than zero")
	}
	// tokenExpected > 0 (java line 182-184).
	if c.Expected <= 0 {
		return errors.New("token expected must greater than zero")
	}
	// Exchange must be open (java line 186-189).
	if ex.FirstTokenBalance == 0 || ex.SecondTokenBalance == 0 {
		return errors.New("Token balance in exchange is equal with 0,the exchange has been closed")
	}

	// Work out which side is the sell side and determine balances.
	var sellBalance, buyBalance int64
	if firstIsSell {
		sellBalance = ex.FirstTokenBalance
		buyBalance = ex.SecondTokenBalance
	} else {
		sellBalance = ex.SecondTokenBalance
		buyBalance = ex.FirstTokenBalance
	}

	// Pool balance cap (java line 191-197).
	balanceLimit := ctx.DynProps.ExchangeBalanceLimit()
	allowStrictMath := ctx.DynProps.AllowStrictMath()
	harden := ctx.DynProps.AllowHardenExchangeCalculation()
	newSellBalance, err := exchangeAdd(sellBalance, c.Quant, harden)
	if err != nil {
		return err
	}
	if newSellBalance > balanceLimit {
		return fmt.Errorf("token balance must less than %d", balanceLimit)
	}

	// Owner has the funds to sell (java line 199-207).
	if err := checkTokenBalance(ctx, ownerAddr, c.TokenId, c.Quant); err != nil {
		return err
	}

	// Bancor quote — note this uses a throwaway processor since Validate must
	// not mutate any persisted state (java calls exchangeCapsule.transaction(..)
	// which mutates a local copy that is discarded on return).
	anotherTokenQuant, err := exchangeQuote(sellBalance, buyBalance, c.Quant, allowStrictMath, harden)
	if err != nil {
		return err
	}
	if harden {
		newBuyBalance, err := exchangeSub(buyBalance, anotherTokenQuant, true)
		if err != nil {
			return err
		}
		if newSellBalance < 0 || newBuyBalance < 0 {
			return errNegativeExchangeBalance
		}
	}
	if anotherTokenQuant < c.Expected {
		return errors.New("token required must greater than expected")
	}
	a.validated = exchangeTransactionValidation{
		ctx:                ctx,
		state:              ctx.State,
		tx:                 ctx.Tx,
		contract:           c,
		ownerAddr:          ownerAddr,
		exchangeID:         ex.ExchangeId,
		firstTokenID:       ex.FirstTokenId,
		secondTokenID:      ex.SecondTokenId,
		firstTokenBalance:  ex.FirstTokenBalance,
		secondTokenBalance: ex.SecondTokenBalance,
		firstIsSell:        firstIsSell,
		receive:            anotherTokenQuant,
		balanceLimit:       balanceLimit,
		allowSameTokenName: ctx.DynProps.AllowSameTokenName(),
		allowStrictMath:    allowStrictMath,
		harden:             harden,
	}
	return nil
}

// Execute performs the Bancor swap: sells Quant of TokenId, receives the other token.
func (a *ExchangeTransactionActuator) Execute(ctx *Context) (*Result, error) {
	plan := a.validated
	a.validated.reset()

	var (
		c         *contractpb.ExchangeTransactionContract
		ownerAddr common.Address
		err       error
	)
	ctxMatch := plan.matchesCtx(ctx)
	if ctxMatch {
		c = plan.contract
		ownerAddr = plan.ownerAddr
	} else {
		c, err = a.getContract(ctx)
		if err != nil {
			return nil, err
		}
		ownerAddr, err = checkedAddress(c.OwnerAddress, "ownerAddress")
		if err != nil {
			return nil, err
		}
	}

	if c.Quant <= 0 {
		return nil, errors.New("token quant must greater than zero")
	}
	// Always reload live exchange state so snapshot reverts or replacement
	// writes with equal journal lengths can never consume or overwrite stale reserves.
	ex := readExchangeForCurrentFork(ctx, c.ExchangeId)
	if ex == nil {
		return nil, errors.New("exchange not found")
	}

	harden := ctx.DynProps.AllowHardenExchangeCalculation()
	var (
		buyTokenID  []byte
		firstIsSell bool
		receive     int64
	)
	if ctxMatch && plan.matchesExchange(ex) {
		firstIsSell = plan.firstIsSell
		if firstIsSell {
			buyTokenID = ex.SecondTokenId
		} else {
			buyTokenID = ex.FirstTokenId
		}
		receive = plan.receive
	} else {
		if err := validateExchangeTokenID(ctx, c.TokenId, "token id"); err != nil {
			return nil, err
		}
		firstIsSell = bytes.Equal(ex.FirstTokenId, c.TokenId)
		if !firstIsSell && !bytes.Equal(ex.SecondTokenId, c.TokenId) {
			return nil, errors.New("token is not in exchange")
		}
		if ex.FirstTokenBalance == 0 || ex.SecondTokenBalance == 0 {
			return nil, errors.New("Token balance in exchange is equal with 0,the exchange has been closed")
		}
		var sellBalance, buyBalance int64
		if firstIsSell {
			sellBalance = ex.FirstTokenBalance
			buyBalance = ex.SecondTokenBalance
			buyTokenID = ex.SecondTokenId
		} else {
			sellBalance = ex.SecondTokenBalance
			buyBalance = ex.FirstTokenBalance
			buyTokenID = ex.FirstTokenId
		}
		newSellBalance, err := exchangeAdd(sellBalance, c.Quant, harden)
		if err != nil {
			return nil, err
		}
		balanceLimit := ctx.DynProps.ExchangeBalanceLimit()
		if newSellBalance > balanceLimit {
			return nil, fmt.Errorf("token balance must less than %d", balanceLimit)
		}

		// Fresh processor per execution — supply state is never shared.
		receive, err = exchangeQuote(sellBalance, buyBalance, c.Quant, ctx.DynProps.AllowStrictMath(), harden)
		if err != nil {
			return nil, err
		}
	}

	if firstIsSell {
		if ex.FirstTokenBalance, err = exchangeAdd(ex.FirstTokenBalance, c.Quant, harden); err != nil {
			return nil, err
		}
		if ex.SecondTokenBalance, err = exchangeSub(ex.SecondTokenBalance, receive, harden); err != nil {
			return nil, err
		}
	} else {
		if ex.SecondTokenBalance, err = exchangeAdd(ex.SecondTokenBalance, c.Quant, harden); err != nil {
			return nil, err
		}
		if ex.FirstTokenBalance, err = exchangeSub(ex.FirstTokenBalance, receive, harden); err != nil {
			return nil, err
		}
	}
	if harden && (ex.FirstTokenBalance < 0 || ex.SecondTokenBalance < 0) {
		return nil, errNegativeExchangeBalance
	}
	if receive < c.Expected {
		return nil, errors.New("exchange transaction: receive amount below expected")
	}
	if err := deductToken(ctx, ownerAddr, c.TokenId, c.Quant); err != nil {
		return nil, err
	}
	if err := creditExchangeToken(ctx, ownerAddr, buyTokenID, receive); err != nil {
		return nil, err
	}

	if err := writeExchangeForCurrentFork(ctx, ex); err != nil {
		return nil, err
	}
	return &Result{ExchangeReceivedAmount: receive, ContractRet: 1}, nil
}

// Only exchange TRX credits are allowed to wrap before exchange hardening.
func creditExchangeToken(ctx *Context, owner common.Address, token []byte, amount int64) error {
	if !bytes.Equal(token, []byte("_")) {
		return transferToken(ctx, owner, token, amount)
	}
	balance := ctx.State.GetBalance(owner)
	next, err := exchangeAdd(balance, amount, ctx.DynProps.AllowHardenExchangeCalculation())
	if err != nil {
		return err
	}
	ctx.State.AddBalance(owner, next-balance)
	return ctx.State.Error()
}
