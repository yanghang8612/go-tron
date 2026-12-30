package actuator

import (
	"bytes"
	"errors"
	"fmt"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// ExchangeCreateActuator handles ExchangeCreateContract (type 41).
// Mirrors java-tron's ExchangeCreateActuator.
type ExchangeCreateActuator struct{}

func (a *ExchangeCreateActuator) getContract(ctx *Context) (*contractpb.ExchangeCreateContract, error) {
	return decodedContract[*contractpb.ExchangeCreateContract](ctx, "ExchangeCreateContract")
}

type exchangeDeposit struct {
	id     []byte
	amount int64
}

func exchangeDeposits(c *contractpb.ExchangeCreateContract) [2]exchangeDeposit {
	return [2]exchangeDeposit{{c.FirstTokenId, c.FirstTokenBalance}, {c.SecondTokenId, c.SecondTokenBalance}}
}

// Validate checks all preconditions for an ExchangeCreate transaction.
func (a *ExchangeCreateActuator) Validate(ctx *Context) error {
	if ctx.DynProps != nil {
		if closeLevel := ctx.DynProps.CloseExchange(); closeLevel >= 1 {
			return fmt.Errorf("ExchangeCreateContract is rejected by exchange close level %d", closeLevel)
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
	fee := ctx.DynProps.ExchangeCreateFee()
	balance := ctx.State.GetBalance(ownerAddr)
	if balance < fee {
		return errors.New("insufficient TRX for exchange create fee")
	}
	// Cannot pair a token with itself (java line 188-190).
	if bytes.Equal(c.FirstTokenId, c.SecondTokenId) {
		return errors.New("cannot exchange same tokens")
	}
	if err := validateExchangeTokenID(ctx, c.FirstTokenId, "first token id"); err != nil {
		return err
	}
	if err := validateExchangeTokenID(ctx, c.SecondTokenId, "second token id"); err != nil {
		return err
	}
	if c.FirstTokenBalance <= 0 || c.SecondTokenBalance <= 0 {
		return errors.New("token balance must greater than zero")
	}
	// Per-token balance cap (java 196-199).
	balanceLimit := ctx.DynProps.ExchangeBalanceLimit()
	if c.FirstTokenBalance > balanceLimit || c.SecondTokenBalance > balanceLimit {
		return fmt.Errorf("token balance must less than %d", balanceLimit)
	}

	for _, token := range exchangeDeposits(c) {
		if bytes.Equal(token.id, []byte("_")) {
			needed, err := exchangeAdd(token.amount, fee, ctx.DynProps.AllowHardenExchangeCalculation())
			if err != nil {
				return err
			}
			if balance < needed {
				return errors.New("insufficient TRX for fee and token deposit")
			}
		} else if err := checkTokenBalance(ctx, ownerAddr, token.id, token.amount); err != nil {
			return err
		}
	}
	return nil
}

// Execute creates the exchange and deducts tokens + fee from owner.
func (a *ExchangeCreateActuator) Execute(ctx *Context) (*Result, error) {
	c, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}
	ownerAddr, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return nil, err
	}
	fee := ctx.DynProps.ExchangeCreateFee()

	harden := ctx.DynProps.AllowHardenExchangeCalculation()
	balance := ctx.State.GetBalance(ownerAddr)
	next, err := exchangeSub(balance, fee, harden)
	if err != nil {
		return nil, err
	}
	exchangeID, err := exchangeAdd(ctx.DynProps.LatestExchangeNum(), 1, harden)
	if err != nil {
		return nil, err
	}
	for _, token := range exchangeDeposits(c) {
		if bytes.Equal(token.id, []byte("_")) {
			next, err = exchangeSub(next, token.amount, harden)
		} else {
			err = deductToken(ctx, ownerAddr, token.id, token.amount)
		}
		if err != nil {
			return nil, err
		}
	}
	if err := settleOwnerBalance(ctx, ownerAddr, next-balance, fee); err != nil {
		return nil, err
	}

	ex := &corepb.Exchange{
		ExchangeId:         exchangeID,
		CreatorAddress:     c.OwnerAddress,
		CreateTime:         ctx.HeadBlockTimestamp(),
		FirstTokenId:       c.FirstTokenId,
		FirstTokenBalance:  c.FirstTokenBalance,
		SecondTokenId:      c.SecondTokenId,
		SecondTokenBalance: c.SecondTokenBalance,
	}
	if err := writeExchangeForCurrentFork(ctx, ex); err != nil {
		return nil, err
	}
	ctx.DynProps.SetLatestExchangeNum(exchangeID)
	return &Result{Fee: fee, ExchangeID: exchangeID, ContractRet: 1}, nil
}

func validateExchangeTokenID(ctx *Context, tokenID []byte, field string) error {
	if !ctx.DynProps.AllowSameTokenName() || bytes.Equal(tokenID, []byte("_")) {
		return nil
	}
	if !isNumericBytes(tokenID) {
		return fmt.Errorf("%s is not a valid number", field)
	}
	return nil
}
