package actuator

import (
	"errors"

	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type WithdrawExpireUnfreezeActuator struct{}

func (a *WithdrawExpireUnfreezeActuator) getContract(ctx *Context) (*contractpb.WithdrawExpireUnfreezeContract, error) {
	return decodedContract[*contractpb.WithdrawExpireUnfreezeContract](ctx, "WithdrawExpireUnfreezeContract")
}

func (a *WithdrawExpireUnfreezeActuator) Validate(ctx *Context) error {
	if !ctx.DynProps.SupportUnfreezeDelay() {
		return errors.New("staking v2 not yet enabled")
	}
	wc, err := a.getContract(ctx)
	if err != nil {
		return err
	}
	ownerAddr, err := checkedAddress(wc.OwnerAddress, "address")
	if err != nil {
		return err
	}
	exists := ctx.State.AccountExists(ownerAddr)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	if !exists {
		return errors.New("owner account does not exist")
	}
	entries := ctx.State.GetUnfrozenV2(ownerAddr)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	// Java's long stream sum wraps. Only the final credit is checked.
	var expired int64
	for _, u := range entries {
		if u.GetUnfreezeExpireTime() <= ctx.PrevBlockTime {
			expired += u.GetUnfreezeAmount()
		}
	}
	if expired <= 0 {
		return errors.New("no unFreeze balance to withdraw ")
	}
	if _, ok := checkedAddInt64(ctx.State.GetBalance(ownerAddr), expired); !ok {
		return errors.New("integer overflow")
	}
	return nil
}

func (a *WithdrawExpireUnfreezeActuator) Execute(ctx *Context) (*Result, error) {
	wc, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}
	ownerAddr, err := checkedAddress(wc.OwnerAddress, "address")
	if err != nil {
		return nil, err
	}
	withdrawn := ctx.State.RemoveExpiredUnfreezeV2(ownerAddr, ctx.PrevBlockTime)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	ctx.State.AddBalance(ownerAddr, withdrawn)
	return &Result{Fee: 0, WithdrawExpireAmount: withdrawn, ContractRet: 1}, nil
}
