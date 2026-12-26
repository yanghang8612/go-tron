package actuator

import (
	"errors"

	corepb "github.com/tronprotocol/go-tron/proto/core"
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
	if !ctx.State.AccountExists(ownerAddr) {
		return errors.New("owner account does not exist")
	}
	acc := ctx.State.GetAccount(ownerAddr)
	expired, ok := checkedExpiredUnfreezeV2Amount(acc, ctx.PrevBlockTime)
	if !ok {
		return errors.New("integer overflow")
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
	ctx.State.AddBalance(ownerAddr, withdrawn)
	return &Result{Fee: 0, WithdrawExpireAmount: withdrawn, ContractRet: 1}, nil
}

func checkedExpiredUnfreezeV2Amount(acc interface {
	UnfrozenV2() []*corepb.Account_UnFreezeV2
}, now int64) (int64, bool) {
	var total int64
	for _, u := range acc.UnfrozenV2() {
		if u.UnfreezeExpireTime <= now {
			sum, ok := checkedAddInt64(total, u.UnfreezeAmount)
			if !ok {
				return 0, false
			}
			total = sum
		}
	}
	return total, true
}

func expiredUnfreezeV2Amount(acc interface {
	UnfrozenV2() []*corepb.Account_UnFreezeV2
}, now int64) int64 {
	total, _ := checkedExpiredUnfreezeV2Amount(acc, now)
	return total
}
