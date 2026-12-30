package actuator

import (
	"errors"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/params"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

const withdrawCooldown = 86_400_000 // 24 hours in ms

type WithdrawBalanceActuator struct{}

func (a *WithdrawBalanceActuator) getContract(ctx *Context) (*contractpb.WithdrawBalanceContract, error) {
	return decodedContract[*contractpb.WithdrawBalanceContract](ctx, "WithdrawBalanceContract")
}

func (a *WithdrawBalanceActuator) Validate(ctx *Context) error {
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
	isGuard, err := isGenesisWitnessStrict(ctx, ownerAddr)
	if err != nil {
		return err
	}
	if isGuard {
		return errors.New("guard representative is not allowed to withdraw balance")
	}
	lastWithdraw := ctx.State.GetLatestWithdrawTime(ownerAddr)
	cooldown := int64(withdrawCooldown)
	if ctx.DynProps != nil {
		cooldown = ctx.DynProps.WitnessAllowanceFrozenTime() * withdrawCooldown
	}
	if ctx.PrevBlockTime-lastWithdraw < cooldown {
		return errors.New("withdraw too frequent")
	}
	// Must either have existing allowance OR a pending voter reward to
	// settle. This replaces the old IsWitness-only check so that voters
	// claiming vote rewards (M1.5 new reward path) can also withdraw.
	if ctx.State.GetAllowance(ownerAddr) <= 0 &&
		queryReward(ctx.DB, ctx.State, ctx.DynProps, ownerAddr) <= 0 {
		if err := ctx.State.Error(); err != nil {
			return err
		}
		return errors.New("no allowance to withdraw")
	}
	if _, ok := checkedAddInt64(ctx.State.GetBalance(ownerAddr), ctx.State.GetAllowance(ownerAddr)); !ok {
		return errors.New("integer overflow")
	}
	return nil
}

func isGenesisWitnessStrict(ctx *Context, owner common.Address) (bool, error) {
	if ctx == nil {
		return false, nil
	}
	if ctx.DB != nil {
		ws, present, err := rawdb.ReadGenesisWitnessesStrict(ctx.DB)
		if err != nil {
			return false, err
		}
		if present {
			for _, w := range ws {
				if w.Address == owner {
					return true, nil
				}
			}
			return false, nil
		}
	}
	var g *params.Genesis
	switch ctx.EffectiveGenesisHash() {
	case params.MainnetGenesisHash:
		g = params.DefaultMainnetGenesis()
	case params.NileGenesisHash:
		g = params.DefaultNileGenesis()
	default:
		return false, nil
	}
	for _, w := range g.Witnesses {
		if w.Address == owner {
			return true, nil
		}
	}
	return false, nil
}

func (a *WithdrawBalanceActuator) Execute(ctx *Context) (*Result, error) {
	wc, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}
	ownerAddr, err := checkedAddress(wc.OwnerAddress, "address")
	if err != nil {
		return nil, err
	}

	// Settle any pending voter reward into allowance first (no-op when
	// change_delegation is off — voter rewards only apply on the new path).
	if err := withdrawReward(ctx.DB, ctx.State, ctx.DynProps, ownerAddr); err != nil {
		return nil, err
	}

	allowance := ctx.State.GetAllowance(ownerAddr)
	ctx.State.AddBalance(ownerAddr, allowance)
	ctx.State.SetAllowance(ownerAddr, 0)
	ctx.State.SetLatestWithdrawTime(ownerAddr, ctx.PrevBlockTime)
	return &Result{Fee: 0, WithdrawAmount: allowance, ContractRet: 1}, nil
}
