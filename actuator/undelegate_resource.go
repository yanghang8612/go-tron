package actuator

import (
	"errors"

	"github.com/tronprotocol/go-tron/core/delegation"
	"github.com/tronprotocol/go-tron/core/forks"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type UnDelegateResourceActuator struct{}

func (a *UnDelegateResourceActuator) getContract(ctx *Context) (*contractpb.UnDelegateResourceContract, error) {
	return decodedContract[*contractpb.UnDelegateResourceContract](ctx, "UnDelegateResourceContract")
}

func (a *UnDelegateResourceActuator) Validate(ctx *Context) error {
	if !forks.IsActive(forks.AllowDelegateResource, ctx.BlockNumber, ctx.DynProps) {
		return errors.New("resource delegation not yet enabled")
	}
	if !ctx.DynProps.SupportUnfreezeDelay() {
		return errors.New("staking v2 not yet enabled")
	}
	c, err := a.getContract(ctx)
	if err != nil {
		return err
	}
	ownerAddr, err := checkedAddress(c.OwnerAddress, "address")
	if err != nil {
		return err
	}
	receiverAddr, err := checkedAddress(c.ReceiverAddress, "receiverAddress")
	if err != nil {
		return err
	}
	if !ctx.State.AccountExists(ownerAddr) {
		return errors.New("owner account does not exist")
	}
	if ownerAddr == receiverAddr {
		return errors.New("receiverAddress must not be the same as ownerAddress")
	}
	if c.Balance <= 0 {
		return errors.New("undelegate balance must be positive")
	}
	unlockResource, unlockPrev, unlockPrevExists, unlockPrevLoaded := ctx.State.ReadDelegatedResourceV2WithPrev(ownerAddr, receiverAddr, false)
	lockResource, lockPrev, lockPrevExists, lockPrevLoaded := ctx.State.ReadDelegatedResourceV2WithPrev(ownerAddr, receiverAddr, true)
	if unlockResource == nil && lockResource == nil {
		return errors.New("no delegation record found")
	}
	switch c.Resource {
	case corepb.ResourceCode_BANDWIDTH:
		delegateBalance := int64(0)
		if unlockResource != nil {
			delegateBalance += unlockResource.FrozenBalanceForBandwidth
		}
		if lockResource != nil && lockResource.ExpireTimeForBandwidth < ctx.PrevBlockTime {
			delegateBalance += lockResource.FrozenBalanceForBandwidth
		}
		if delegateBalance < c.Balance {
			return errors.New("insufficient delegated bandwidth balance")
		}
	case corepb.ResourceCode_ENERGY:
		delegateBalance := int64(0)
		if unlockResource != nil {
			delegateBalance += unlockResource.FrozenBalanceForEnergy
		}
		if lockResource != nil && lockResource.ExpireTimeForEnergy < ctx.PrevBlockTime {
			delegateBalance += lockResource.FrozenBalanceForEnergy
		}
		if delegateBalance < c.Balance {
			return errors.New("insufficient delegated energy balance")
		}
	default:
		return errors.New("invalid resource type")
	}
	ctx.delegationPlan = delegationPlan{
		valid:              true,
		tx:                 ctx.Tx,
		state:              ctx.State,
		journalMark:        ctx.State.JournalMark(),
		ownerAddr:          ownerAddr,
		receiverAddr:       receiverAddr,
		unlockedLoaded:     true,
		unlocked:           unlockResource,
		unlockedPrev:       unlockPrev,
		unlockedPrevExists: unlockPrevExists,
		unlockedPrevLoaded: unlockPrevLoaded,
		lockedLoaded:       true,
		locked:             lockResource,
		lockedPrev:         lockPrev,
		lockedPrevExists:   lockPrevExists,
		lockedPrevLoaded:   lockPrevLoaded,
	}
	return nil
}

func (a *UnDelegateResourceActuator) Execute(ctx *Context) (*Result, error) {
	c, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}
	ownerAddr, err := checkedAddress(c.OwnerAddress, "address")
	if err != nil {
		return nil, err
	}
	receiverAddr, err := checkedAddress(c.ReceiverAddress, "receiverAddress")
	if err != nil {
		return nil, err
	}

	var pre delegationPlan
	if p := ctx.delegationPlan; p.valid &&
		p.tx == ctx.Tx &&
		p.state == ctx.State &&
		p.ownerAddr == ownerAddr &&
		p.receiverAddr == receiverAddr &&
		p.journalMark == ctx.State.JournalMark() {
		pre = p
	}
	ctx.delegationPlan = delegationPlan{}

	// Mirrors java-tron UnDelegateResourceActuator.execute:
	// Before mutating balances, recover the receiver's current usage and
	// compute the portion of it attributable to the undelegated amount.
	// That transferUsage is deducted from the receiver and folded into the
	// owner's usage so neither party gets a free ride.
	resourceTime := ctx.ResourceTime()
	// tvmForm=false: this is the actuator path → java UnDelegateResourceActuator's
	// grouped (ub/TRX)*(limit/weight) unDelegateMaxUsage form.
	transferUsage, recvRawWindow, recvOptimized := delegation.TransferUsageFromReceiver(ctx.State, ctx.DynProps, receiverAddr, c.Resource, c.Balance, resourceTime, false)

	// Return to owner's frozen balance
	ctx.State.AddFreezeV2(ownerAddr, c.Resource, c.Balance)
	// Reduce outgoing delegation on owner
	ctx.State.SubDelegatedFrozenV2(ownerAddr, c.Resource, c.Balance)
	// Reduce incoming delegation on receiver
	ctx.State.SubAcquiredDelegatedFrozenV2(receiverAddr, c.Resource, c.Balance)

	// java gates the owner-side unDelegateIncrease on
	// `Objects.nonNull(receiverCapsule) && transferUsage > 0` — when the receiver
	// transferred no usage (it never spent the delegated resource, the proportional
	// share rounds to 0, the suicide/recreate guard fired, or the receiver account
	// is gone) the owner's usage/window/latest_consume_time are left untouched.
	// transferUsage is already 0 when the receiver account was nil, so the
	// receiver-nonNull half of java's guard is subsumed by transferUsage > 0.
	if transferUsage > 0 {
		delegation.FoldUsageIntoOwner(ctx.State, ctx.DynProps, ownerAddr, c.Resource, transferUsage, recvRawWindow, recvOptimized, resourceTime)
	}

	// Update delegation record. None of the account/resource updates above touch
	// kvdomains.SystemDelegation, so the Validate-captured V2 rows remain exact.
	unlockRes, unlockPrev, unlockPrevExists, unlockPrevLoaded, lockRes, unlockLoaded, err := ctx.State.UnlockExpiredDelegatedResourceWithPreloaded(
		ownerAddr, receiverAddr, ctx.PrevBlockTime,
		pre.unlocked, pre.unlockedPrev, pre.unlockedPrevExists, pre.unlockedPrevLoaded, pre.unlockedLoaded,
		pre.locked, pre.lockedPrev, pre.lockedPrevExists, pre.lockedPrevLoaded, pre.lockedLoaded,
	)
	if err != nil {
		return nil, err
	}
	dr := unlockRes
	if !unlockLoaded {
		dr, unlockPrev, unlockPrevExists, unlockPrevLoaded = ctx.State.ReadDelegatedResourceV2WithPrev(ownerAddr, receiverAddr, false)
	}
	if dr == nil {
		return nil, errors.New("unlocked delegation record not found")
	}
	if c.Resource == corepb.ResourceCode_BANDWIDTH {
		dr.FrozenBalanceForBandwidth -= c.Balance
	} else {
		dr.FrozenBalanceForEnergy -= c.Balance
	}

	if dr.FrozenBalanceForBandwidth <= 0 && dr.FrozenBalanceForEnergy <= 0 {
		if err := ctx.State.DeleteDelegatedResourceV2WithPrev(ownerAddr, receiverAddr, false, unlockPrev, unlockPrevExists, unlockPrevLoaded); err != nil {
			return nil, err
		}
		if lockRes == nil {
			if err := ctx.State.WriteDrAccountIndexUnDelegate(true, ownerAddr[:], receiverAddr[:]); err != nil {
				return nil, err
			}
		}
	} else if err := ctx.State.WriteDelegatedResourceV2WithPrev(ownerAddr, receiverAddr, false, dr, unlockPrev, unlockPrevExists, unlockPrevLoaded); err != nil {
		return nil, err
	}

	return &Result{Fee: 0, ContractRet: 1}, nil
}
