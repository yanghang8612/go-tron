package actuator

import (
	"errors"
	"math"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

type TransferActuator struct{}

func (a *TransferActuator) getContract(ctx *Context) (*contractpb.TransferContract, error) {
	return decodedContract[*contractpb.TransferContract](ctx, "TransferContract")
}

func (a *TransferActuator) Validate(ctx *Context) error {
	ctx.transferPlan = transferPlan{}
	tc, err := a.getContract(ctx)
	if err != nil {
		return err
	}
	ownerAddr, err := checkedAddress(tc.OwnerAddress, "ownerAddress")
	if err != nil {
		return err
	}
	toAddr, err := checkedAddress(tc.ToAddress, "toAddress")
	if err != nil {
		return err
	}
	if ownerAddr == toAddr {
		return errors.New("cannot transfer to self")
	}
	if tc.Amount <= 0 {
		return errors.New("transfer amount must be positive")
	}
	if !ctx.State.AccountExists(ownerAddr) {
		return errors.New("owner account does not exist")
	}
	// Validation only needs the typed account-envelope discriminator.
	toType, toExists := ctx.State.GetAccountType(toAddr)
	if ctx.DynProps.ForbidTransferToContract() && toExists {
		if toType == corepb.AccountType_Contract {
			return errors.New("cannot transfer TRX to a smart contract")
		}
	}
	if ctx.DynProps.AllowTvmCompatibleEvm() && toExists && toType == corepb.AccountType_Contract {
		meta, ok := ctx.State.ContractRuntime(toAddr)
		if !ok {
			return errors.New("contract account missing contract metadata")
		}
		if meta.Version == 1 {
			return errors.New("cannot transfer TRX to a version 1 smart contract")
		}
	}
	fee := int64(0)
	if !toExists {
		fee = ctx.DynProps.CreateNewAccountFeeInSystemContract()
	}
	if fee > math.MaxInt64-tc.Amount {
		return errors.New("transfer amount plus fee overflows int64")
	}
	if ctx.State.GetBalance(ownerAddr) < tc.Amount+fee {
		return errors.New("insufficient balance")
	}
	if toExists && ctx.State.GetBalance(toAddr) > math.MaxInt64-tc.Amount {
		return errors.New("recipient balance overflows int64")
	}
	ctx.transferPlan = transferPlan{
		valid:           true,
		state:           ctx.State,
		tx:              ctx.Tx,
		journalMark:     ctx.State.JournalMark(),
		ownerAddr:       ownerAddr,
		toAddr:          toAddr,
		amount:          tc.Amount,
		fee:             fee,
		recipientExists: toExists,
	}
	return nil
}

func (a *TransferActuator) Execute(ctx *Context) (*Result, error) {
	var (
		ownerAddr       common.Address
		toAddr          common.Address
		amount          int64
		fee             int64
		recipientExists bool
	)
	plan := ctx.transferPlan
	ctx.transferPlan = transferPlan{}
	if plan.valid &&
		plan.state == ctx.State &&
		plan.tx == ctx.Tx &&
		plan.journalMark == ctx.State.JournalMark() {
		ownerAddr = plan.ownerAddr
		toAddr = plan.toAddr
		amount = plan.amount
		fee = plan.fee
		recipientExists = plan.recipientExists
	} else {
		tc, err := a.getContract(ctx)
		if err != nil {
			return nil, err
		}
		ownerAddr, err = checkedAddress(tc.OwnerAddress, "ownerAddress")
		if err != nil {
			return nil, err
		}
		toAddr, err = checkedAddress(tc.ToAddress, "toAddress")
		if err != nil {
			return nil, err
		}
		amount = tc.Amount
		recipientExists = ctx.State.AccountExists(toAddr)
		if !recipientExists {
			fee = ctx.DynProps.CreateNewAccountFeeInSystemContract()
		}
		if fee > math.MaxInt64-amount {
			return nil, errors.New("transfer amount plus fee overflows int64")
		}
		if ctx.State.GetBalance(ownerAddr) < amount+fee {
			return nil, errors.New("insufficient balance")
		}
		if recipientExists && ctx.State.GetBalance(toAddr) > math.MaxInt64-amount {
			return nil, errors.New("recipient balance overflows int64")
		}
	}
	if !recipientExists {
		ctx.State.CreateAccountWithTime(toAddr, corepb.AccountType_Normal, ctx.DynProps.LatestBlockHeaderTimestamp())
		if ctx.DynProps.AllowMultiSign() {
			ctx.State.ApplyDefaultAccountPermissions(toAddr, ctx.DynProps)
		}
		// Actuator-level extra fee (proposal #12, default 0). Burned on top
		// of whatever bandwidth processor already charged. java-tron does NOT
		// increment total_create_account_cost here — that counter belongs to
		// the bandwidth-side `create_account_fee` path
		// (`core.consumeBandwidthForCreateNewAccount`).
		if err := burnFee(ctx, ownerAddr, fee); err != nil {
			return nil, err
		}
	}
	if err := ctx.State.SubBalance(ownerAddr, amount); err != nil {
		return nil, err
	}
	ctx.State.AddBalance(toAddr, amount)
	result := ctx.newResult()
	result.Fee = fee
	result.ContractRet = 1
	return result, nil
}
