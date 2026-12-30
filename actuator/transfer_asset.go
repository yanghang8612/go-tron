package actuator

import (
	"bytes"
	"errors"
	"math"
	"strconv"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
)

// TransferAssetActuator handles TRC10 token transfers (contract type 2).
type TransferAssetActuator struct {
	validated transferAssetValidation
}

type resolvedAsset struct {
	TokenID int64
	Asset   *contractpb.AssetIssueContract
}

// Only the decoded contract, addresses and asset identity may be reused.
// refresh reads the mutable fields again before either validation or execution.
type transferAssetValidation struct {
	ctx                *Context
	tx                 *types.Transaction
	state              *state.StateDB
	contract           *contractpb.TransferAssetContract
	from               common.Address
	to                 common.Address
	tokenID            int64
	fromAssetBalance   int64
	toAssetBalance     int64
	recipientExists    bool
	fee                int64
	allowSameTokenName bool
}

func (v *transferAssetValidation) reset() { *v = transferAssetValidation{} }

func (v *transferAssetValidation) matches(ctx *Context) bool {
	return ctx != nil && v.ctx == ctx && v.tx == ctx.Tx && v.state == ctx.State && v.contract != nil && v.allowSameTokenName == ctx.DynProps.AllowSameTokenName()
}

// assetResolverCache carries the immutable asset metadata resolved during
// Validate into Execute. Core creates one actuator per transaction, and no
// TRC10 metadata mutation occurs between those two calls. Matching the wire
// name and fork mode keeps direct/reused test calls safe as well.
type assetResolverCache struct {
	state              *state.StateDB
	assetName          []byte
	allowSameTokenName bool
	resolved           *resolvedAsset
}

func (c *assetResolverCache) reset() {
	*c = assetResolverCache{}
}

func (c *assetResolverCache) resolve(ctx *Context, assetName []byte) (*resolvedAsset, error) {
	allowSameTokenName := ctx.DynProps.AllowSameTokenName()
	if c.resolved != nil && c.state == ctx.State && bytes.Equal(c.assetName, assetName) && c.allowSameTokenName == allowSameTokenName {
		return c.resolved, nil
	}
	resolved, err := resolveAsset(ctx, assetName)
	if err != nil {
		return nil, err
	}
	c.state = ctx.State
	c.assetName = bytes.Clone(assetName)
	c.allowSameTokenName = allowSameTokenName
	c.resolved = resolved
	return resolved, nil
}

// resolveAssetNameOrID accepts the wire-format asset_name field. Before
// AllowSameTokenName, java-tron treats it as the literal asset name and looks
// in AssetIssueStore; after the fork, it treats it as the numeric token ID and
// looks in AssetIssueV2Store. Numeric-looking pre-fork names must therefore
// still resolve through the legacy issuance record.
func resolveAssetNameOrID(ctx *Context, assetName []byte) (int64, error) {
	if !ctx.DynProps.AllowSameTokenName() {
		resolved, err := resolveAsset(ctx, assetName)
		if err != nil {
			return 0, err
		}
		return resolved.TokenID, nil
	}
	return parseAssetID(assetName)
}

func parseAssetID(assetName []byte) (int64, error) {
	if !isNumericBytes(assetName) {
		return 0, errors.New("invalid asset_name: not a numeric ID")
	}
	if id, err := strconv.ParseInt(string(assetName), 10, 64); err == nil {
		return id, nil
	}
	return 0, errors.New("invalid asset_name: not a numeric ID")
}

func resolveAsset(ctx *Context, assetName []byte) (*resolvedAsset, error) {
	if !ctx.DynProps.AllowSameTokenName() {
		asset := ctx.State.ReadAssetIssueByName(assetName)
		if err := ctx.State.Error(); err != nil {
			return nil, err
		}
		if asset == nil {
			return nil, errors.New("invalid asset_name: no legacy asset")
		}
		tokenID, err := strconv.ParseInt(asset.Id, 10, 64)
		if err != nil {
			return nil, errors.New("invalid legacy asset ID")
		}
		return &resolvedAsset{TokenID: tokenID, Asset: asset}, nil
	}
	tokenID, err := parseAssetID(assetName)
	if err != nil {
		return nil, err
	}
	asset := ctx.State.ReadAssetIssue(tokenID)
	if err := ctx.State.Error(); err != nil {
		return nil, err
	}
	if asset == nil {
		return nil, errors.New("token not found")
	}
	return &resolvedAsset{TokenID: tokenID, Asset: asset}, nil
}

func resolveTransferAssetID(ctx *Context, assetName []byte) (int64, error) {
	id, err := resolveAssetNameOrID(ctx, assetName)
	if err != nil {
		return 0, err
	}
	if ctx.DynProps.AllowSameTokenName() && !ctx.State.HasAssetIssue(id) {
		if err := ctx.State.Error(); err != nil {
			return 0, err
		}
		return 0, errors.New("token not found")
	}
	return id, nil
}

func (a *TransferAssetActuator) getContract(ctx *Context) (*contractpb.TransferAssetContract, error) {
	return decodedContract[*contractpb.TransferAssetContract](ctx, "TransferAssetContract")
}

func (a *TransferAssetActuator) Validate(ctx *Context) error {
	a.validated.reset()
	if ctx.State == nil {
		return errors.New("state not available")
	}
	c, err := a.getContract(ctx)
	if err != nil {
		return err
	}
	tokenID, err := resolveTransferAssetID(ctx, c.AssetName)
	if err != nil {
		return err
	}
	if c.Amount <= 0 {
		return errors.New("transfer amount must be positive")
	}
	from, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return err
	}
	to, err := checkedAddress(c.ToAddress, "toAddress")
	if err != nil {
		return err
	}
	if from == to {
		return errors.New("cannot transfer to self")
	}
	plan := transferAssetValidation{ctx: ctx, tx: ctx.Tx, state: ctx.State, contract: c,
		from: from, to: to, tokenID: tokenID, allowSameTokenName: ctx.DynProps.AllowSameTokenName()}
	if err := plan.refresh(ctx); err != nil {
		return err
	}
	a.validated = plan
	return nil
}

func (v *transferAssetValidation) refresh(ctx *Context) error {
	c, from, to, tokenID := v.contract, v.from, v.to, v.tokenID
	if c.Amount <= 0 {
		return errors.New("transfer amount must be positive")
	}
	if !ctx.State.AccountExists(from) {
		return errors.New("owner account does not exist")
	}
	allowSameTokenName := ctx.DynProps.AllowSameTokenName()
	fromAssetBalance, err := ctx.State.GetTRC10BalanceFinalStrict(from, c.AssetName, tokenID, allowSameTokenName)
	if err != nil {
		return err
	}
	if fromAssetBalance < c.Amount {
		return errors.New("insufficient TRC10 balance")
	}
	toType, toExists := ctx.State.GetAccountType(to)
	toAssetBalance := int64(0)
	fee := int64(0)
	if toExists {
		if ctx.DynProps.ForbidTransferToContract() && toType == corepb.AccountType_Contract {
			return errors.New("cannot transfer TRC10 to a smart contract")
		}
		toAssetBalance, err = ctx.State.GetTRC10BalanceFinalStrict(to, c.AssetName, tokenID, allowSameTokenName)
		if err != nil {
			return err
		}
		if toAssetBalance > math.MaxInt64-c.Amount {
			return errors.New("recipient TRC10 balance overflows int64")
		}
	} else {
		fee = ctx.DynProps.CreateNewAccountFeeInSystemContract()
		if ctx.State.GetBalance(from) < fee {
			return errors.New("insufficient balance for create account fee")
		}
	}
	v.fromAssetBalance, v.toAssetBalance = fromAssetBalance, toAssetBalance
	v.recipientExists, v.fee = toExists, fee
	return ctx.State.Error()
}

func (a *TransferAssetActuator) Execute(ctx *Context) (*Result, error) {
	plan, err := a.executionPlan(ctx)
	if err != nil {
		return nil, err
	}
	c := plan.contract
	if !plan.recipientExists {
		ctx.State.CreateAccountWithTime(plan.to, corepb.AccountType_Normal, ctx.HeadBlockTimestamp())
		if ctx.DynProps.AllowMultiSign() {
			ctx.State.ApplyDefaultAccountPermissions(plan.to, ctx.DynProps)
		}
		// Actuator-level extra fee (proposal #12, default 0). java-tron does
		// NOT increment total_create_account_cost here — see transfer.go for
		// the rationale.
		if err := burnFee(ctx, plan.from, plan.fee); err != nil {
			return nil, err
		}
	}

	if err := ctx.State.SetTRC10BalanceFinalStrict(plan.from, c.AssetName, plan.tokenID, plan.fromAssetBalance-c.Amount, plan.allowSameTokenName); err != nil {
		return nil, err
	}
	if err := ctx.State.SetTRC10BalanceFinalStrict(plan.to, c.AssetName, plan.tokenID, plan.toAssetBalance+c.Amount, plan.allowSameTokenName); err != nil {
		return nil, err
	}

	result := ctx.newResult()
	result.Fee = plan.fee
	result.ContractRet = 1
	return result, nil
}

func (a *TransferAssetActuator) executionPlan(ctx *Context) (transferAssetValidation, error) {
	if a.validated.matches(ctx) {
		plan := a.validated
		a.validated.reset()
		if err := plan.refresh(ctx); err != nil {
			return transferAssetValidation{}, err
		}
		return plan, nil
	}
	if err := a.Validate(ctx); err != nil {
		return transferAssetValidation{}, err
	}
	plan := a.validated
	a.validated.reset()
	return plan, nil
}
