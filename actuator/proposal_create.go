package actuator

import (
	"errors"
	"maps"
	"slices"

	"github.com/tronprotocol/go-tron/core/rawdb"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/encoding/protowire"
)

type ProposalCreateActuator struct{}

func extractProposalWireParameterOrder(ctx *Context, params map[int64]int64) []int64 {
	if len(params) <= 1 || ctx == nil || ctx.Tx == nil || ctx.Tx.Contract() == nil || ctx.Tx.Contract().Parameter == nil {
		return nil
	}
	raw := ctx.Tx.Contract().Parameter.GetValue()
	if len(raw) == 0 {
		return nil
	}
	order := make([]int64, 0, len(params))
	indexByKey := make(map[int64]int, len(params))
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return nil
		}
		raw = raw[n:]
		if num == 2 && typ == protowire.BytesType {
			entry, m := protowire.ConsumeBytes(raw)
			if m < 0 {
				return nil
			}
			raw = raw[m:]
			var key int64 = 0 // Proto3 may omit the default map key.
			for len(entry) > 0 {
				enum, etyp, en := protowire.ConsumeTag(entry)
				if en < 0 {
					return nil
				}
				entry = entry[en:]
				if enum == 1 && etyp == protowire.VarintType {
					v, vn := protowire.ConsumeVarint(entry)
					if vn < 0 {
						return nil
					}
					entry = entry[vn:]
					key = int64(v)
					continue
				}
				vn := protowire.ConsumeFieldValue(enum, etyp, entry)
				if vn < 0 {
					return nil
				}
				entry = entry[vn:]
			}
			if _, valid := params[key]; valid {
				if _, seen := indexByKey[key]; !seen {
					indexByKey[key] = len(order)
					order = append(order, key)
				}
			}
			continue
		}
		vn := protowire.ConsumeFieldValue(num, typ, raw)
		if vn < 0 {
			return nil
		}
		raw = raw[vn:]
	}
	if len(order) != len(params) {
		return nil
	}
	// The storage codec uses nil for the default ascending key order.
	if slices.IsSorted(order) {
		return nil
	}
	return order
}

func (a *ProposalCreateActuator) getContract(ctx *Context) (*contractpb.ProposalCreateContract, error) {
	return decodedContract[*contractpb.ProposalCreateContract](ctx, "ProposalCreateContract")
}

func (a *ProposalCreateActuator) Validate(ctx *Context) error {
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
	if !witnessExists(ctx, ownerAddr) {
		return errors.New("owner is not a witness")
	}
	if len(c.Parameters) == 0 {
		return errors.New("proposal parameters are empty")
	}
	order := extractProposalWireParameterOrder(ctx, c.Parameters)
	if order == nil {
		order = slices.Sorted(maps.Keys(c.Parameters))
	}
	for _, id := range order {
		if err := validateProposalParameter(ctx, id, c.Parameters[id]); err != nil {
			return err
		}
	}
	return nil
}

func (a *ProposalCreateActuator) Execute(ctx *Context) (*Result, error) {
	c, err := a.getContract(ctx)
	if err != nil {
		return nil, err
	}
	ownerAddr, err := checkedAddress(c.OwnerAddress, "ownerAddress")
	if err != nil {
		return nil, err
	}

	proposalID := ctx.DynProps.LatestProposalNum() + 1

	// Expiration aligns to the first maintenance boundary strictly after
	// (prevBlockTime + proposalExpireTime), matching java-tron
	// ProposalCreateActuator. java reads getLatestBlockHeaderTimestamp()
	// here, which during processTransaction still holds the previous
	// block's timestamp (Manager.applyBlock runs updateDynamicProperties
	// only *after* processTransaction).
	interval := ctx.DynProps.MaintenanceTimeInterval()
	if interval <= 0 {
		return nil, errors.New("maintenance interval must be positive")
	}
	expiry := ctx.DynProps.ProposalExpireTime()
	if expiry <= proposalMinExpireTime || expiry >= proposalMaxExpireTime {
		// DynamicPropertiesStore falls back to the network configuration.
		expiry = 259_200_000
		if ctx.isNile() {
			expiry = 600_000
		}
	}
	now := ctx.HeadBlockTimestamp()
	nextMaintenance := ctx.DynProps.NextMaintenanceTime()
	round := (now + expiry - nextMaintenance) / interval
	expirationTime := nextMaintenance + (round+1)*interval

	proposal := &rawdb.Proposal{
		ID:             proposalID,
		Proposer:       ownerAddr,
		Parameters:     c.Parameters,
		ParameterOrder: extractProposalWireParameterOrder(ctx, c.Parameters),
		CreateTime:     now,
		ExpirationTime: expirationTime,
		State:          rawdb.ProposalStatePending,
	}

	// Stage the proposal record + index entry into the rooted system-KV
	// (Phase 3d). The same *StateDB is read by approve/delete/maintenance
	// later this block, the write is journaled (rolls back if this tx
	// reverts), and it rewinds with the state root on a fork rewind.
	if err := ctx.State.WriteProposal(proposalID, proposal); err != nil {
		return nil, err
	}
	if err := ctx.State.AppendProposalIndex(proposalID); err != nil {
		return nil, err
	}

	ctx.DynProps.SetLatestProposalNum(proposalID)
	return &Result{Fee: 0, ContractRet: 1}, nil
}
