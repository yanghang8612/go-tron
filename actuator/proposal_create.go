package actuator

import (
	"errors"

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
			var key int64
			var hasKey bool
			for len(entry) > 0 {
				enum, etyp, en := protowire.ConsumeTag(entry)
				if en < 0 {
					break
				}
				entry = entry[en:]
				if enum == 1 && etyp == protowire.VarintType {
					v, vn := protowire.ConsumeVarint(entry)
					if vn < 0 {
						break
					}
					entry = entry[vn:]
					key = int64(v)
					hasKey = true
					continue
				}
				vn := protowire.ConsumeFieldValue(enum, etyp, entry)
				if vn < 0 {
					break
				}
				entry = entry[vn:]
			}
			if hasKey {
				if _, valid := params[key]; valid {
					if _, seen := indexByKey[key]; !seen {
						indexByKey[key] = len(order)
						order = append(order, key)
					}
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
	strictlyAscending := true
	for i := 1; i < len(order); i++ {
		if order[i] <= order[i-1] {
			strictlyAscending = false
			break
		}
	}
	if strictlyAscending {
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
	for id, value := range c.Parameters {
		if err := validateProposalParameter(ctx, id, value); err != nil {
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
	ctx.DynProps.SetLatestProposalNum(proposalID)

	// Expiration aligns to the first maintenance boundary strictly after
	// (prevBlockTime + proposalExpireTime), matching java-tron
	// ProposalCreateActuator. java reads getLatestBlockHeaderTimestamp()
	// here, which during processTransaction still holds the previous
	// block's timestamp (Manager.applyBlock runs updateDynamicProperties
	// only *after* processTransaction).
	now3 := ctx.PrevBlockTime + ctx.DynProps.ProposalExpireTime()
	nextMaintenance := ctx.DynProps.NextMaintenanceTime()
	interval := ctx.DynProps.MaintenanceTimeInterval()
	var expirationTime int64
	if interval > 0 {
		round := (now3 - nextMaintenance) / interval
		expirationTime = nextMaintenance + (round+1)*interval
	} else {
		expirationTime = now3
	}

	proposal := &rawdb.Proposal{
		ID:             proposalID,
		Proposer:       ownerAddr,
		Parameters:     c.Parameters,
		ParameterOrder: extractProposalWireParameterOrder(ctx, c.Parameters),
		CreateTime:     ctx.PrevBlockTime,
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

	return &Result{Fee: 0, ContractRet: 1}, nil
}
