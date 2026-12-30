package actuator

import (
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"

	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// withdrawReward settles a voter's pending cycle rewards into allowance,
// then advances the voter's beginCycle / endCycle cursors.
//
// Mirrors java-tron MortgageService.withdrawReward:
//  1. Gated on change_delegation (only runs once the new path is on).
//  2. Handles the "latest finalized cycle" edge case where beginCycle+1 ==
//     endCycle and a stale accountVote snapshot must be settled first.
//  3. Computes the remainder across (beginCycle, currentCycle) with
//     whichever algorithm applies per cycle.
//  4. Writes the new cursors and snapshots the current account-vote for
//     the next withdrawal.
func withdrawReward(_ ethdb.KeyValueReader, statedb *state.StateDB, dp *state.DynamicProperties, addr common.Address) error {
	if statedb == nil {
		return nil
	}
	if err := statedb.Error(); err != nil {
		return err
	}
	if dp == nil || !dp.ChangeDelegation() {
		return nil
	}

	currentCycle := dp.CurrentCycleNumber()
	beginCycle := statedb.ReadBeginCycle(addr.Bytes())
	endCycle := statedb.ReadEndCycle(addr.Bytes())
	if beginCycle > currentCycle || !statedb.Exist(addr) || statedb.Error() != nil {
		return statedb.Error()
	}
	// HasCycleAccountVote tests for nonempty votes. Java instead checks
	// whether an account snapshot exists, including a zero-vote account.
	if beginCycle == currentCycle {
		if _, present, err := statedb.ReadCycleAccountVoteStrict(beginCycle, addr.Bytes()); err != nil || present {
			return err
		}
	}

	currentVotes := voteEntriesFromVotes(statedb.GetVotesReadOnly(addr))
	if statedb.Error() != nil {
		return statedb.Error()
	}
	// java-tron's accountStore.get returns a detached AccountCapsule. Later
	// adjustAllowance calls read and write a different capsule, so the
	// account-vote row saved at the end contains the allowance from before this
	// settlement. Only voters with current votes write a snapshot; hydrate their
	// complete account and serialize it before either AddAllowance below so the
	// newly paid reward cannot leak into the historical snapshot. Early returns
	// and accounts without current votes never need unrelated auxiliary domains.
	var (
		accountVoteNative   []byte
		accountVoteFallback []byte
	)
	if len(currentVotes) != 0 {
		acct := statedb.GetAccount(addr)
		if acct == nil {
			return statedb.Error()
		}
		pb := acct.Proto()
		if pb != nil && len(pb.ProtoReflect().GetUnknown()) == 0 {
			if encoded, err := statecodec.Marshal(pb); err == nil {
				accountVoteNative = encoded
			}
		}
		if accountVoteNative == nil {
			var err error
			accountVoteFallback, err = acct.Marshal()
			if err != nil {
				return err
			}
		}
	}

	// Finalize the most-recent recorded-but-not-yet-settled cycle.
	if beginCycle+1 == endCycle && beginCycle < currentCycle {
		if votes := readSnapshotVotes(statedb, beginCycle, addr); len(votes) > 0 {
			paid := reward.ComputeVoterReward(statedb, dp, votes, beginCycle, endCycle)
			if err := statedb.Error(); err != nil {
				return err
			}
			if paid > 0 {
				statedb.AddAllowance(addr, paid)
			}
		}
		if err := statedb.Error(); err != nil {
			return err
		}
		beginCycle++
	}

	endCycle = currentCycle

	if len(currentVotes) == 0 {
		return statedb.WriteBeginCycle(addr.Bytes(), endCycle+1)
	}

	if beginCycle < endCycle {
		paid := reward.ComputeVoterReward(statedb, dp, currentVotes, beginCycle, endCycle)
		if err := statedb.Error(); err != nil {
			return err
		}
		if paid > 0 {
			statedb.AddAllowance(addr, paid)
		}
	}

	if err := statedb.Error(); err != nil {
		return err
	}
	if err := statedb.WriteBeginCycle(addr.Bytes(), endCycle); err != nil {
		return err
	}
	if err := statedb.WriteEndCycle(addr.Bytes(), endCycle+1); err != nil {
		return err
	}
	if accountVoteNative != nil {
		return statedb.WriteCycleAccountVoteNative(endCycle, addr.Bytes(), accountVoteNative)
	}
	return statedb.WriteCycleAccountVote(endCycle, addr.Bytes(), accountVoteFallback)
}

// queryReward returns the pending reward a voter would settle on withdraw,
// without mutating state. Mirrors MortgageService.queryReward.
func queryReward(_ ethdb.KeyValueReader, statedb *state.StateDB, dp *state.DynamicProperties, addr common.Address) int64 {
	if dp == nil || statedb == nil || !dp.ChangeDelegation() {
		return 0
	}
	if !statedb.Exist(addr) {
		return 0
	}
	allowance := statedb.GetAllowance(addr)

	currentCycle := dp.CurrentCycleNumber()
	beginCycle := statedb.ReadBeginCycle(addr.Bytes())
	endCycle := statedb.ReadEndCycle(addr.Bytes())
	if beginCycle > currentCycle {
		return allowance
	}

	var pending int64
	if beginCycle+1 == endCycle && beginCycle < currentCycle {
		if votes := readSnapshotVotes(statedb, beginCycle, addr); len(votes) > 0 {
			pending += reward.ComputeVoterReward(statedb, dp, votes, beginCycle, endCycle)
		}
		beginCycle++
	}
	endCycle = currentCycle

	currentVotes := voteEntriesFromVotes(statedb.GetVotesReadOnly(addr))
	if statedb.Error() != nil {
		return 0
	}
	if len(currentVotes) == 0 {
		return pending + allowance
	}
	if beginCycle < endCycle {
		pending += reward.ComputeVoterReward(statedb, dp, currentVotes, beginCycle, endCycle)
	}
	return pending + allowance
}

// voteEntriesFromVotes converts a protobuf vote list into reward.VoteEntry slice.
func voteEntriesFromVotes(pb []*corepb.Vote) []reward.VoteEntry {
	out := make([]reward.VoteEntry, 0, len(pb))
	for _, v := range pb {
		out = append(out, reward.VoteEntry{
			Witness: common.BytesToAddress(v.VoteAddress),
			Count:   v.VoteCount,
		})
	}
	return out
}

// readSnapshotVotes loads a voter's cycle-snapshot vote list (written via
// WriteCycleAccountVote) into reward.VoteEntry slice without materializing
// unrelated Account fields or round-tripping through protobuf wire encoding.
func readSnapshotVotes(statedb *state.StateDB, cycle int64, addr common.Address) []reward.VoteEntry {
	votes := statedb.ReadCycleAccountVoteVotes(cycle, addr.Bytes())
	if len(votes) == 0 {
		return nil
	}
	out := make([]reward.VoteEntry, len(votes))
	for i, v := range votes {
		out[i] = reward.VoteEntry{
			Witness: common.BytesToAddress(v.VoteAddress),
			Count:   v.VoteCount,
		}
	}
	return out
}

// marshalAccountVote serializes a voter's account (votes + allowance) for
// later recall during the beginCycle+1==endCycle edge-case settlement.
// Account.Marshal is the canonical deterministic account encoding and uses
// the direct-map fast path; the generic protobuf encoder reflect-copies every
// map key/value in otherwise identical account snapshots.
// Mirrors java-tron's setAccountVote(cycle, addr, account).
func marshalAccountVote(acct *types.Account) []byte {
	if acct == nil {
		return nil
	}
	raw, err := acct.Marshal()
	if err != nil {
		return nil
	}
	return raw
}
