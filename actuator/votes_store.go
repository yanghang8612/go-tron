package actuator

import (
	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// recordPendingVotes stages a voter's epoch delta into the rooted VotesStore
// (WitnessVoteState KV) on the in-scope statedb, so the maintenance drain later
// in the SAME block reads it through the shared overlay and it rewinds with the
// full state root.
func recordPendingVotes(ctx *Context, owner common.Address, oldVotes, newVotes []*corepb.Vote) error {
	if ctx.State == nil {
		return nil
	}
	votes, _, err := ctx.State.ReadVotesStrict(owner)
	if err != nil {
		return err
	}
	if votes == nil {
		votes = &corepb.Votes{
			Address:  owner[:],
			OldVotes: oldVotes,
		}
	}
	// WriteVotes synchronously marshals the complete record into StateDB-owned
	// bytes before returning. The temporary protobuf does not retain either
	// input slice, so cloning every vote and address here only duplicated the
	// serialization ownership boundary.
	votes.NewVotes = newVotes
	return ctx.State.WriteVotes(owner, votes)
}

// recordPendingVotesFromAccount behaves identically to recordPendingVotes while
// borrowing the account's read-only vote slice synchronously for marshaling
// instead of cloning every Vote struct and address slice. It still materializes
// AccountVotesAux unconditionally so corrupt account vote rows latch StateDB
// errors identically to an unconditional GetVotes call, and strips unknown
// fields from borrowed Vote elements if any exist to preserve byte-identical
// encoding with GetVotes.
func recordPendingVotesFromAccount(ctx *Context, owner common.Address, newVotes []*corepb.Vote) error {
	if ctx.State == nil {
		return nil
	}
	oldVotes := ctx.State.GetVotesReadOnly(owner)
	if err := ctx.State.Error(); err != nil {
		return err
	}
	votes, _, err := ctx.State.ReadVotesStrict(owner)
	if err != nil {
		return err
	}
	if votes == nil {
		hasUnknown := false
		for _, v := range oldVotes {
			if v != nil && len(v.ProtoReflect().GetUnknown()) > 0 {
				hasUnknown = true
				break
			}
		}
		var strippedBuf *voteConversionBuffer
		if hasUnknown {
			strippedBuf, oldVotes = stripUnknownVotes(oldVotes)
			defer strippedBuf.release(len(oldVotes))
		}
		var fresh corepb.Votes
		fresh.Address = owner[:]
		fresh.OldVotes = oldVotes
		fresh.NewVotes = newVotes
		// WriteVotes synchronously marshals fresh into StateDB-owned bytes and
		// never retains fresh or its OldVotes/NewVotes slices after returning.
		return ctx.State.WriteVotes(owner, &fresh)
	}
	votes.NewVotes = newVotes
	return ctx.State.WriteVotes(owner, votes)
}

func stripUnknownVotes(votes []*corepb.Vote) (*voteConversionBuffer, []*corepb.Vote) {
	if len(votes) > len((&voteConversionBuffer{}).refs) {
		stripped := make([]*corepb.Vote, len(votes))
		for i, v := range votes {
			if v != nil {
				stripped[i] = &corepb.Vote{VoteAddress: v.VoteAddress, VoteCount: v.VoteCount}
			}
		}
		return nil, stripped
	}
	buf := voteConversionBufferPool.Get().(*voteConversionBuffer)
	for i, v := range votes {
		if v == nil {
			buf.refs[i] = nil
			continue
		}
		entry := &buf.values[i]
		entry.VoteAddress = v.VoteAddress
		entry.VoteCount = v.VoteCount
		buf.refs[i] = entry
	}
	return buf, buf.refs[:len(votes)]
}
