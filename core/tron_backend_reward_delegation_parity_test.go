package core

import (
	"math/big"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/reward"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestGetRewardAndGetRewardAtIncludeRewardV2VoterReward(t *testing.T) {
	b, witness, _ := archiveBackend(t)
	bc := b.chain
	voter := testInsertAddr(81)

	parent := bc.CurrentBlock().Hash()
	var block1, block2 *types.Block
	for n := int64(1); n <= 2; n++ {
		blk := types.NewBlockFromPB(&corepb.Block{
			BlockHeader: &corepb.BlockHeader{
				RawData: &corepb.BlockHeaderRaw{
					Number:         n,
					Timestamp:      n * 3000,
					ParentHash:     parent.Bytes(),
					WitnessAddress: witness.Bytes(),
				},
			},
		})
		if err := bc.InsertBlock(blk); err != nil {
			t.Fatalf("insert block %d: %v", n, err)
		}
		parent = blk.Hash()
		if n == 1 {
			block1 = blk
		} else {
			block2 = blk
		}
	}

	root := bc.StateRootAtBlock(0)
	commitBlock := func(blk *types.Block, setup func(*state.StateDB, *state.DynamicProperties)) tcommon.Hash {
		bc.buffer.BeginBlock(blk.Hash(), blk.Number())
		statedb, err := bc.openState(root)
		if err != nil {
			t.Fatalf("open state block %d: %v", blk.Number(), err)
		}
		statedb.SetDomainChangeSetWriter(bc.buffer, blk.Number(), blk.Hash())
		dp := state.LoadDynamicProperties(bc.buffer, statedb)
		setup(statedb, dp)
		if err := dp.FlushRooted(statedb); err != nil {
			t.Fatalf("FlushRooted block %d: %v", blk.Number(), err)
		}
		newRoot, err := commitArchiveFixture(t, bc, statedb)
		if err != nil {
			t.Fatalf("commit block %d: %v", blk.Number(), err)
		}
		if err := rawdb.WriteBlockStateRoot(bc.buffer, blk.Hash(), newRoot); err != nil {
			t.Fatalf("write block state root %d: %v", blk.Number(), err)
		}
		bc.buffer.CommitBlock()
		return newRoot
	}

	// Block 1: change_delegation=1, currentCycle=5, newAlgoEffectiveCycle=2.
	// Voter has allowance=500, voted 100 votes for witness from beginCycle=3.
	// VI(2)=1*10^18, VI(4)=4*10^18 -> delta VI = 3*10^18 -> pending = 100 * 3 = 300 -> total = 800.
	vi := func(n int64) *big.Int {
		return new(big.Int).Mul(big.NewInt(n), reward.DecimalOfViReward)
	}
	root = commitBlock(block1, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.SetChangeDelegation(true)
		dp.SetCurrentCycleNumber(5)
		dp.SetNewRewardAlgorithmEffectiveCycle(2)
		s.CreateAccount(voter, corepb.AccountType_Normal)
		s.AddAllowance(voter, 500)
		s.SetVotes(voter, []*corepb.Vote{{VoteAddress: witness.Bytes(), VoteCount: 100}})
		if err := s.WriteBeginCycle(voter.Bytes(), 3); err != nil {
			t.Fatalf("WriteBeginCycle: %v", err)
		}
		if err := s.WriteWitnessVI(2, witness.Bytes(), vi(1)); err != nil {
			t.Fatalf("WriteWitnessVI(2): %v", err)
		}
		if err := s.WriteWitnessVI(4, witness.Bytes(), vi(4)); err != nil {
			t.Fatalf("WriteWitnessVI(4): %v", err)
		}
	})

	// Block 2: currentCycle advances to 6, VI(5)=9*10^18 -> delta VI = 8*10^18 -> pending = 800 -> total = 1300.
	root = commitBlock(block2, func(s *state.StateDB, dp *state.DynamicProperties) {
		dp.SetCurrentCycleNumber(6)
		if err := s.WriteWitnessVI(5, witness.Bytes(), vi(9)); err != nil {
			t.Fatalf("WriteWitnessVI(5): %v", err)
		}
	})

	headReward, err := b.GetReward(voter)
	if err != nil {
		t.Fatalf("GetReward(head): %v", err)
	}
	if headReward.Reward != 1300 {
		t.Fatalf("GetReward(head) = %d, want 1300 (allowance 500 + pending 800)", headReward.Reward)
	}

	b1Reward, err := b.GetRewardAt(voter, block1.Number())
	if err != nil {
		t.Fatalf("GetRewardAt(block1): %v", err)
	}
	if b1Reward.Reward != 800 {
		t.Fatalf("GetRewardAt(block1) = %d, want 800 (allowance 500 + pending 300)", b1Reward.Reward)
	}

	b2Reward, err := b.GetRewardAt(voter, block2.Number())
	if err != nil {
		t.Fatalf("GetRewardAt(block2): %v", err)
	}
	if b2Reward.Reward != 1300 {
		t.Fatalf("GetRewardAt(block2) = %d, want 1300", b2Reward.Reward)
	}
}
