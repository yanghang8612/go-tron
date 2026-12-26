// Package reward holds pure reward-math helpers shared between the block-
// processing path (core package) and the withdraw actuator (actuator
// package). No core/actuator dependencies — only state plus a narrow reward
// snapshot reader.
package reward

import (
	"math/big"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
)

// DecimalOfViReward mirrors java-tron DelegationStore.DECIMAL_OF_VI_REWARD:
// 10^18. The VI metric tracks cumulative (reward × 10^18 / voteCount) per
// witness; voter shares divide by this to get the per-voter reward.
var DecimalOfViReward = new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)

// VoteEntry is a single {witness, voteCount} pair on a voter's ballot.
type VoteEntry struct {
	Witness tcommon.Address
	Count   int64
}

// SnapshotReader is the minimal rooted reward-v2 read surface needed for
// reward settlement. StateDB implements it via the SystemReward account domain.
type SnapshotReader interface {
	ReadCycleReward(cycle int64, addr []byte) int64
	ReadCycleVote(cycle int64, addr []byte) int64
	ReadWitnessVI(cycle int64, addr []byte) *big.Int
}

type oldRewardVISumProvider interface {
	OldRewardVISum(witness tcommon.Address, begin, end, currentCycle int64) (*big.Int, bool)
}

type oldRewardPairVisitor interface {
	OldRewardVisitPairs(witnesses []tcommon.Address, begin, end, currentCycle int64, visit func(cycle int64, witnessIdx int, totalReward, totalVote int64)) bool
}

type settledWitnessVIProvider interface {
	SettledWitnessVI(witness tcommon.Address, cycle, currentCycle int64) (*big.Int, bool)
}

// ComputeVoterReward computes the pending reward for a voter across cycles
// [beginCycle, endCycle). Uses the old pro-rata algorithm for cycles before
// new_reward_algorithm_effective_cycle and the VI-based algorithm after.
// Mirrors java-tron's MortgageService.computeReward.
func ComputeVoterReward(store SnapshotReader, dp *state.DynamicProperties, votes []VoteEntry, beginCycle, endCycle int64) int64 {
	if beginCycle >= endCycle {
		return 0
	}
	var reward int64
	newAlgoCycle := dp.NewRewardAlgorithmEffectiveCycle()

	if beginCycle < newAlgoCycle {
		oldEnd := endCycle
		if newAlgoCycle < oldEnd {
			oldEnd = newAlgoCycle
		}
		// java MortgageService.getOldReward branches on allowOldRewardOpt (#79):
		// when ON it telescopes the cumulative VI over the whole old segment with a
		// SINGLE divide; when OFF it truncates per cycle. The legacy per-cycle floor
		// loses up to 1 SUN per old cycle relative to java's opt path — a latent
		// reward (balance) fork once #79 is active.
		if dp.AllowOldRewardOpt() {
			reward += oldRewardSumOpt(store, votes, beginCycle, oldEnd, dp.CurrentCycleNumber())
		} else {
			reward += oldRewardSumWithCurrentCycle(store, votes, beginCycle, oldEnd, dp.CurrentCycleNumber())
		}
		beginCycle = oldEnd
	}
	if beginCycle < endCycle {
		reward += viDifferenceRewardWithCurrentCycle(store, votes, beginCycle, endCycle, dp.CurrentCycleNumber())
	}
	return reward
}

// ComputeVoterRewardTVM mirrors java-tron VoteRewardUtil.computeReward — the
// reward used by the TVM rewardBalance precompile (0x01000005) and the
// WITHDRAWREWARD opcode (0xD9). Unlike the actuator/block path
// (ComputeVoterReward / java MortgageService.computeReward), the TVM path applies
// NO old-cycle pro-rata split: it is a PURE per-witness cumulative-VI difference
// over the whole [beginCycle, endCycle). java keeps these two reward algorithms in
// two separate functions; go must NOT reuse the split-aware ComputeVoterReward on
// the TVM path or it over-counts a pre-fork voter's reward by the old-cycle term
// (inflating any contract — e.g. a staked-TRX market — that reads the reward).
func ComputeVoterRewardTVM(store SnapshotReader, votes []VoteEntry, beginCycle, endCycle int64) int64 {
	if beginCycle >= endCycle {
		return 0
	}
	return viDifferenceReward(store, votes, beginCycle, endCycle)
}

// viDifferenceReward is the per-witness cumulative-VI difference voter reward over
// [beginCycle, endCycle): sum of (witnessVI[endCycle-1] - witnessVI[beginCycle-1])
// * voteCount / 10^18, skipping non-positive deltas. Shared by the new-segment of
// the actuator path and the whole of the TVM path — both mirror java's identical
// VI loop (MortgageService.computeReward new segment / VoteRewardUtil.computeReward).
func viDifferenceReward(store SnapshotReader, votes []VoteEntry, beginCycle, endCycle int64) int64 {
	return viDifferenceRewardWithCurrentCycle(store, votes, beginCycle, endCycle, -1)
}

func viDifferenceRewardWithCurrentCycle(store SnapshotReader, votes []VoteEntry, beginCycle, endCycle, currentCycle int64) int64 {
	var reward int64
	viCache, hasVICache := store.(settledWitnessVIProvider)
	delta := new(big.Int)
	voteBig := new(big.Int)
	for _, v := range votes {
		var beginVi, endVi *big.Int
		if hasVICache && currentCycle >= 0 {
			if cached, ok := viCache.SettledWitnessVI(v.Witness, beginCycle-1, currentCycle); ok {
				beginVi = cached
			}
			if cached, ok := viCache.SettledWitnessVI(v.Witness, endCycle-1, currentCycle); ok {
				endVi = cached
			}
		}
		if beginVi == nil {
			beginVi = store.ReadWitnessVI(beginCycle-1, v.Witness.Bytes())
		}
		if endVi == nil {
			endVi = store.ReadWitnessVI(endCycle-1, v.Witness.Bytes())
		}
		delta.Sub(endVi, beginVi)
		if delta.Sign() <= 0 {
			continue
		}
		voteBig.SetInt64(v.Count)
		delta.Mul(delta, voteBig)
		delta.Quo(delta, DecimalOfViReward)
		reward += delta.Int64()
	}
	return reward
}

// oldRewardSumOpt computes the old-segment voter reward via VI telescoping, the
// path java takes when allowOldRewardOpt (#79) is ON. java reads two cumulative
// VI snapshots from the offline reward-vi store —
// getNewRewardAlgorithmReward = (getWitnessVi(end-1) - getWitnessVi(begin-1)) *
// vote / DECIMAL — but that difference is exactly the sum of the per-cycle VI
// deltas over [begin, end), so we recompute it on demand from the per-cycle
// reward/vote snapshots go-tron already keeps (the same ones oldRewardSum reads).
// This is byte-identical to java's two-store scheme (the cumulative offset
// getWitnessVi(begin-1) cancels) WITHOUT changing the maintenance write set.
//
// The per-cycle delta and skip conditions mirror RewardViCalService
// .accumulateWitnessVi exactly: delta = reward * 1e18 / vote (floor), skipping a
// cycle only when reward == 0 || vote == 0 (getReward returns 0 and getWitnessVote
// returns REMARK == -1 when absent, so an absent cycle has reward == 0 and is
// skipped). The whole-segment delta is floored ONCE per witness, matching java's
// single divide and signum guard.
func oldRewardSumOpt(store SnapshotReader, votes []VoteEntry, begin, end, currentCycle int64) int64 {
	if begin < 1 {
		begin = 1
	}
	if begin >= end {
		return 0
	}
	var reward int64
	provider, hasCache := store.(oldRewardVISumProvider)
	numScratch := new(big.Int)
	denScratch := new(big.Int)
	deltaScratch := new(big.Int)
	for _, v := range votes {
		var viSum *big.Int
		if hasCache {
			if cachedSum, ok := provider.OldRewardVISum(v.Witness, begin, end, currentCycle); ok {
				viSum = cachedSum
			}
		}
		if viSum == nil {
			viSum = new(big.Int)
			witnessBytes := v.Witness.Bytes()
			for cycle := begin; cycle < end; cycle++ {
				totalReward := store.ReadCycleReward(cycle, witnessBytes)
				if totalReward <= 0 {
					continue
				}
				totalVote := store.ReadCycleVote(cycle, witnessBytes)
				if totalVote == 0 || totalVote == rawdb.RewardRemark || totalVote < 0 {
					continue
				}
				numScratch.SetInt64(totalReward)
				numScratch.Mul(numScratch, DecimalOfViReward)
				denScratch.SetInt64(totalVote)
				deltaScratch.Quo(numScratch, denScratch)
				viSum.Add(viSum, deltaScratch)
			}
		}
		if viSum.Sign() <= 0 {
			continue
		}
		numScratch.SetInt64(v.Count)
		numScratch.Mul(viSum, numScratch)
		numScratch.Quo(numScratch, DecimalOfViReward)
		reward += numScratch.Int64()
	}
	return reward
}

// oldRewardSum sums per-cycle pro-rata voter reward using the pre-new
// algorithm path. Mirrors java-tron's MortgageService.computeReward(cycle, votes).
func oldRewardSum(store SnapshotReader, votes []VoteEntry, begin, end int64) int64 {
	return oldRewardSumWithCurrentCycle(store, votes, begin, end, -1)
}

func oldRewardSumWithCurrentCycle(store SnapshotReader, votes []VoteEntry, begin, end, currentCycle int64) int64 {
	var reward int64
	if currentCycle >= 0 && len(votes) > 0 {
		settledEnd := end
		if settledEnd > currentCycle-1 {
			settledEnd = currentCycle - 1
		}
		if settledEnd > begin {
			if visitor, ok := store.(oldRewardPairVisitor); ok {
				var witnessBuf [32]tcommon.Address
				var witnesses []tcommon.Address
				if len(votes) <= len(witnessBuf) {
					witnesses = witnessBuf[:len(votes)]
				} else {
					witnesses = make([]tcommon.Address, len(votes))
				}
				for i, v := range votes {
					witnesses[i] = v.Witness
				}
				curCycle := int64(-1)
				var cycleReward int64
				if visitor.OldRewardVisitPairs(witnesses, begin, settledEnd, currentCycle, func(cycle int64, wi int, totalReward, totalVote int64) {
					if cycle != curCycle {
						if curCycle >= 0 {
							reward += cycleReward
						}
						curCycle = cycle
						cycleReward = 0
					}
					if totalReward <= 0 {
						return
					}
					if totalVote == rawdb.RewardRemark || totalVote == 0 {
						return
					}
					voteRate := float64(votes[wi].Count) / float64(totalVote)
					product := float64(voteRate * float64(totalReward))
					cycleReward = tcommon.JavaDoubleToInt64(float64(cycleReward) + product)
				}) {
					if curCycle >= 0 {
						reward += cycleReward
					}
					begin = settledEnd
				}
			}
		}
	}
	for cycle := begin; cycle < end; cycle++ {
		var cycleReward int64
		for _, v := range votes {
			totalReward := store.ReadCycleReward(cycle, v.Witness.Bytes())
			if totalReward <= 0 {
				continue
			}
			totalVote := store.ReadCycleVote(cycle, v.Witness.Bytes())
			if totalVote == rawdb.RewardRemark || totalVote == 0 {
				continue
			}
			voteRate := float64(v.Count) / float64(totalVote)
			// Java's compound assignment is equivalent to narrowing the double
			// sum of the existing per-cycle long and this witness's rounded
			// product. Keep the explicit product conversion: Go may otherwise
			// fuse a multiply-add and skip Java's intermediate double rounding.
			product := float64(voteRate * float64(totalReward))
			cycleReward = tcommon.JavaDoubleToInt64(float64(cycleReward) + product)
		}
		// MortgageService.computeReward(cycle, votes) creates a fresh reward
		// for every cycle; getOldReward adds the returned longs as integers.
		reward += cycleReward
	}
	return reward
}
