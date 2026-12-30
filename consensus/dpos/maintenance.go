package dpos

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus"
	"github.com/tronprotocol/go-tron/params"
)

// DoMaintenance performs legacy maintenance-time operations:
//  1. Distribute witness_standby_allowance pro-rata by votes to top-127
//     witnesses (only when change_delegation is OFF — the per-block
//     payStandbyWitness flow replaces this once the new path activates).
//  2. Compute and set next maintenance time.
//
// This standalone helper assumes optimized vote sorting. BlockChain owns
// the complete transition, including vote deltas, rotation and cycle rollover.
func DoMaintenance(chain consensus.ChainHeaderWriter, blockTime int64, allWitnesses []WitnessVote) error {
	if err := tryRemoveThePowerOfTheGr(chain, allWitnesses); err != nil {
		return err
	}

	sorted := SortWitnessesByVotes(allWitnesses)

	if !chain.ChangeDelegation() {
		distributeLegacyStandby(chain, sorted)
	}

	nextMaint := CalcNextMaintenanceTime(blockTime, chain.NextMaintenanceTime(), chain.MaintenanceTimeInterval())
	chain.SetNextMaintenanceTime(nextMaint)
	return nil
}

func TryRemoveThePowerOfTheGr(chain consensus.ChainHeaderWriter, allWitnesses []WitnessVote) error {
	return tryRemoveThePowerOfTheGr(chain, allWitnesses)
}

func DistributeLegacyStandby(chain consensus.ChainHeaderWriter, sorted []WitnessVote) {
	distributeLegacyStandby(chain, sorted)
}

// tryRemoveThePowerOfTheGr ports java-tron
// MaintenanceManager.tryRemoveThePowerOfTheGr. When the
// REMOVE_THE_POWER_OF_THE_GR DP flag is set to 1 (by a successful proposal
// activation in core.applyProposalSideEffects), this strips each genesis
// representative's *initial* vote count from their current vote total and
// flips the flag to -1 so it never fires again. Subtraction is applied to
// both the persistent witness store (via the chain adapter) and the
// in-memory `allWitnesses` slice — the latter so SelectActiveWitnesses and
// distributeLegacyStandby downstream see the stripped totals, matching
// java-tron's `tryRemove → countVote → updateWitness` ordering.
func tryRemoveThePowerOfTheGr(chain consensus.ChainHeaderWriter, allWitnesses []WitnessVote) error {
	if chain.RemoveThePowerOfTheGr() != 1 {
		return nil
	}
	genesisWitnesses := chain.GenesisWitnesses()
	for _, gw := range genesisWitnesses {
		if chain.GetWitness(gw.Address) == nil {
			return fmt.Errorf("dpos: missing genesis witness %s during tryRemoveThePowerOfTheGr", gw.Address.Hex())
		}
	}
	for _, gw := range genesisWitnesses {
		chain.AddWitnessVoteCount(gw.Address, -gw.VoteCount)
		for i := range allWitnesses {
			if allWitnesses[i].Address == gw.Address {
				allWitnesses[i].Votes -= gw.VoteCount
				break
			}
		}
	}
	chain.SetRemoveThePowerOfTheGr(-1)
	return nil
}

// distributeLegacyStandby mirrors java-tron's IncentiveManager.reward:
// witness_standby_allowance is split pro-rata by vote share among the top
// WitnessStandbyLength witnesses. Float math mirrors the upstream
// expression tree for byte-for-byte parity.
func distributeLegacyStandby(chain consensus.ChainHeaderWriter, sorted []WitnessVote) {
	standbyCount := params.WitnessStandbyLength
	if len(sorted) < standbyCount {
		standbyCount = len(sorted)
	}
	if standbyCount <= 0 {
		return
	}
	standby := sorted[:standbyCount]

	var voteSum int64
	for _, w := range standby {
		voteSum += w.Votes
	}
	if voteSum <= 0 {
		return
	}
	totalPay := chain.WitnessStandbyAllowance()
	if totalPay <= 0 {
		return
	}
	for _, w := range standby {
		pay := tcommon.JavaDoubleToInt64(float64(w.Votes) * (float64(totalPay) / float64(voteSum)))
		if pay > 0 {
			chain.AddAllowance(w.Address, pay)
		}
	}
}

// CalcNextMaintenanceTime computes the next maintenance timestamp after blockTime.
// Mirrors java-tron DynamicPropertiesStore.updateNextMaintenanceTime: the result
// preserves `currentMaint mod interval`, so the maintenance grid alignment is
// stable across cycles once seeded at genesis.
func CalcNextMaintenanceTime(blockTime, currentMaint, interval int64) int64 {
	if interval <= 0 {
		return currentMaint
	}
	round := (blockTime - currentMaint) / interval
	return currentMaint + (round+1)*interval
}
