package core

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
)

const version3_6_5 int32 = 9

// ProcessProposals checks all pending proposals and approves or disapproves them
// based on the approval count vs active SR count.
// activeWitnesses is the current active super-representative set; only approvals
// from current witnesses are counted (matches java-tron's hasMostApprovals logic).
//
// The proposal records and their index are read/written through statedb — the
// rooted SystemProposal KV (Phase 3d), java-tron's revoking ProposalStore. db
// remains the Reader+Writer for non-rooted chain/runtime data needed by future
// side effects; mutable state writes go through statedb typed stores.
func ProcessProposals(db kvReadWriter, statedb *state.StateDB, dynProps *state.DynamicProperties, activeWitnesses []tcommon.Address, maintenanceTime int64, fc *forks.ForkController, cache *proposalScanCache, genesisHashOpt ...tcommon.Hash) error {
	activeCount := len(activeWitnesses)
	genesisHash := tcommon.Hash{}
	if len(genesisHashOpt) != 0 {
		genesisHash = genesisHashOpt[0]
	}
	isNile := genesisHash == params.NileGenesisHash
	// java-tron ProposalService evaluates fork gates against
	// dynamicPropertiesStore.getLatestBlockHeaderTimestamp() (the previous
	// block's timestamp, since updateDynamicProperties runs after maintenance).
	// Fall back to maintenanceTime only in standalone unit tests where
	// LatestBlockHeaderTimestamp was left at 0.
	forkCheckTime := dynProps.LatestBlockHeaderTimestamp()
	if forkCheckTime == 0 {
		forkCheckTime = maintenanceTime
	}
	// Nile reused wire version 33 for VERSION_4_8_1. Once that fork passed,
	// its ProposalService changed proposal 44 from the historical guarded
	// 0->1 activation into an unguarded market-disable operation that always
	// writes 0. Keeping this conditional on both network and fork preserves
	// replay of Nile's 2020 proposal #5023 while matching proposal #20188.
	nileMarketDisable := isNile && forks.PassVersionFromStore(statedb, 33, forkCheckTime, dynProps.MaintenanceTimeInterval(), true)
	ids := statedb.ReadProposalIndex()
	// java ProposalController.processProposals iterates DESCENDING from
	// latestProposalNum. ReadProposalIndex returns ascending (AppendProposalIndex
	// appends strictly-increasing ids), so walk it backwards. For two proposals
	// expiring in the SAME maintenance cycle that touch the same DP key, the
	// application order must match java (low id wins last-write); the *_price_history
	// params (#3/#11/#68) also append in this order, so the committed bytes diverge
	// otherwise.
	//
	// Match ProposalController.java:47-59 exactly:
	//   - APPROVED / DISAPPROVED (hasProcessed) => break immediately;
	//   - CANCELED (hasCanceled) => continue scanning older proposals;
	//   - PENDING & expired => process, mark processed in cache, and continue
	//     scanning older proposals expiring in this same maintenance cycle.
	// Terminal marks outlive the revoking state view. Publish only after
	// every proposal read and write in this scan succeeds.
	var processed, canceled []int64
scan:
	for i := len(ids) - 1; i >= 0; i-- {
		id := ids[i]
		// Already-resolved proposals are immutable on a linear chain (see
		// proposalScanCache): skip the SystemKVGet + JSON decode entirely.
		switch cache.terminalKind(id) {
		case proposalTerminalProcessed:
			break scan
		case proposalTerminalCanceled:
			continue
		}
		p := statedb.ReadProposal(id)
		if p == nil {
			continue
		}
		switch p.State {
		case rawdb.ProposalStateApproved, rawdb.ProposalStateDisapproved:
			processed = append(processed, id)
			break scan
		case rawdb.ProposalStateCanceled:
			canceled = append(canceled, id)
			continue
		}
		if p.State != rawdb.ProposalStatePending {
			continue
		}
		if p.ExpirationTime > maintenanceTime {
			continue // not yet expired
		}
		// Count only approvals from currently-active witnesses.
		activeApprovals := 0
		for _, approval := range p.Approvals {
			for _, w := range activeWitnesses {
				if approval == w {
					activeApprovals++
					break
				}
			}
		}
		// 70% threshold: matches java-tron's `count >= activeWitnesses.size() * 7 / 10`
		if activeApprovals >= activeCount*7/10 {
			applyProposalParameters(db, p, dynProps, fc, forkCheckTime, statedb, nileMarketDisable)
			p.State = rawdb.ProposalStateApproved
		} else {
			p.State = rawdb.ProposalStateDisapproved
		}
		if err := statedb.WriteProposal(id, p); err != nil {
			return err
		}
		processed = append(processed, id)
	}
	if err := statedb.Error(); err != nil {
		return err
	}
	if err := dynProps.LazyError(); err != nil {
		return err
	}
	for _, id := range processed {
		cache.markProcessed(id)
	}
	for _, id := range canceled {
		cache.markCanceled(id)
	}
	return nil
}

// paramIDToName maps a TRON proposal parameter ID to its DynProps key name.
func paramIDToName(id int64) string {
	return forks.ProposalParamKey(id)
}

// guardedParams enumerates the proposal IDs that java-tron's ProposalService
// wraps in `if (getX() == 0) { ... }`. For these, re-approving an already
// active proposal must NOT rewrite the DP or re-run side-effects.
//
//	#10 REMOVE_THE_POWER_OF_THE_GR  — ProposalService.java:77-81
//	#20 ALLOW_MULTI_SIGN            — :123-128
//	#21 ALLOW_ADAPTIVE_ENERGY       — :129-142 (also guards the
//	                                   AdaptiveResourceLimitTargetRatio /
//	                                   Multiplier side-effects)
//	#27 ALLOW_SHIELDED_TRANSACTION  — Nile historical block 1,628,391 only;
//	                                   guarded by getAllowShieldedTransaction()==0
//	#44 ALLOW_MARKET_TRANSACTION    — :220-227 (also guards adding the
//	                                   MarketSell/MarketCancel permission
//	                                   bits 52/53)
//	#77 ALLOW_CANCEL_ALL_UNFREEZE_V2 — :347-354 (also guards adding the
//	                                   CancelAllUnfreezeV2 permission bit 59)
var guardedParams = map[int64]struct{}{
	10: {},
	20: {},
	21: {},
	27: {},
	44: {},
	77: {},
}

func isGuardedParam(id int64) bool {
	_, ok := guardedParams[id]
	return ok
}

// applyProposalParameters applies an approved proposal's parameter changes and
// java-tron ProposalService activation hooks in a single deterministic
// sorted-key pass. Iterating in ascending paramID order prevents Go map
// iteration non-determinism across nodes when a single proposal updates
// interdependent parameters (e.g. #19 + #21, #21 + #33, #19 + #33), and avoids
// staging intermediate unscaled values before derived setters run.
func applyProposalParameters(db kvReadWriter, p *rawdb.Proposal, dynProps *state.DynamicProperties, fc *forks.ForkController, forkCheckTime int64, statedb *state.StateDB, nileMarketDisable bool) {
	for _, paramID := range orderedProposalKeys(p) {
		value := p.Parameters[paramID]
		name := paramIDToName(paramID)
		switch paramID {
		case 3: // TRANSACTION_FEE — append entry to bandwidth price history
			if name != "" {
				dynProps.Set(name, value)
			}
			dynProps.SetBandwidthPriceHistory(
				dynProps.BandwidthPriceHistory() + fmt.Sprintf(",%d:%d", p.ExpirationTime, value))
		case 11: // ENERGY_FEE — append entry to energy price history
			if name != "" {
				dynProps.Set(name, value)
			}
			dynProps.SetEnergyPriceHistory(
				dynProps.EnergyPriceHistory() + fmt.Sprintf(",%d:%d", p.ExpirationTime, value))
		case 17: // TOTAL_ENERGY_LIMIT — v1 setter (deprecated; fork-locked
			// on mainnet by VERSION_3_2_2 but exposed for early replay).
			// Recomputes target_limit only; current_limit is NOT touched.
			dynProps.SetTotalEnergyLimitV1(value)
		case 19: // TOTAL_CURRENT_ENERGY_LIMIT — v2 setter. Recomputes
			// target_limit and (if AllowAdaptiveEnergy==0) current_limit.
			dynProps.SetTotalEnergyLimit(value)
		case 21: // ALLOW_ADAPTIVE_ENERGY
			// java guards the entire block on getAllowAdaptiveEnergy()==0;
			// re-approving the same proposal must not re-overwrite the
			// adaptive ratio/multiplier (which may have moved via #33).
			if dynProps.AllowAdaptiveEnergy() {
				break
			}
			if name != "" {
				dynProps.Set(name, value)
			}
			if fc != nil && fc.Pass(version3_6_5, forkCheckTime, dynProps.MaintenanceTimeInterval()) {
				dynProps.SetAdaptiveResourceLimitTargetRatio(2880)
				dynProps.SetAdaptiveResourceLimitMultiplier(50)
				totalEnergyLimit := dynProps.TotalEnergyLimit()
				dynProps.SetTotalEnergyTargetLimit(totalEnergyLimit / 2880)
			}
		case 33: // ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO
			// Mirrors java-tron ProposalService.ADAPTIVE_RESOURCE_LIMIT_TARGET_RATIO:
			//   ratio = 24 * 60 * value
			//   saveAdaptiveResourceLimitTargetRatio(ratio)
			//   saveTotalEnergyTargetLimit(totalEnergyLimit / ratio)
			// value is validated to [1, 1000] so ratio is in [1440, 1_440_000].
			ratio := 24 * 60 * value
			dynProps.SetAdaptiveResourceLimitTargetRatio(ratio)
			if ratio > 0 {
				dynProps.SetTotalEnergyTargetLimit(dynProps.TotalEnergyLimit() / ratio)
			}
		case 59: // ALLOW_TVM_VOTE — also locks the new-reward effective cycle
			// Mirrors java-tron ProposalService.ALLOW_TVM_VOTE: calls
			// saveNewRewardAlgorithmEffectiveCycle() before saving the flag.
			if value != 0 {
				dynProps.SaveNewRewardAlgorithmEffectiveCycle()
			}
			if name != "" {
				dynProps.Set(name, value)
			}
		case 67: // ALLOW_NEW_REWARD — set effective cycle so VI path starts
			if value != 0 {
				// Mirrors java-tron ProposalService.ALLOW_NEW_REWARD:
				// saveNewRewardAlgorithmEffectiveCycle() is idempotent — if
				// #59 already locked the cycle, this call is a no-op.
				dynProps.SaveNewRewardAlgorithmEffectiveCycle()
			}
			if name != "" {
				dynProps.Set(name, value)
			}
		case 68: // MEMO_FEE — append entry to memo fee history
			if name != "" {
				dynProps.Set(name, value)
			}
			dynProps.SetMemoFeeHistory(
				dynProps.MemoFeeHistory() + fmt.Sprintf(",%d:%d", p.ExpirationTime, value))
		case 26: // ALLOW_TVM_CONSTANTINOPLE → enables ClearABIContract (48)
			if name != "" {
				dynProps.Set(name, value)
			}
			if value != 0 {
				dynProps.AddSystemContractAndSetPermission(48)
			}
		case 27: // ALLOW_SHIELDED_TRANSACTION → enables ShieldedTransferContract (51)
			if name != "" {
				if v, _ := dynProps.Get(name); v != 0 {
					break
				}
				dynProps.Set(name, value)
			}
			if value != 0 {
				dynProps.AddSystemContractAndSetPermission(51)
			}
		case 30: // ALLOW_CHANGE_DELEGATION → enables UpdateBrokerageContract (49)
			// java's ProposalService.ALLOW_CHANGE_DELEGATION saves the flag
			// AND adds permission 49 unconditionally — even when the proposal
			// value is 0 (the validator accepts 0|1). Mirror that.
			if name != "" {
				dynProps.Set(name, value)
			}
			dynProps.AddSystemContractAndSetPermission(49)
		case 44: // ALLOW_MARKET_TRANSACTION → enables MarketSellAsset (52), MarketCancelOrder (53)
			if nileMarketDisable {
				// Nile's post-VERSION_4_8_1 handler is intentionally unguarded and
				// always saves 0.
				if name != "" {
					dynProps.Set(name, 0)
				}
				dynProps.AddSystemContractAndSetPermission(52)
				dynProps.AddSystemContractAndSetPermission(53)
				break
			}
			// java guards on getAllowMarketTransaction()==0 and adds the
			// permission bits regardless of `value` (validator forces 1
			// anyway). Mirror that: only run on the first activation.
			if name != "" {
				if v, _ := dynProps.Get(name); v != 0 {
					break
				}
				dynProps.Set(name, value)
			}
			dynProps.AddSystemContractAndSetPermission(52)
			dynProps.AddSystemContractAndSetPermission(53)
		case 70: // UNFREEZE_DELAY_DAYS → enables FreezeBalanceV2 (54), UnfreezeBalanceV2 (55),
			// WithdrawExpireUnfreeze (56), DelegateResource (57), UnDelegateResource (58)
			if name != "" {
				dynProps.Set(name, value)
			}
			if value != 0 {
				dynProps.AddSystemContractAndSetPermission(54)
				dynProps.AddSystemContractAndSetPermission(55)
				dynProps.AddSystemContractAndSetPermission(56)
				dynProps.AddSystemContractAndSetPermission(57)
				dynProps.AddSystemContractAndSetPermission(58)
			}
		case 77: // ALLOW_CANCEL_ALL_UNFREEZE_V2 → enables CancelAllUnfreezeV2 (59)
			// java guards on getAllowCancelAllUnfreezeV2()==0; validator
			// forces value=1 so no separate value check is needed.
			if name != "" {
				if v, _ := dynProps.Get(name); v != 0 {
					break
				}
				dynProps.Set(name, value)
			}
			dynProps.AddSystemContractAndSetPermission(59)
		case 95: // ALLOW_TVM_PRAGUE → deploy TIP-2935 BlockHashHistory contract
			if name != "" {
				dynProps.Set(name, value)
			}
			if value != 0 {
				deployHistoryBlockHash(statedb, dynProps)
			}
		default:
			if name == "" {
				continue
			}
			if isGuardedParam(paramID) {
				if v, _ := dynProps.Get(name); v != 0 {
					continue
				}
			}
			dynProps.Set(name, value)
		}
	}
}

func orderedProposalKeys(p *rawdb.Proposal) []int64 {
	if p == nil || len(p.Parameters) == 0 {
		return nil
	}
	if len(p.ParameterOrder) == len(p.Parameters) {
		seen := make(map[int64]struct{}, len(p.ParameterOrder))
		valid := true
		for _, k := range p.ParameterOrder {
			if _, ok := p.Parameters[k]; !ok {
				valid = false
				break
			}
			if _, dup := seen[k]; dup {
				valid = false
				break
			}
			seen[k] = struct{}{}
		}
		if valid {
			return p.ParameterOrder
		}
	}
	return sortedKeys(p.Parameters)
}

func sortedKeys(m map[int64]int64) []int64 {
	keys := make([]int64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// Simple insertion sort for small maps
	for i := 1; i < len(keys); i++ {
		for j := i; j > 0 && keys[j] < keys[j-1]; j-- {
			keys[j], keys[j-1] = keys[j-1], keys[j]
		}
	}
	return keys
}
