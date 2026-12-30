package core

import (
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// availableAccountEnergy returns this account's share of the global energy
// pool, mirroring java-tron's EnergyProcessor.calculateGlobalEnergyLimit.
// Uses total_energy_current_limit (which is dynamically adjusted when
// adaptive energy is active) rather than the static total_energy_limit.
func availableAccountEnergy(acct *types.Account, dp *state.DynamicProperties) int64 {
	if acct == nil {
		return 0
	}
	frozen := frozenForEnergy(acct)

	totalWeight := dp.TotalEnergyWeight()
	totalLimit := dp.TotalEnergyCurrentLimit()
	harden := dp.AllowHardenResourceCalculation()

	if dp.UnfreezeDelayDays() > 0 {
		if totalWeight == 0 {
			return 0
		}
		return calculateGlobalResourceLimitV2(frozen, totalLimit, totalWeight, harden)
	}
	if frozen < trxPrecision {
		return 0
	}
	if dp.AllowNewReward() && totalWeight <= 0 {
		return 0
	}
	// Legacy energy weights may be zero. Java narrows the resulting
	// floating point infinity or NaN to long.
	return calculateGlobalResourceLimitV1(frozen, totalLimit, totalWeight, harden && totalWeight != 0)
}

// frozenForNet sums the frozen balances that contribute to an account's net
// (bandwidth) limit, matching availableAccountNet's java
// AccountCapsule.getAllFrozenBalanceForBandwidth sources.
func frozenForNet(acct *types.Account) int64 {
	if acct == nil {
		return 0
	}
	return acct.TotalFrozenBandwidth() +
		acct.AcquiredDelegatedFrozenBandwidth() +
		acct.GetFrozenV2Amount(corepb.ResourceCode_BANDWIDTH) +
		acct.AcquiredDelegatedFrozenV2BalanceForBandwidth()
}

// frozenForEnergy sums the frozen balances that contribute to an account's
// energy limit, matching availableAccountEnergy's frozen sources.
func frozenForEnergy(acct *types.Account) int64 {
	if acct == nil {
		return 0
	}
	return acct.FrozenEnergyAmount() +
		acct.AcquiredDelegatedFrozenEnergy() +
		acct.GetFrozenV2Amount(corepb.ResourceCode_ENERGY) +
		acct.AcquiredDelegatedFrozenV2BalanceForEnergy()
}

// ResourceProcessor handles bandwidth and energy consumption/recovery.
type ResourceProcessor struct {
	statedb *state.StateDB
}

// NewResourceProcessor creates a new ResourceProcessor.
func NewResourceProcessor(statedb *state.StateDB) *ResourceProcessor {
	return &ResourceProcessor{statedb: statedb}
}

// RecoverBandwidth applies sliding window recovery to frozen bandwidth usage.
func (r *ResourceProcessor) RecoverBandwidth(addr tcommon.Address, now int64) {
	oldUsage := r.statedb.GetNetUsage(addr)
	lastTime := r.statedb.GetLatestConsumeTime(addr)
	newUsage := r.recoverAccountUsage(addr, oldUsage, lastTime, now, corepb.ResourceCode_BANDWIDTH)
	if newUsage != oldUsage {
		r.statedb.SetNetUsage(addr, newUsage)
	}
}

// RecoverFreeBandwidth applies sliding window recovery to free bandwidth usage.
func (r *ResourceProcessor) RecoverFreeBandwidth(addr tcommon.Address, now int64) {
	oldUsage := r.statedb.GetFreeNetUsage(addr)
	lastTime := r.statedb.GetLatestConsumeFreeTime(addr)
	newUsage := r.recoverAccountUsage(addr, oldUsage, lastTime, now, corepb.ResourceCode_BANDWIDTH)
	if newUsage != oldUsage {
		r.statedb.SetFreeNetUsage(addr, newUsage)
	}
}

// RecoverEnergy applies sliding window recovery to energy usage.
func (r *ResourceProcessor) RecoverEnergy(addr tcommon.Address, now int64) {
	oldUsage := r.statedb.GetEnergyUsage(addr)
	lastTime := r.statedb.GetLatestConsumeTimeForEnergy(addr)
	newUsage := r.recoverAccountUsage(addr, oldUsage, lastTime, now, corepb.ResourceCode_ENERGY)
	if newUsage != oldUsage {
		r.statedb.SetEnergyUsage(addr, newUsage)
	}
}

// Recovery reads the current account window without advancing it. Both
// bandwidth counters use the BANDWIDTH window, expressed in slots.
func (r *ResourceProcessor) recoverAccountUsage(addr tcommon.Address, usage, last, now int64, resource corepb.ResourceCode) int64 {
	acct := r.statedb.GetAccount(addr)
	if acct == nil || usage == 0 {
		return 0
	}
	window := acct.NetWindowSize()
	if resource == corepb.ResourceCode_ENERGY {
		window = acct.EnergyWindowSize()
	}
	if dp := r.statedb.DynamicProperties(); dp != nil && dp.AllowHardenResourceCalculation() {
		return increaseHardened(usage, 0, last, now, window)
	}
	return increase(usage, 0, last, now, window)
}

// recoverUsage computes new usage after sliding window recovery.
func recoverUsage(oldUsage int64, lastTime int64, now int64) int64 {
	return recoverUsageWithHarden(oldUsage, lastTime, now, false)
}

func recoverUsageForDP(oldUsage, lastTime, now int64, dp *state.DynamicProperties) int64 {
	return recoverUsageWithHarden(oldUsage, lastTime, now, dp != nil && dp.AllowHardenResourceCalculation())
}

func recoverUsageWithHarden(oldUsage, lastTime, now int64, harden bool) int64 {
	if oldUsage == 0 {
		return 0
	}
	windowSize := int64(params.WindowSizeSlots)
	// java ResourceProcessor.increase(oldUsage, 0, lastTime, now, windowSize):
	// computes divideCeil(oldUsage * precision, windowSize) BEFORE checking
	// lastTime != now, and routes negative usage and negative elapsed time
	// through the exact same precision-averaging formula (no early shortcuts).
	if harden {
		return increaseHardened(oldUsage, 0, lastTime, now, windowSize)
	}
	return increase(oldUsage, 0, lastTime, now, windowSize)
}

// increaseGlobalUsageForDP mirrors java-tron's second equal-time
// ResourceProcessor.increase(recovered, cost, now, now, windowSize) performed
// when persisting successful global-window bandwidth charges.
func increaseGlobalUsageForDP(lastUsage, cost int64, dp *state.DynamicProperties) int64 {
	windowSize := int64(params.WindowSizeSlots)
	if dp != nil && dp.AllowHardenResourceCalculation() {
		return increaseHardened(lastUsage, cost, 0, 0, windowSize)
	}
	return increase(lastUsage, cost, 0, 0, windowSize)
}

func calculateGlobalResourceLimitV1(frozen, totalLimit, totalWeight int64, harden bool) int64 {
	weight := frozen / trxPrecision
	if !harden {
		return tcommon.JavaDoubleToInt64(float64(weight) * (float64(totalLimit) / float64(totalWeight)))
	}
	return tcommon.MulDivInt64Exact(weight, totalLimit, totalWeight, "resource multiply/divide")
}

func calculateGlobalResourceLimitV2(frozen, totalLimit, totalWeight int64, harden bool) int64 {
	if !harden {
		weight := float64(frozen) / float64(trxPrecision)
		return tcommon.JavaDoubleToInt64(weight * (float64(totalLimit) / float64(totalWeight)))
	}
	return tcommon.MulDivMulInt64Exact(frozen, totalLimit, trxPrecision, totalWeight, "resource multiply/divide")
}
