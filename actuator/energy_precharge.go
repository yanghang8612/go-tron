package actuator

import (
	"fmt"
	"math/big"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// energyPreCharge captures the inputs java-tron's EnergyProcessor.resetAccountUsage
// needs to undo the pre-VM energy pre-charge after execution. The fields mirror the
// java receipt's caller/origin energy bookkeeping:
//
//	r            -> receipt.{Caller,Origin}EnergyUsage      (recovered usage at `now`)
//	sizeV1/sizeV2-> receipt.{Caller,Origin}EnergyWindowSize{,V2} (recovered window views)
//	merged       -> receipt.{Caller,Origin}EnergyMergedUsage (usage after the pre-charge increase)
//	mergedSizeV1 -> receipt.{Caller,Origin}EnergyMergedWindowSize
//	mergedSizeV2 -> receipt.{Caller,Origin}EnergyMergedWindowSizeV2
//
// old* hold the pristine state captured before the pre-charge so a reverted VM (where
// java never commits rootRepository and skips resetAccountUsage) discards the charge.
type energyPreCharge struct {
	addr         common.Address
	r            int64
	sizeV1       int64
	sizeV2       int64
	merged       int64
	mergedSizeV1 int64
	mergedSizeV2 int64
	oldUsage     int64
	oldRawWindow int64
	oldOptimized bool
	oldTime      int64
}

// preChargeEnergyUsage mirrors the `if (allowTvmFreezeV2())` pre-charge block in
// java-tron VMActuator.getAccountEnergyLimitWithFixRatio /
// getTotalEnergyLimitWithFixRatio, executed BEFORE VM.play:
//
//	energyProcessor.updateUsage(account);                 // recover usage -> now (R)
//	account.setLatestConsumeTimeForEnergy(now);
//	account.setEnergyUsage(energyProcessor.increase(account, ENERGY,
//	    account.getEnergyUsage(), charge, now, now));      // merge in `charge`
//	rootRepository.updateAccount(account);                 // persist into VM-visible state
//
// `charge` is min(leftFrozenEnergy, energyFromFeeLimit) for the caller, or the origin's
// creatorEnergyLimit for the split path. Persisting the merged usage means a contract
// that reads this account's own energy usage mid-VM (via the staking-query precompiles)
// sees the charged value, exactly as java does. The pre-charge is recorded on `result`
// and undone by restoreEnergyPreCharges after the VM.
func preChargeEnergyUsage(ctx *Context, addr common.Address, charge int64, result *Result) {
	if ctx == nil || ctx.DynProps == nil || result == nil {
		return
	}
	// Gate identical to java VMConfig.allowTvmFreezeV2() (ConfigLoader sets it from
	// DynamicPropertiesStore.supportUnfreezeDelay()).
	if !ctx.DynProps.SupportUnfreezeDelay() {
		return
	}
	acct, _ := accountEnergyResourceView(ctx.State, ctx.DynProps, addr)
	if acct == nil {
		return
	}
	now := ctx.ResourceTime()
	oldUsage := ctx.State.GetEnergyUsage(addr)
	oldTime := ctx.State.GetLatestConsumeTimeForEnergy(addr)
	oldRaw, oldOpt := acct.RawEnergyWindowSize(), acct.EnergyWindowOptimized()
	harden := ctx.DynProps.AllowHardenResourceCalculation()
	cancelAllV2 := ctx.DynProps.SupportCancelAllUnfreezeV2()

	// Step 1 — java EnergyProcessor.updateUsage: recover usage to `now`.
	r, rRaw, rOpt := computeEnergyIncrease(oldRaw, oldOpt, oldUsage, 0, oldTime, now, harden, cancelAllV2)
	// Step 2 — java increase(account, ENERGY, R, charge, now, now): merge in the charge.
	merged, mRaw, mOpt := computeEnergyIncrease(rRaw, rOpt, r, charge, now, now, harden, cancelAllV2)

	result.energyPreCharges = append(result.energyPreCharges, energyPreCharge{
		addr:         addr,
		r:            r,
		sizeV1:       windowSizeV1View(rRaw, rOpt),
		sizeV2:       windowSizeV2View(rRaw, rOpt),
		merged:       merged,
		mergedSizeV1: windowSizeV1View(mRaw, mOpt),
		mergedSizeV2: windowSizeV2View(mRaw, mOpt),
		oldUsage:     oldUsage,
		oldRawWindow: oldRaw,
		oldOptimized: oldOpt,
		oldTime:      oldTime,
	})

	if !result.hasEnergyPreChargeSnap {
		result.energyPreChargeSnap = ctx.State.Snapshot()
		result.hasEnergyPreChargeSnap = true
	}
	ctx.State.SetEnergyUsage(addr, merged)
	ctx.State.SetEnergyWindow(addr, mRaw, mOpt)
	ctx.State.SetLatestConsumeTimeForEnergy(addr, now)
}

// restoreEnergyPreCharges undoes every pre-charge recorded on `result` after the VM,
// mirroring java-tron TransactionTrace.pay():
//
//   - SUCCESS with a positive energy bill (java commits rootRepository, then calls
//     resetAccountUsage and useEnergy): subtract the pre-charge's area contribution
//     from the CURRENT post-VM usage, preserving any resource change made by the VM.
//   - SUCCESS with zero total energy: retain the committed pre-charge. This is the
//     java-tron live-chain result for a zero-op CreateSmartContract (Nile 35,838,079):
//     the reset/finalization ordering around ReceiptCapsule's zero-energy early
//     return leaves the merged usage/window as the persisted account state.
//   - REVERT / exception / OOE (java never commits rootRepository and skips
//     resetAccountUsage): discard the pre-charge entirely — restore the pristine state.
//
// Either way the post-VM energy settle (PayEnergyBill) is left byte-identical to the
// no-pre-charge path, so the final on-chain energy_usage is unchanged.
func restoreEnergyPreCharges(ctx *Context, result *Result) {
	if ctx == nil || result == nil || len(result.energyPreCharges) == 0 {
		return
	}
	success := result.ContractRet == int32(corepb.Transaction_Result_SUCCESS)
	if !success {
		// Discard: java's rootRepository was never committed. RevertToSnapshot
		// removes the pre-charge journal entries so failed 0-energy triggers do
		// not refresh origin/caller leaves in JavaAccountStateRoot.
		if result.hasEnergyPreChargeSnap {
			ctx.State.RevertToSnapshot(result.energyPreChargeSnap)
			result.hasEnergyPreChargeSnap = false
			result.energyPreCharges = nil
			return
		}
	}
	allowOpt := ctx.DynProps != nil && ctx.DynProps.AllowTvmResourceOptimization()
	if !allowOpt && success && result.EnergyUsageTotal <= 0 {
		// Pre-TIP-945: payEnergyBill returns early on zero total energy without
		// storing the reset accounts, leaving the VM-visible merged pre-charge in
		// StateDB. When Proposal 104 (allow_tvm_resource_optimization) is active,
		// TransactionTrace.pay explicitly persists the reset accounts.
		result.energyPreCharges = nil
		return
	}
	cancelAllV2 := ctx.DynProps != nil && ctx.DynProps.SupportCancelAllUnfreezeV2()
	harden := ctx.DynProps != nil && ctx.DynProps.AllowHardenResourceCalculation()
	maxResetUsage := int64(0)
	if ctx.DynProps != nil {
		if limit := ctx.DynProps.TotalEnergyCurrentLimit(); limit > 0 {
			maxResetUsage = limit
		}
	}
	for _, pc := range result.energyPreCharges {
		if !success {
			// Discard: java's rootRepository was never committed.
			ctx.State.SetEnergyUsage(pc.addr, pc.oldUsage)
			ctx.State.SetEnergyWindow(pc.addr, pc.oldRawWindow, pc.oldOptimized)
			ctx.State.SetLatestConsumeTimeForEnergy(pc.addr, pc.oldTime)
			continue
		}
		acct, _ := accountEnergyResourceView(ctx.State, ctx.DynProps, pc.addr)
		if acct == nil {
			continue
		}
		currentUsage := ctx.State.GetEnergyUsage(pc.addr)
		currentSizeV1 := acct.EnergyWindowSize()
		currentOpt := acct.EnergyWindowOptimized()
		if cancelAllV2 {
			currentSizeV2 := acct.EnergyWindowSizeV2()
			var newSizeV2, newUsage int64
			if allowOpt {
				areaMerged := currentUsage > pc.merged || pc.mergedSizeV2 != currentSizeV2
				newSizeV2 = pc.sizeV2
				if areaMerged {
					newSizeV2 = currentSizeV2
				}
				if harden {
					newUsage = calcResetUsageHardened(
						currentUsage, currentSizeV2, pc.merged, pc.mergedSizeV2,
						pc.r, pc.sizeV2, newSizeV2, maxResetUsage)
				} else {
					if newSizeV2 == 0 {
						panic(&common.ArithmeticOverflowError{Operation: "resetAccountUsageV2: divide by zero"})
					}
					newArea := currentUsage*currentSizeV2 - (pc.merged*pc.mergedSizeV2 - pc.r*pc.sizeV2)
					newUsage = newArea / newSizeV2
					if newUsage < 0 {
						newUsage = 0
					}
					checkResetEnergyUsageInt64(newUsage, maxResetUsage)
				}
			} else {
				newArea := currentUsage*currentSizeV1 - (pc.merged*pc.mergedSizeV1 - pc.r*pc.sizeV1)
				newSizeV1 := pc.sizeV1
				newSizeV2 = pc.sizeV2
				if pc.mergedSizeV1 != currentSizeV1 {
					newSizeV1 = currentSizeV1
					newSizeV2 = currentSizeV2
				}
				newUsage = newArea / newSizeV1
				if newUsage < 0 {
					newUsage = 0
				}
			}
			ctx.State.SetEnergyUsage(pc.addr, newUsage)
			if newUsage == 0 {
				ctx.State.SetEnergyWindow(pc.addr, 0, true)
			} else {
				ctx.State.SetEnergyWindow(pc.addr, newSizeV2, true)
			}
			continue
		}
		// V1 path (before allow_cancel_all_unfreeze_v2).
		var newSizeV1, newUsage int64
		if allowOpt {
			areaMerged := currentUsage > pc.merged || pc.mergedSizeV1 != currentSizeV1
			newSizeV1 = pc.sizeV1
			if areaMerged {
				newSizeV1 = currentSizeV1
			}
			if harden {
				newUsage = calcResetUsageHardened(
					currentUsage, currentSizeV1, pc.merged, pc.mergedSizeV1,
					pc.r, pc.sizeV1, newSizeV1, maxResetUsage)
			} else {
				if newSizeV1 == 0 {
					panic(&common.ArithmeticOverflowError{Operation: "resetAccountUsage: divide by zero"})
				}
				newArea := currentUsage*currentSizeV1 - (pc.merged*pc.mergedSizeV1 - pc.r*pc.sizeV1)
				newUsage = newArea / newSizeV1
				if newUsage < 0 {
					newUsage = 0
				}
				checkResetEnergyUsageInt64(newUsage, maxResetUsage)
			}
		} else {
			newArea := currentUsage*currentSizeV1 - (pc.merged*pc.mergedSizeV1 - pc.r*pc.sizeV1)
			newSizeV1 = pc.sizeV1
			if pc.mergedSizeV1 != currentSizeV1 {
				newSizeV1 = currentSizeV1
			}
			newUsage = newArea / newSizeV1
			if newUsage < 0 {
				newUsage = 0
			}
		}
		ctx.State.SetEnergyUsage(pc.addr, newUsage)
		if newUsage == 0 {
			ctx.State.SetEnergyWindow(pc.addr, 0, currentOpt)
		} else {
			ctx.State.SetEnergyWindow(pc.addr, newSizeV1, currentOpt)
		}
	}
	result.energyPreCharges = nil
}

// calcResetUsageHardened mirrors java-tron EnergyProcessor.calcResetUsageHardened
// (TIP-945): exact arbitrary-precision area subtraction with a post-division cap
// at max(0, totalEnergyCurrentLimit).
func calcResetUsageHardened(currentUsage, currentSize, mergedUsage, mergedSize, usage, size, newSize, maxUsage int64) int64 {
	curArea := new(big.Int).Mul(big.NewInt(currentUsage), big.NewInt(currentSize))
	mergedArea := new(big.Int).Mul(big.NewInt(mergedUsage), big.NewInt(mergedSize))
	origArea := new(big.Int).Mul(big.NewInt(usage), big.NewInt(size))
	delta := mergedArea.Sub(mergedArea, origArea)
	newArea := curArea.Sub(curArea, delta)
	if newArea.Sign() <= 0 {
		return 0
	}
	if newSize == 0 {
		panic(&common.ArithmeticOverflowError{Operation: "calcResetUsageHardened: divide by zero"})
	}
	q := newArea.Quo(newArea, big.NewInt(newSize))
	if q.Cmp(big.NewInt(maxUsage)) > 0 {
		panic(&common.ArithmeticOverflowError{Operation: fmt.Sprintf("resetAccountUsage: energy usage exceeds limit %s > %d", q.String(), maxUsage)})
	}
	return common.BigInt64Exact(q, "calcResetUsageHardened")
}

func checkResetEnergyUsageInt64(newUsage, maxUsage int64) {
	if newUsage > maxUsage {
		panic(&common.ArithmeticOverflowError{Operation: fmt.Sprintf("resetAccountUsage: energy usage exceeds limit %d > %d", newUsage, maxUsage)})
	}
}
