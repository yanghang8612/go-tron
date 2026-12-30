package actuator

import (
	"math"
	"math/big"
	"math/bits"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/params"
)

// computeEnergyIncrease ports java-tron ResourceProcessor.increase (V1, the
// supportUnfreezeDelay path) and increaseV2 (the supportAllowCancelAllUnfreezeV2
// path) for the ENERGY resource.
//
// Given the account's stored window (raw field + optimized flag) and a
// (lastUsage, usage, lastTime, now) tuple, it returns the new energy usage and
// the new stored window (raw + optimized). It is pure: the caller persists the
// results. `cancelAllV2` selects the increaseV2 (V2-units, optimized) path.
//
// The recovery formula and window-renormalization match java byte-for-byte;
// golden values are pinned in energy_window_divergence_test.go.
func computeEnergyIncrease(rawWindow int64, optimized bool, lastUsage, usage, lastTime, now int64, harden, cancelAllV2 bool) (newUsage, newRawWindow int64, newOptimized bool) {
	const precision = resourcePrecisionForEnergy
	windowSize := int64(params.WindowSizeSlots) // global default window (slots)
	oldWindowSize := windowSizeV1View(rawWindow, optimized)

	var averageLastUsage, averageUsage int64
	if harden {
		averageLastUsage = mulDivCeilInt64Exact(lastUsage, precision, oldWindowSize)
		averageUsage = mulDivCeilInt64Exact(usage, precision, windowSize)
	} else {
		averageLastUsage = divideCeilInt(lastUsage*precision, oldWindowSize)
		averageUsage = divideCeilInt(usage*precision, windowSize)
	}

	if lastTime != now {
		if lastTime+oldWindowSize > now {
			delta := now - lastTime
			decay := float64(oldWindowSize-delta) / float64(oldWindowSize)
			averageLastUsage = common.JavaMathRoundToInt64(float64(averageLastUsage) * decay)
		} else {
			averageLastUsage = 0
		}
	}

	newUsage = energyGetUsage2(averageLastUsage, oldWindowSize, averageUsage, windowSize, harden)
	remainUsage := energyGetUsage1(averageLastUsage, oldWindowSize, harden)

	if cancelAllV2 {
		if remainUsage == 0 {
			return newUsage, windowSize * params.WindowSizePrecision, true
		}
		oldWindowSizeV2 := windowSizeV2View(rawWindow, optimized)
		remainWindowSize := oldWindowSizeV2 - (now-lastTime)*params.WindowSizePrecision
		var nw int64
		if harden {
			nw = mulAddMulDivInt64Exact(
				remainUsage, remainWindowSize,
				usage, windowSize*params.WindowSizePrecision,
				newUsage, true, "energy divideCeil",
			)
		} else {
			nw = divideCeilInt(
				remainUsage*remainWindowSize+usage*windowSize*params.WindowSizePrecision, newUsage)
		}
		if maxWindow := windowSize * params.WindowSizePrecision; nw > maxWindow {
			nw = maxWindow
		}
		return newUsage, nw, true
	}

	// V1 (increase) path.
	if remainUsage == 0 {
		return newUsage, windowSize, optimized
	}
	remainWindowSize := oldWindowSize - (now - lastTime)
	var nw int64
	if harden {
		nw = mulAddMulDivInt64Exact(
			remainUsage, remainWindowSize,
			usage, windowSize,
			newUsage, false, "energy window size",
		)
	} else {
		nw = (remainUsage*remainWindowSize + usage*windowSize) / newUsage
	}
	return newUsage, nw, optimized
}

// computeEnergyIncreaseGlobal ports java-tron ResourceProcessor.increase(lastUsage,
// usage, lastTime, now) — the 4-arg overload that runs over the GLOBAL windowSize
// (WINDOW_SIZE_MS / BLOCK_INTERVAL = 28800 slots) with no per-account window. This
// is the pre-Stake-2.0 (supportUnfreezeDelay == false) recovery/settle formula:
// EnergyProcessor.useEnergy calls increase(usage,0,…) to recover, then
// increase(R,energy,now,now) to add — both reduce to this helper.
//
// It is the precision-averaging formula (divideCeil*PRECISION + round(decay) +
// getUsage), NOT the plain truncate gtron used before; the truncate drifted ~1
// unit per recovered block, compounding to a consensus fork on busy contracts
// (see project_pre_stake2_energy_recovery_drift). It degenerates from
// computeEnergyIncrease with rawWindow==0 (oldWindowSize==windowSize==28800), so
// newUsage == getUsage(averageLastUsage+averageUsage, 28800) == java's increase.
// The recomputed window is discarded — the global window is never persisted
// per-account before Stake 2.0.
func computeEnergyIncreaseGlobal(lastUsage, usage, lastTime, now int64, harden bool) int64 {
	return computeEnergyIncreaseInWindow(lastUsage, usage, lastTime, now, params.WindowSizeSlots, harden)
}

// Recovery reads the account window without recomputing a merged window.
func computeEnergyIncreaseInWindow(lastUsage, usage, lastTime, now, windowSize int64, harden bool) int64 {
	const precision = resourcePrecisionForEnergy
	var averageLastUsage, averageUsage int64
	if harden {
		averageLastUsage = mulDivCeilInt64Exact(lastUsage, precision, windowSize)
		averageUsage = mulDivCeilInt64Exact(usage, precision, windowSize)
	} else {
		averageLastUsage = divideCeilInt(lastUsage*precision, windowSize)
		averageUsage = divideCeilInt(usage*precision, windowSize)
	}
	if lastTime != now {
		if lastTime+windowSize > now {
			delta := now - lastTime
			decay := float64(windowSize-delta) / float64(windowSize)
			averageLastUsage = common.JavaMathRoundToInt64(float64(averageLastUsage) * decay)
		} else {
			averageLastUsage = 0
		}
	}
	return energyGetUsage1(averageLastUsage+averageUsage, windowSize, harden)
}

// windowSizeV1View mirrors AccountCapsule.getWindowSize(ENERGY) on a raw field.
func windowSizeV1View(raw int64, optimized bool) int64 {
	if raw == 0 {
		return params.WindowSizeSlots
	}
	if optimized {
		if raw < params.WindowSizePrecision {
			return params.WindowSizeSlots
		}
		return raw / params.WindowSizePrecision
	}
	return raw
}

// windowSizeV2View mirrors AccountCapsule.getWindowSizeV2(ENERGY) on a raw field.
func windowSizeV2View(raw int64, optimized bool) int64 {
	if raw == 0 {
		return params.WindowSizeSlots * params.WindowSizePrecision
	}
	if optimized {
		return raw
	}
	return raw * params.WindowSizePrecision
}

func divideCeilInt(num, den int64) int64 {
	q := num / den
	if num%den > 0 {
		q++
	}
	return q
}

// energyGetUsage1 mirrors java ResourceProcessor.getUsage(usage, windowSize).
func energyGetUsage1(usage, windowSize int64, harden bool) int64 {
	if harden {
		return mulDivInt64Exact(usage, windowSize, resourcePrecisionForEnergy, "energy usage")
	}
	return usage * windowSize / resourcePrecisionForEnergy
}

// energyGetUsage2 mirrors java getUsage(oldUsage, oldWindowSize, newUsage, newWindowSize).
func energyGetUsage2(oldUsage, oldWindowSize, newUsage, newWindowSize int64, harden bool) int64 {
	if harden {
		return mulAddMulDivInt64Exact(
			oldUsage, oldWindowSize,
			newUsage, newWindowSize,
			resourcePrecisionForEnergy, false, "combined energy usage",
		)
	}
	return (oldUsage*oldWindowSize + newUsage*newWindowSize) / resourcePrecisionForEnergy
}

// mulDivInt64Exact computes exact trunc((a*b)/c) with zero heap allocations on
// the common non-negative 128-bit fast path, falling back to big.Int +
// common.BigInt64Exact on any edge case (negative operands,
// overflow) so panic and arithmetic behavior match Java BigInteger bit-for-bit.
func mulDivInt64Exact(a, b, c int64, op string) int64 {
	if c == 0 {
		panic(&common.ArithmeticOverflowError{Operation: op + " division by zero"})
	}
	if a >= 0 && b >= 0 && c > 0 {
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		if hi < uint64(c) {
			q, _ := bits.Div64(hi, lo, uint64(c))
			if q <= math.MaxInt64 {
				return int64(q)
			}
		}
	}
	n := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	n.Quo(n, big.NewInt(c))
	return common.BigInt64Exact(n, op)
}

// mulDivCeilInt64Exact computes exact ceil((a*b)/c) matching divideCeilBigInt
// with zero heap allocations on the non-negative 128-bit fast path.
func mulDivCeilInt64Exact(a, b, c int64) int64 {
	if a >= 0 && b >= 0 && c > 0 {
		hi, lo := bits.Mul64(uint64(a), uint64(b))
		if hi < uint64(c) {
			q, rem := bits.Div64(hi, lo, uint64(c))
			if rem > 0 {
				if q < math.MaxInt64 {
					return int64(q + 1)
				}
			} else if q <= math.MaxInt64 {
				return int64(q)
			}
		}
	}
	return divideCeilBigInt(new(big.Int).Mul(big.NewInt(a), big.NewInt(b)), big.NewInt(c))
}

// mulAddMulDivInt64Exact computes exact (a*b + c*d) / den (with optional ceil
// rounding) using 128-bit math/bits arithmetic on the common non-negative fast
// path and falling back to big.Int + common.BigInt64Exact on any edge case.
func mulAddMulDivInt64Exact(a, b, c, d, den int64, ceil bool, op string) int64 {
	if a >= 0 && b >= 0 && c >= 0 && d >= 0 && den > 0 {
		hi1, lo1 := bits.Mul64(uint64(a), uint64(b))
		hi2, lo2 := bits.Mul64(uint64(c), uint64(d))
		lo, carry := bits.Add64(lo1, lo2, 0)
		hi, overflow := bits.Add64(hi1, hi2, carry)
		if overflow == 0 && hi < uint64(den) {
			q, rem := bits.Div64(hi, lo, uint64(den))
			if ceil && rem > 0 {
				if q < math.MaxInt64 {
					return int64(q + 1)
				}
			} else if q <= math.MaxInt64 {
				return int64(q)
			}
		}
	}
	bi := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(a), big.NewInt(b)),
		new(big.Int).Mul(big.NewInt(c), big.NewInt(d)),
	)
	if ceil {
		return divideCeilBigInt(bi, big.NewInt(den))
	}
	return common.BigInt64Exact(new(big.Int).Quo(bi, big.NewInt(den)), op)
}
