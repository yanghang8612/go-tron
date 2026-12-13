package core

import (
	"encoding/binary"
	"math"
	"math/big"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// newNetWindowDynProps builds a DynamicProperties for the bandwidth-window tests:
// total_net_weight=1 (so a 1-TRX freeze yields a limit far above the test costs),
// plus the Stake-2.0 gates as requested.
func newNetWindowDynProps(unfreezeDelay, cancelAllV2 bool) *state.DynamicProperties {
	dp := state.NewDynamicProperties()
	dp.SetTotalNetWeight(1)
	if unfreezeDelay {
		dp.SetUnfreezeDelayDays(14) // SupportUnfreezeDelay
	}
	if cancelAllV2 {
		dp.SetAllowCancelAllUnfreezeV2(true) // -> SupportCancelAllUnfreezeV2 (with unfreeze delay)
	}
	return dp
}

// Golden tests for the per-account bandwidth (NET) recovery window, ported from
// java-tron BandwidthProcessor/ResourceProcessor. The window math is shared with
// the ENERGY path (actuator/energy_window.go), so the pinned oracle values are
// the same java-CI-enforced numbers used there:
//   - V1 / V2 settle: org.tron.core.EnergyProcessorTest.testUseEnergyInWindowSizeV2.
//   - single-step settle (the shape bandwidth useAccountNet uses — one
//     increase(ac, BANDWIDTH, usage, bytes, lastTime, now), no VM pre-charge):
//     java-verified, corretto-17, 2026-05-20.

// TestComputeResourceIncrease_V2MatchesJavaGolden replicates java
// EnergyProcessorTest scenario 2 (supportAllowCancelAllUnfreezeV2 ON): start
// usage=70021176, window=300 (V1, optimized=false), apply 1001 settle increments
// of 2345 at lastTime==now==9999. java: usage=72368521, windowSizeV2=1224919,
// optimized=true. Identical to the energy port because the window math is
// resource-agnostic.
func TestComputeResourceIncrease_V2MatchesJavaGolden(t *testing.T) {
	rawWindow, optimized := int64(300), false
	usage := int64(70_021_176)
	const now = int64(9_999)
	const cancelAllV2 = true
	for i := 0; i < 1001; i++ {
		usage, rawWindow, optimized = computeResourceIncrease(rawWindow, optimized, usage, 2345, now, now, false, cancelAllV2)
	}
	if usage != 72_368_521 {
		t.Fatalf("net usage = %d, want 72368521 (java golden)", usage)
	}
	if rawWindow != 1_224_919 {
		t.Fatalf("windowSizeV2 = %d, want 1224919 (java golden)", rawWindow)
	}
	if !optimized {
		t.Fatalf("optimized = false, want true (V2 path sets optimized)")
	}
}

// TestComputeResourceIncrease_V1MatchesJavaGolden — scenario 1 (supportUnfreezeDelay
// ON, cancelAllV2 OFF): same start, 1001 increments. java: usage=72368521,
// windowSize=300, optimized=false.
func TestComputeResourceIncrease_V1MatchesJavaGolden(t *testing.T) {
	rawWindow, optimized := int64(300), false
	usage := int64(70_021_176)
	const now = int64(9_999)
	const cancelAllV2 = false
	for i := 0; i < 1001; i++ {
		usage, rawWindow, optimized = computeResourceIncrease(rawWindow, optimized, usage, 2345, now, now, false, cancelAllV2)
	}
	if usage != 72_368_521 {
		t.Fatalf("net usage = %d, want 72368521 (java golden)", usage)
	}
	if rawWindow != 300 {
		t.Fatalf("windowSize = %d, want 300 (java golden)", rawWindow)
	}
	if optimized {
		t.Fatalf("optimized = true, want false (V1 path leaves optimized untouched)")
	}
}

// TestComputeResourceIncrease_RecoveryEquivalence pins the equivalence the
// bandwidth limit check relies on: computeResourceIncrease(..., usage=0, ...).
// newUsage equals java recovery(ac, BANDWIDTH, usage, lastTime, now) ==
// increase(usage, 0, lastTime, now, oldWindowSize). With usage==0 the V1/V2 window
// branches differ but newUsage (== remainUsage) is identical.
func TestComputeResourceIncrease_RecoveryEquivalence(t *testing.T) {
	// V2 optimized window, 7155 slots elapsed.
	recV2, _, _ := computeResourceIncrease(14_400_000, true, 1_000_000, 0, 9_999, 17_154, false, true)
	recV1, _, _ := computeResourceIncrease(14_400_000, true, 1_000_000, 0, 9_999, 17_154, false, false)
	if recV2 != recV1 {
		t.Fatalf("recovery diverges by window mode: V2=%d V1=%d (usage==0 must match)", recV2, recV1)
	}
	// no decay at lastTime==now; full decay once delta >= window.
	if got, _, _ := computeResourceIncrease(0, false, 852_710_572, 0, 5, 5, false, false); got != 852_710_572 {
		t.Fatalf("recovery(delta=0) = %d, want 852710572 (no decay)", got)
	}
	if got, _, _ := computeResourceIncrease(0, false, 852_710_572, 0, 0, 28_800, false, false); got != 0 {
		t.Fatalf("recovery(delta>=window) = %d, want 0 (fully decayed)", got)
	}
}

// TestChargeStakedNet_PerAccountWindow_SingleStepGolden drives the real bandwidth
// settle entry point through the Stake-2.0 (supportUnfreezeDelay + cancelAllV2)
// regime with a pre-existing non-default V2 window and elapsed time. Bandwidth
// settles single-step (one increase(ac, BANDWIDTH, usage, bytes, lastTime, now)),
// matching java's BandwidthProcessor.useAccountNet — the same arithmetic as the
// energy FAILURE single-step golden: usage 1_000_000 + 50_000 over a 14_400_000
// (V2) window 7155 slots later -> net_usage 553_125, net_window 9_193_462 (V2).
func TestChargeStakedNet_PerAccountWindow_SingleStepGolden(t *testing.T) {
	statedb := newTestState(t)
	dynProps := newNetWindowDynProps(true, true)

	addr := testProcessorAddr(1)
	statedb.CreateAccount(addr, corepb.AccountType_Normal)
	statedb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 1_000_000) // weight -> limit >> cost
	statedb.SetNetUsage(addr, 1_000_000)
	statedb.SetLatestConsumeTime(addr, 9_999)
	statedb.GetAccount(addr).SetNewNetWindowSizeV2(14_400_000)

	const now = int64(9_999 + 7_155)
	if ok := chargeStakedNet(statedb, dynProps, addr, 50_000, now); !ok {
		t.Fatal("chargeStakedNet returned false; stake should cover the cost")
	}
	if got := statedb.GetNetUsage(addr); got != 553_125 {
		t.Fatalf("net_usage = %d, want 553125 (java single-step golden)", got)
	}
	after := statedb.GetAccount(addr)
	if got := after.RawNetWindowSize(); got != 9_193_462 {
		t.Fatalf("net_window_size = %d, want 9193462 (java single-step golden)", got)
	}
	if !after.NetWindowOptimized() {
		t.Fatalf("net_window_optimized = false, want true")
	}
	if got := statedb.GetLatestConsumeTime(addr); got != now {
		t.Fatalf("latest_consume_time = %d, want %d", got, now)
	}
}

// TestChargeStakedNet_FeedForward proves the consensus-fork scenario: tx1 writes a
// per-account net_window; tx2, after the window-shaping recovery, recovers usage
// against THAT written window (not the global 28800 default). Before this fix the
// window was never tracked, so tx2 would decay over 28800 and store a different
// net_usage — a latent fork in the Stake-2.0 era.
func TestChargeStakedNet_FeedForward(t *testing.T) {
	statedb := newTestState(t)
	dynProps := newNetWindowDynProps(true, true)

	addr := testProcessorAddr(2)
	statedb.CreateAccount(addr, corepb.AccountType_Normal)
	statedb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 1_000_000)
	statedb.SetNetUsage(addr, 1_000_000)
	statedb.SetLatestConsumeTime(addr, 9_999)
	statedb.GetAccount(addr).SetNewNetWindowSizeV2(14_400_000)

	// tx1 at slot 17154 -> net_usage 553125, window 9_193_462 (per single-step golden).
	if ok := chargeStakedNet(statedb, dynProps, addr, 50_000, 17_154); !ok {
		t.Fatal("tx1 chargeStakedNet false")
	}
	w1 := statedb.GetAccount(addr).RawNetWindowSize()
	if w1 != 9_193_462 {
		t.Fatalf("after tx1: net_window = %d, want 9193462", w1)
	}

	// tx2 recovers tx1's usage against the WRITTEN window (~9193 slots), not 28800.
	now2 := int64(17_154 + 4_581) // ~half the written window
	if ok := chargeStakedNet(statedb, dynProps, addr, 0, now2); !ok {
		t.Fatal("tx2 chargeStakedNet false")
	}
	if w2 := statedb.GetAccount(addr).RawNetWindowSize(); w2 == 14_400_000 {
		t.Fatalf("tx2 left the original ingested window 14400000 — window not tracked")
	}
	got := statedb.GetNetUsage(addr)
	globalWindowResult := int64(553_125) * (28_800 - 4_581) / 28_800 // ~465k if global window (wrong)
	if got >= globalWindowResult {
		t.Fatalf("tx2 net_usage = %d; per-account window must decay faster than global (%d)", got, globalWindowResult)
	}
}

// TestChargeStakedNet_NonV2_GlobalWindowUnchanged confirms the pre-Stake-2.0 path
// is preserved: with SupportUnfreezeDelay off, chargeStakedNet keeps the global
// 28800-slot window recover+add and never writes net_window (matches java's
// static increase path). Starting usage 1_000_000, 7200 slots elapsed, +50_000:
// recover to 750_000 then add -> 800_000 (the round-input case where precision-
// averaging and truncate coincide), and net_window stays 0.
func TestChargeStakedNet_NonV2_GlobalWindowUnchanged(t *testing.T) {
	statedb := newTestState(t)
	dynProps := newNetWindowDynProps(false, false)

	addr := testProcessorAddr(3)
	statedb.CreateAccount(addr, corepb.AccountType_Normal)
	statedb.FreezeV1Bandwidth(addr, 1_000_000, 2_000_000)
	statedb.SetNetUsage(addr, 1_000_000)
	statedb.SetLatestConsumeTime(addr, 1_000_000-7_200)

	if ok := chargeStakedNet(statedb, dynProps, addr, 50_000, 1_000_000); !ok {
		t.Fatal("chargeStakedNet false")
	}
	if got := statedb.GetNetUsage(addr); got != 800_000 {
		t.Fatalf("non-V2 net_usage = %d, want 800000 (global window preserved)", got)
	}
	if got := statedb.GetAccount(addr).RawNetWindowSize(); got != 0 {
		t.Fatalf("non-V2 path wrote net_window_size = %d, want 0 (must stay untouched)", got)
	}
}

// refJavaResourceIncrease is an independent big.Int implementation of Java's
// ResourceProcessor.increase / increaseV2 (never calling production
// prepareResourceWindowDecay / finishResourceIncrease / computeResourceIncrease).
func refJavaResourceIncrease(rawWindow int64, opt bool, lastUsage, usage, lastTime, now int64, harden, cancelAllV2 bool) (newUsage, newRaw int64, newOpt bool) {
	const prec = int64(1_000_000)
	const winSlots = int64(params.WindowSizeSlots)
	const winPrec = int64(params.WindowSizePrecision)

	oldWin := rawWindow
	if rawWindow == 0 {
		oldWin = winSlots
	} else if opt {
		if rawWindow < winPrec {
			oldWin = winSlots
		} else {
			oldWin = rawWindow / winPrec
		}
	}
	oldWinV2 := rawWindow
	if rawWindow == 0 {
		oldWinV2 = winSlots * winPrec
	} else if !opt {
		oldWinV2 = rawWindow * winPrec
	}

	divCeilBig := func(num *big.Int, den int64) int64 {
		q, r := new(big.Int).QuoRem(num, big.NewInt(den), new(big.Int))
		v := q.Int64()
		if r.Sign() > 0 {
			v++
		}
		return v
	}
	divCeilInt := func(n, d int64) int64 {
		q, r := n/d, n%d
		if r > 0 {
			return q + 1
		}
		return q
	}

	var avgLast int64
	if harden {
		avgLast = divCeilBig(new(big.Int).Mul(big.NewInt(lastUsage), big.NewInt(prec)), oldWin)
	} else {
		avgLast = divCeilInt(lastUsage*prec, oldWin)
	}
	if lastTime != now {
		if lastTime+oldWin > now {
			delta := now - lastTime
			decay := float64(oldWin-delta) / float64(oldWin)
			avgLast = tcommon.JavaMathRoundToInt64(float64(avgLast) * decay)
		} else {
			avgLast = 0
		}
	}
	var avgUsage int64
	if harden {
		avgUsage = divCeilBig(new(big.Int).Mul(big.NewInt(usage), big.NewInt(prec)), winSlots)
	} else {
		avgUsage = divCeilInt(usage*prec, winSlots)
	}

	var remainUsage int64
	if harden {
		remainUsage = new(big.Int).Quo(new(big.Int).Mul(big.NewInt(avgLast), big.NewInt(oldWin)), big.NewInt(prec)).Int64()
		comb := new(big.Int).Add(
			new(big.Int).Mul(big.NewInt(avgLast), big.NewInt(oldWin)),
			new(big.Int).Mul(big.NewInt(avgUsage), big.NewInt(winSlots)),
		)
		newUsage = new(big.Int).Quo(comb, big.NewInt(prec)).Int64()
	} else {
		remainUsage = avgLast * oldWin / prec
		newUsage = (avgLast*oldWin + avgUsage*winSlots) / prec
	}

	if cancelAllV2 {
		if remainUsage == 0 {
			return newUsage, winSlots * winPrec, true
		}
		remWinV2 := oldWinV2 - (now-lastTime)*winPrec
		var nw int64
		if harden {
			num := new(big.Int).Add(
				new(big.Int).Mul(big.NewInt(remainUsage), big.NewInt(remWinV2)),
				new(big.Int).Mul(big.NewInt(usage), big.NewInt(winSlots*winPrec)),
			)
			nw = divCeilBig(num, newUsage)
		} else {
			nw = divCeilInt(remainUsage*remWinV2+usage*winSlots*winPrec, newUsage)
		}
		if maxW := winSlots * winPrec; nw > maxW {
			nw = maxW
		}
		return newUsage, nw, true
	}

	if remainUsage == 0 {
		return newUsage, winSlots, opt
	}
	remWin := oldWin - (now - lastTime)
	var nw int64
	if harden {
		num := new(big.Int).Add(
			new(big.Int).Mul(big.NewInt(remainUsage), big.NewInt(remWin)),
			new(big.Int).Mul(big.NewInt(usage), big.NewInt(winSlots)),
		)
		nw = new(big.Int).Quo(num, big.NewInt(newUsage)).Int64()
	} else {
		nw = (remainUsage*remWin + usage*winSlots) / newUsage
	}
	return newUsage, nw, opt
}

// TestChargeStakedNet_SharedDecayDifferentialAndZeroAllocs verifies CHAIN-12:
//  1. prepareResourceWindowDecay + finishResourceIncrease matches an independent
//     Java big.Int two-pass reference across V1/V2, harden on/off, cancelAllV2
//     on/off, exact limit equality / ±1 rejection boundaries (asserting state
//     is untouched on rejection), and the discriminating independent-rounding
//     vector (recovered+cost = 269 vs combined = 270).
//  2. Signed int64 overflow boundary in bandwidth eligibility (remainUsage =
//     math.MaxInt64, cost > 0) rejects cleanly without panic or state mutation.
//  3. Hardened computeResourceIncrease and chargeStakedNet fast paths perform 0 allocs/op.
func TestChargeStakedNet_SharedDecayDifferentialAndZeroAllocs(t *testing.T) {
	cases := []struct {
		name      string
		rawWindow int64
		opt       bool
		lastUsage int64
		cost      int64
		lastTime  int64
		now       int64
	}{
		{"fresh_zero", 0, false, 0, 268, 1000, 1000},
		{"v1_single_slot", 28_800, false, 500_000, 268, 1_000_000, 1_000_001},
		{"v2_partial_decay", 28_800_000, true, 999_999, 1_234, 1_000_000, 1_003_333},
		{"discriminating_rounding_269_vs_270", 28_800, false, 2, 268, 1_000_000, 1_000_206},
		{"full_decay", 28_800, false, 1_234_567, 50_000, 1_000_000, 1_028_800},
		{"one_slot_left", 28_800_000, true, 123_456, 789, 1_000_000, 1_028_799},
	}

	var acceptedCount, rejectedCount int
	for _, harden := range []bool{false, true} {
		for _, cancelAllV2 := range []bool{false, true} {
			for idx, tc := range cases {
				// Independent two-pass Java reference.
				refRec, _, _ := refJavaResourceIncrease(tc.rawWindow, tc.opt, tc.lastUsage, 0, tc.lastTime, tc.now, harden, cancelAllV2)
				refUsage, refRaw, refOpt := refJavaResourceIncrease(tc.rawWindow, tc.opt, tc.lastUsage, tc.cost, tc.lastTime, tc.now, harden, cancelAllV2)
				if tc.name == "discriminating_rounding_269_vs_270" {
					if refRec != 1 || refRec+tc.cost != 269 || refUsage != 270 {
						t.Fatalf("discriminating vector precondition failed: refRec=%d refRec+cost=%d refUsage=%d, want 1/269/270",
							refRec, refRec+tc.cost, refUsage)
					}
				}

				// Exercise exact limit equality, -1 (reject), and +1 (accept).
				// With total_net_weight=1 and frozen=1_000_000 (1 TRX),
				// availableAccountNetForFrozen == total_net_limit exactly.
				for _, delta := range []int64{-1, 0, 1} {
					wantLimit := refRec + tc.cost + delta
					if wantLimit < 0 {
						continue
					}
					dp := newNetWindowDynProps(true, cancelAllV2)
					dp.Set("total_net_limit", wantLimit)
					dp.SetTotalNetWeight(1)
					if harden {
						dp.Set("allow_harden_resource_calculation", 1)
					}
					gotLimit := availableAccountNetForFrozen(1_000_000, dp)
					if gotLimit != wantLimit {
						t.Fatalf("limit setup mismatch: got %d want %d", gotLimit, wantLimit)
					}

					refOK := delta >= 0
					sdb := newTestState(t)
					addr := testProcessorAddr(byte(10 + idx))
					sdb.CreateAccount(addr, corepb.AccountType_Normal)
					sdb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 1_000_000)
					sdb.SetNetUsage(addr, tc.lastUsage)
					sdb.SetNetWindow(addr, tc.rawWindow, tc.opt)
					sdb.SetLatestConsumeTime(addr, tc.lastTime)

					gotOK := chargeStakedNet(sdb, dp, addr, tc.cost, tc.now)
					if gotOK != refOK {
						t.Fatalf("%s delta=%d harden=%v cancelAllV2=%v: ok=%v want=%v (refRec=%d cost=%d limit=%d)",
							tc.name, delta, harden, cancelAllV2, gotOK, refOK, refRec, tc.cost, gotLimit)
					}
					gotUsage := sdb.GetNetUsage(addr)
					gotRaw, gotOpt := sdb.GetNetWindow(addr)
					gotTime := sdb.GetLatestConsumeTime(addr)
					if refOK {
						acceptedCount++
						if gotUsage != refUsage || gotRaw != refRaw || gotOpt != refOpt || gotTime != tc.now {
							t.Fatalf("%s delta=%d harden=%v cancelAllV2=%v: got=(%d,%d,%v,%d) want=(%d,%d,%v,%d)",
								tc.name, delta, harden, cancelAllV2, gotUsage, gotRaw, gotOpt, gotTime, refUsage, refRaw, refOpt, tc.now)
						}
					} else {
						rejectedCount++
						if gotUsage != tc.lastUsage || gotRaw != tc.rawWindow || gotOpt != tc.opt || gotTime != tc.lastTime {
							t.Fatalf("%s delta=%d rejection mutated state: got=(%d,%d,%v,%d) want=(%d,%d,%v,%d)",
								tc.name, delta, gotUsage, gotRaw, gotOpt, gotTime, tc.lastUsage, tc.rawWindow, tc.opt, tc.lastTime)
						}
					}
				}
			}
		}
	}
	if acceptedCount == 0 || rejectedCount == 0 {
		t.Fatalf("expected both accepted (%d) and rejected (%d) boundary cases", acceptedCount, rejectedCount)
	}

	// Overflow-boundary and Java signed-subtraction parity tests (CHAIN-12):
	//  1. V2 hardened (rawWindow=1_000_000, usage=MaxInt64, elapsed=0):
	//     remainUsage == MaxInt64, cost > netLimit - remainUsage rejects cleanly
	//     without wraparound or state mutation.
	//  2. V1 hardened (global 28800-slot window, usage=MaxInt64, elapsed=0):
	//     Java ResourceProcessor.increase computes divideCeilExact(MaxInt64*1e6, 28800)
	//     BEFORE checking lastTime != now, so it MUST panic with ArithmeticOverflowError.
	//  3. V1 hardened large non-overflowing usage (265_633_114_661_417_543, elapsed=0):
	//     cost > netLimit - recovered rejects cleanly without state mutation.
	//  4. Pre-hardening V1 negative recovery (usage=1e13, elapsed=1 -> recovered=-8446450783984)
	//     with netLimit=9223372036854774784, cost=268: Java signed subtraction
	//     (netLimit - recovered) wraps negative and rejects cleanly.
	for _, tc := range []struct {
		name      string
		limit     int64
		usage     int64
		rawWindow int64
	}{
		{"v2_hardened_normal_limit", 100_000, math.MaxInt64, 1_000_000},
		{"v2_hardened_max_limit", math.MaxInt64, math.MaxInt64, 1_000_000},
	} {
		t.Run("overflow_reject/"+tc.name, func(t *testing.T) {
			dp := newNetWindowDynProps(true, true)
			dp.Set("allow_harden_resource_calculation", 1)
			dp.Set("total_net_limit", tc.limit)
			dp.SetTotalNetWeight(1)

			sdb := newTestState(t)
			addr := testProcessorAddr(88)
			sdb.CreateAccount(addr, corepb.AccountType_Normal)
			sdb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 1_000_000)
			const initTime = int64(1_000_000)
			sdb.SetNetUsage(addr, tc.usage)
			sdb.SetNetWindow(addr, tc.rawWindow, false)
			sdb.SetLatestConsumeTime(addr, initTime)

			if ok := chargeStakedNet(sdb, dp, addr, 268, initTime); ok {
				t.Fatalf("%s: expected rejection at usage=%d + 268 cost, got accepted", tc.name, tc.usage)
			}
			if got := sdb.GetNetUsage(addr); got != tc.usage {
				t.Fatalf("%s: net_usage mutated on reject: got %d", tc.name, got)
			}
			if gotRaw, gotOpt := sdb.GetNetWindow(addr); gotRaw != tc.rawWindow || gotOpt {
				t.Fatalf("%s: net_window mutated on reject: got (%d, %v)", tc.name, gotRaw, gotOpt)
			}
			if gotTime := sdb.GetLatestConsumeTime(addr); gotTime != initTime {
				t.Fatalf("%s: latest_consume_time mutated on reject: got %d", tc.name, gotTime)
			}
		})
	}

	t.Run("overflow_parity/v1_hardened_equal_time_maxint64_overflows", func(t *testing.T) {
		dp := newNetWindowDynProps(false, false)
		dp.Set("allow_harden_resource_calculation", 1)
		dp.Set("total_net_limit", 100_000)
		dp.SetTotalNetWeight(1)

		sdb := newTestState(t)
		addr := testProcessorAddr(89)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		sdb.FreezeV1Bandwidth(addr, 1_000_000, 2_000_000)
		const initTime = int64(1_000_000)
		sdb.SetNetUsage(addr, math.MaxInt64)
		sdb.SetLatestConsumeTime(addr, initTime)

		var panicked bool
		func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := tcommon.ArithmeticOverflowFromPanic(r); ok {
						panicked = true
						return
					}
					panic(r)
				}
			}()
			_ = chargeStakedNet(sdb, dp, addr, 268, initTime)
		}()
		if !panicked {
			t.Fatal("v1 hardened equal-time MaxInt64 recovery must panic with ArithmeticOverflowError (matching Java ResourceProcessor.java:50-77)")
		}
	})

	for _, limit := range []int64{100_000, 265_633_114_661_417_543} {
		t.Run("overflow_reject/v1_hardened_large_non_overflowing", func(t *testing.T) {
			const largeValidUsage = int64(265_633_114_661_417_543) // max usage where ceil(usage*1e6/28800) <= MaxInt64
			dp := newNetWindowDynProps(false, false)
			dp.Set("allow_harden_resource_calculation", 1)
			dp.Set("total_net_limit", limit)
			dp.SetTotalNetWeight(1)

			sdb := newTestState(t)
			addr := testProcessorAddr(90)
			sdb.CreateAccount(addr, corepb.AccountType_Normal)
			sdb.FreezeV1Bandwidth(addr, 1_000_000, 2_000_000)
			const initTime = int64(1_000_000)
			sdb.SetNetUsage(addr, largeValidUsage)
			sdb.SetLatestConsumeTime(addr, initTime)

			if ok := chargeStakedNet(sdb, dp, addr, 268, initTime); ok {
				t.Fatalf("limit=%d: expected rejection for usage=%d + 268, got accepted", limit, largeValidUsage)
			}
			if got := sdb.GetNetUsage(addr); got != largeValidUsage {
				t.Fatalf("limit=%d: net_usage mutated on reject: got %d", limit, got)
			}
			if gotTime := sdb.GetLatestConsumeTime(addr); gotTime != initTime {
				t.Fatalf("limit=%d: latest_consume_time mutated on reject: got %d", limit, gotTime)
			}
		})
	}

	t.Run("overflow_parity/v1_pre_harden_negative_recovery_signed_wrap_rejects", func(t *testing.T) {
		const (
			usage    = int64(10_000_000_000_000)  // 10^13: pre-harden elapsed=1 recovery wraps to -8446450783984
			netLimit = int64(9223372036854774784) // MaxInt64 - 1023
			initTime = int64(1_000_000)
		)
		dp := newNetWindowDynProps(false, false)
		dp.Set("total_net_limit", netLimit)
		dp.SetTotalNetWeight(1)
		if gotLimit := availableAccountNetForFrozen(1_000_000, dp); gotLimit != netLimit {
			t.Fatalf("precondition limit=%d want %d", gotLimit, netLimit)
		}
		if rec := recoverUsageForDP(usage, initTime, initTime+1, dp); rec != -8_446_450_783_984 {
			t.Fatalf("precondition: elapsed=1 pre-harden recovery = %d, want -8446450783984", rec)
		}

		sdb := newTestState(t)
		addr := testProcessorAddr(91)
		sdb.CreateAccount(addr, corepb.AccountType_Normal)
		sdb.FreezeV1Bandwidth(addr, 1_000_000, 2_000_000)
		sdb.SetNetUsage(addr, usage)
		sdb.SetLatestConsumeTime(addr, initTime)

		if ok := chargeStakedNet(sdb, dp, addr, 268, initTime+1); ok {
			t.Fatal("pre-harden signed subtraction wraparound must reject (matching Java BandwidthProcessor.java:483)")
		}
		if got := sdb.GetNetUsage(addr); got != usage {
			t.Fatalf("net_usage mutated on pre-harden signed-wrap reject: got %d", got)
		}
		if gotTime := sdb.GetLatestConsumeTime(addr); gotTime != initTime {
			t.Fatalf("latest_consume_time mutated on pre-harden signed-wrap reject: got %d", gotTime)
		}
	})

	// Java parity for negative elapsed time, negative usage, and negative hardened overflow (CHAIN-12 P2-1).
	t.Run("java_parity/negative_elapsed_and_negative_usage", func(t *testing.T) {
		const initTime = int64(1_000_000)

		// 1. (usage=28800, elapsed=-1, !harden, limit=29068, cost=268) -> recovers 28801, rejects.
		dp1 := newNetWindowDynProps(false, false)
		dp1.Set("total_net_limit", 29_068)
		dp1.SetTotalNetWeight(1)
		if rec := recoverUsageForDP(28_800, initTime, initTime-1, dp1); rec != 28_801 {
			t.Fatalf("recover(28800, elapsed=-1, !harden) = %d, want 28801", rec)
		}
		sdb1 := newTestState(t)
		addr1 := testProcessorAddr(92)
		sdb1.CreateAccount(addr1, corepb.AccountType_Normal)
		sdb1.FreezeV1Bandwidth(addr1, 1_000_000, 2_000_000)
		sdb1.SetNetUsage(addr1, 28_800)
		sdb1.SetLatestConsumeTime(addr1, initTime)
		if ok := chargeStakedNet(sdb1, dp1, addr1, 268, initTime-1); ok {
			t.Fatal("elapsed=-1 with limit=29068 and recovered=28801 must reject cost=268")
		}
		if got := sdb1.GetNetUsage(addr1); got != 28_800 {
			t.Fatalf("net_usage mutated on elapsed=-1 reject: got %d", got)
		}

		// 2. (usage=-28800, elapsed=0, !harden, limit=100, cost=268) -> recovers -28800, accepts, persists -28531.
		dp2 := newNetWindowDynProps(false, false)
		dp2.Set("total_net_limit", 100)
		dp2.SetTotalNetWeight(1)
		if rec := recoverUsageForDP(-28_800, initTime, initTime, dp2); rec != -28_800 {
			t.Fatalf("recover(-28800, elapsed=0, !harden) = %d, want -28800", rec)
		}
		sdb2 := newTestState(t)
		addr2 := testProcessorAddr(93)
		sdb2.CreateAccount(addr2, corepb.AccountType_Normal)
		sdb2.FreezeV1Bandwidth(addr2, 1_000_000, 2_000_000)
		sdb2.SetNetUsage(addr2, -28_800)
		sdb2.SetLatestConsumeTime(addr2, initTime)
		if ok := chargeStakedNet(sdb2, dp2, addr2, 268, initTime); !ok {
			t.Fatal("usage=-28800, limit=100, cost=268 must accept")
		}
		if got := sdb2.GetNetUsage(addr2); got != -28_531 {
			t.Fatalf("persisted net_usage for (-28800, 268, !harden) = %d, want -28531", got)
		}

		// 3. (usage=-MaxInt64, elapsed=28800, harden=true) -> panics with ArithmeticOverflowError.
		dp3 := newNetWindowDynProps(false, false)
		dp3.Set("allow_harden_resource_calculation", 1)
		dp3.Set("total_net_limit", 100_000)
		dp3.SetTotalNetWeight(1)
		sdb3 := newTestState(t)
		addr3 := testProcessorAddr(94)
		sdb3.CreateAccount(addr3, corepb.AccountType_Normal)
		sdb3.FreezeV1Bandwidth(addr3, 1_000_000, 2_000_000)
		sdb3.SetNetUsage(addr3, -math.MaxInt64)
		sdb3.SetLatestConsumeTime(addr3, initTime)
		var panicked bool
		func() {
			defer func() {
				if r := recover(); r != nil {
					if _, ok := tcommon.ArithmeticOverflowFromPanic(r); ok {
						panicked = true
						return
					}
					panic(r)
				}
			}()
			_ = chargeStakedNet(sdb3, dp3, addr3, 268, initTime+int64(params.WindowSizeSlots))
		}()
		if !panicked {
			t.Fatal("(-MaxInt64, elapsed=28800, harden=true) must panic with ArithmeticOverflowError")
		}
	})

	// Java parity for second equal-time increase() persistence on accepted V1/global charges (CHAIN-12 P2-2).
	t.Run("java_parity/v1_second_increase_persisted_usage", func(t *testing.T) {
		const initTime = int64(1_000_000)
		for _, tc := range []struct {
			name        string
			initUsage   int64
			elapsed     int64
			harden      bool
			limit       int64
			wantRecover int64
			wantPersist int64
		}{
			{
				name:        "pre_harden_1e13_elapsed_0",
				initUsage:   10_000_000_000_000,
				elapsed:     0,
				harden:      false,
				limit:       100_000,
				wantRecover: -8_446_744_073_709,
				wantPersist: -8_446_744_073_440,
			},
			{
				name:        "pre_harden_1e13_elapsed_1",
				initUsage:   10_000_000_000_000,
				elapsed:     1,
				harden:      false,
				limit:       100_000,
				wantRecover: -8_446_450_783_984,
				wantPersist: -8_446_450_783_715,
			},
			{
				name:        "hardened_max_safe_elapsed_0_wraps_on_second_increase",
				initUsage:   265_633_114_661_417_543,
				elapsed:     0,
				harden:      true,
				limit:       math.MaxInt64,
				wantRecover: 265_633_114_661_417_543,
				wantPersist: -265_633_114_661_417_275,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dp := newNetWindowDynProps(false, false)
				if tc.harden {
					dp.Set("allow_harden_resource_calculation", 1)
				}
				dp.Set("total_net_limit", tc.limit)
				dp.SetTotalNetWeight(1)

				if gotRec := recoverUsageForDP(tc.initUsage, initTime, initTime+tc.elapsed, dp); gotRec != tc.wantRecover {
					t.Fatalf("recoverUsageForDP = %d, want %d", gotRec, tc.wantRecover)
				}

				sdb := newTestState(t)
				addr := testProcessorAddr(95)
				sdb.CreateAccount(addr, corepb.AccountType_Normal)
				sdb.FreezeV1Bandwidth(addr, 1_000_000, 2_000_000)
				sdb.SetNetUsage(addr, tc.initUsage)
				sdb.SetLatestConsumeTime(addr, initTime)

				if ok := chargeStakedNet(sdb, dp, addr, 268, initTime+tc.elapsed); !ok {
					t.Fatalf("chargeStakedNet unexpectedly rejected")
				}
				if got := sdb.GetNetUsage(addr); got != tc.wantPersist {
					t.Fatalf("persisted net_usage = %d, want %d", got, tc.wantPersist)
				}
				if gotTime := sdb.GetLatestConsumeTime(addr); gotTime != initTime+tc.elapsed {
					t.Fatalf("latest_consume_time = %d, want %d", gotTime, initTime+tc.elapsed)
				}
			})
		}

		// Also verify free/public net path persists second equal-time increase (not recovered+txSize).
		dpFree := newNetWindowDynProps(false, false)
		dpFree.Set("allow_harden_resource_calculation", 1)
		dpFree.Set("free_net_limit", math.MaxInt64)
		dpFree.Set("public_net_limit", math.MaxInt64)
		dpFree.Set("public_net_usage", 265_633_114_661_417_543)
		dpFree.Set("public_net_time", initTime)

		sdbFree := newTestState(t)
		sender := testProcessorAddr(96)
		recip := testProcessorAddr(97)
		sdbFree.CreateAccount(sender, corepb.AccountType_Normal)
		sdbFree.CreateAccount(recip, corepb.AccountType_Normal)
		sdbFree.SetFreeNetUsage(sender, 265_633_114_661_417_543)
		sdbFree.SetLatestConsumeFreeTime(sender, initTime)
		param, err := anypb.New(&contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    recip.Bytes(),
			Amount:       100,
		})
		if err != nil {
			t.Fatal(err)
		}
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
		res, err := consumeBandwidthWithResourceTime(sdbFree, dpFree, tx, initTime*3000, initTime)
		if err != nil {
			t.Fatalf("consumeBandwidthWithResourceTime free/public net: %v", err)
		}
		wantFreePersist := increaseHardened(265_633_114_661_417_543, res.NetUsage, 0, 0, int64(params.WindowSizeSlots))
		if got := sdbFree.GetFreeNetUsage(sender); got != wantFreePersist || got >= 0 {
			t.Fatalf("free_net_usage = %d, want wrapped Java value %d", got, wantFreePersist)
		}
		if got := dpFree.PublicNetUsage(); got != wantFreePersist || got >= 0 {
			t.Fatalf("public_net_usage = %d, want wrapped Java value %d", got, wantFreePersist)
		}

		// Also verify useAssetAccountNet persists second equal-time increase on
		// both sender free asset net and asset public free net counters.
		dpAsset := newNetWindowDynProps(false, false)
		dpAsset.Set("allow_harden_resource_calculation", 1)
		dpAsset.SetAllowSameTokenName(true)
		dpAsset.Set("total_net_limit", 100_000)
		dpAsset.SetTotalNetWeight(1)

		sdbAsset := newTestState(t)
		assetIssuer := testProcessorAddr(101)
		assetSender := testProcessorAddr(102)
		assetRecip := testProcessorAddr(103)
		sdbAsset.CreateAccount(assetIssuer, corepb.AccountType_Normal)
		sdbAsset.CreateAccount(assetSender, corepb.AccountType_Normal)
		sdbAsset.CreateAccount(assetRecip, corepb.AccountType_Normal)
		sdbAsset.FreezeV1Bandwidth(assetIssuer, 1_000_000, 2_000_000)

		const tokenID = int64(1_000_777)
		const tokenIDStr = "1000777"
		assetPB := &contractpb.AssetIssueContract{
			Id:                      tokenIDStr,
			Name:                    []byte("TOK"),
			OwnerAddress:            assetIssuer.Bytes(),
			FreeAssetNetLimit:       math.MaxInt64,
			PublicFreeAssetNetLimit: math.MaxInt64,
		}
		if err := sdbAsset.WriteAssetIssue(tokenID, assetPB); err != nil {
			t.Fatal(err)
		}
		if err := sdbAsset.WriteAssetIssueBandwidth(tokenID, 265_633_114_661_417_543, initTime); err != nil {
			t.Fatal(err)
		}
		sdbAsset.SetFreeAssetNetUsageV2(assetSender, tokenIDStr, 265_633_114_661_417_543)
		sdbAsset.SetLatestAssetOperationTimeV2(assetSender, tokenIDStr, initTime)

		assetParam, err := anypb.New(&contractpb.TransferAssetContract{
			AssetName:    []byte(tokenIDStr),
			OwnerAddress: assetSender.Bytes(),
			ToAddress:    assetRecip.Bytes(),
			Amount:       10,
		})
		if err != nil {
			t.Fatal(err)
		}
		assetTx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferAssetContract,
					Parameter: assetParam,
				}},
			},
		})
		assetRes, err := consumeBandwidthWithResourceTime(sdbAsset, dpAsset, assetTx, initTime*3000, initTime)
		if err != nil {
			t.Fatalf("consumeBandwidthWithResourceTime asset net: %v", err)
		}
		wantAssetPersist := increaseHardened(265_633_114_661_417_543, assetRes.NetUsage, 0, 0, int64(params.WindowSizeSlots))
		if got := sdbAsset.GetFreeAssetNetUsageV2(assetSender, tokenIDStr); got != wantAssetPersist || got >= 0 {
			t.Fatalf("free_asset_net_usage_v2 = %d, want wrapped Java value %d", got, wantAssetPersist)
		}
		assetView, ok, err := sdbAsset.ReadAssetBandwidthView(tokenID)
		if err != nil || !ok {
			t.Fatalf("ReadAssetBandwidthView: ok=%v err=%v", ok, err)
		}
		if assetView.PublicFreeAssetNetUsage != wantAssetPersist || assetView.PublicFreeAssetNetUsage >= 0 {
			t.Fatalf("public_free_asset_net_usage = %d, want wrapped Java value %d", assetView.PublicFreeAssetNetUsage, wantAssetPersist)
		}
	})

	// Public-net reservation arithmetic parity (CHAIN-12 P3): verify
	// validatePublicNetReservation, overridePublicNetReservation, restore(), and
	// projectPublicNetBoundary against independent Java golden wrapped values and
	// negative-recovery serial fallback.
	t.Run("java_parity/public_net_reservation_wrapped_and_fallback", func(t *testing.T) {
		const (
			initTime       = int64(1_000_000)
			maxSafeUsage   = int64(265_633_114_661_417_543)
			wrappedCost268 = int64(-265_633_114_661_417_275) // Java golden: cost 268
			wrappedCost100 = int64(-265_633_114_661_417_443) // Java golden: cost 100
			wrappedCost105 = int64(-265_633_114_661_417_438) // Java golden: cost 105
		)
		usageKey := state.TransactionAccessKey{Kind: state.TransactionAccessDynamicInt, LogicalKey: "public_net_usage"}
		timeKey := state.TransactionAccessKey{Kind: state.TransactionAccessDynamicInt, LogicalKey: "public_net_time"}
		encodeInt := func(v int64) state.TransactionWriteValue {
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, uint64(v))
			return state.TransactionWriteValue{Exists: true, Value: buf}
		}
		decodeInt := func(v state.TransactionWriteValue) int64 {
			if !v.Exists || len(v.Value) != 8 {
				t.Fatalf("unexpected write value: %+v", v)
			}
			return int64(binary.BigEndian.Uint64(v.Value))
		}

		dp := newNetWindowDynProps(false, false)
		dp.Set("allow_harden_resource_calculation", 1)
		dp.Set("public_net_limit", math.MaxInt64)

		// 1. validatePublicNetReservation accepts exact Java wrapped post-images
		//    and rejects naive recovered+delta addition.
		for _, tc := range []struct {
			cost        int64
			wantWrapped int64
		}{
			{268, wrappedCost268},
			{100, wrappedCost100},
			{105, wrappedCost105},
		} {
			resv := state.PublicNetReservation{
				StartUsage:     maxSafeUsage,
				StartTime:      initTime,
				RecoveredUsage: maxSafeUsage,
				ResourceTime:   initTime,
				Delta:          tc.cost,
				Limit:          math.MaxInt64,
			}
			if !validatePublicNetReservation(resv, state.TransactionWriteSet{usageKey: encodeInt(tc.wantWrapped)}, dp) {
				t.Fatalf("cost=%d: validatePublicNetReservation rejected Java golden wrapped usage %d", tc.cost, tc.wantWrapped)
			}
			if validatePublicNetReservation(resv, state.TransactionWriteSet{usageKey: encodeInt(maxSafeUsage + tc.cost)}, dp) {
				t.Fatalf("cost=%d: validatePublicNetReservation accepted naive recovered+delta %d", tc.cost, maxSafeUsage+tc.cost)
			}
		}

		// 2. overridePublicNetReservation rebases to wrapped Java golden value,
		//    restore() restores original writes, and negative recovery falls back to serial.
		origWrites := state.TransactionWriteSet{
			usageKey: encodeInt(368),
			timeKey:  encodeInt(initTime),
		}
		taskRes := &discardShadowTaskResult{
			txIndex:        0,
			info:           &corepb.TransactionInfo{},
			writes:         origWrites,
			applyEligible:  true,
			applyMatch:     true,
			publicNetValid: true,
			publicNet: state.PublicNetReservation{
				StartUsage:     100,
				StartTime:      initTime - 1,
				RecoveredUsage: 100,
				ResourceTime:   initTime,
				Delta:          268,
				Limit:          math.MaxInt64,
			},
		}
		dp.Set("public_net_usage", maxSafeUsage)
		dp.Set("public_net_time", initTime)
		override, ok := overridePublicNetReservation(taskRes, dp)
		if !ok || !override.rebased {
			t.Fatalf("overridePublicNetReservation on maxSafeUsage = (ok=%v, rebased=%v), want (true, true)", ok, override.rebased)
		}
		if got := decodeInt(taskRes.writes[usageKey]); got != wrappedCost268 {
			t.Fatalf("overridePublicNetReservation rebased usage = %d, want %d", got, wrappedCost268)
		}
		if _, hasTime := taskRes.writes[timeKey]; hasTime {
			t.Fatal("overridePublicNetReservation unexpectedly retained no-op time write")
		}
		override.restore()
		if got := decodeInt(taskRes.writes[usageKey]); got != 368 {
			t.Fatalf("override.restore() usage = %d, want 368", got)
		}
		if got := decodeInt(taskRes.writes[timeKey]); got != initTime {
			t.Fatalf("override.restore() time = %d, want %d", got, initTime)
		}

		// 3. projectPublicNetBoundary projects wrapped Java golden usage on maxSafeUsage.
		pre := &discardShadowPreexecution{
			results:       []discardShadowTaskResult{*taskRes},
			resultByTx:    []int{0},
			readVersions:  []discardShadowReadVersionResult{{publishable: true}},
			readValidated: []bool{true},
			publicNet:     make([]discardShadowPublicNetProjection, 1),
		}
		pre.projectPublicNetBoundary(0, dp)
		proj := pre.publicNet[0]
		if !proj.observed || !proj.admitted || !proj.rebased || proj.expectedUsage != wrappedCost268 || proj.expectedTimeSet {
			t.Fatalf("projectPublicNetBoundary on maxSafeUsage = %+v, want admitted wrapped %d", proj, wrappedCost268)
		}

		// 4. After a previous wrapped charge leaves negative public_net_usage,
		//    BOTH overridePublicNetReservation AND projectPublicNetBoundary fall back cleanly.
		dp.Set("public_net_usage", wrappedCost268)
		dp.Set("public_net_time", initTime)
		if _, ok := overridePublicNetReservation(taskRes, dp); ok {
			t.Fatal("overridePublicNetReservation must fall back to serial on negative recovered public_net_usage")
		}
		pre.publicNet[0] = discardShadowPublicNetProjection{}
		pre.projectPublicNetBoundary(0, dp)
		if negProj := pre.publicNet[0]; !negProj.observed || negProj.admitted {
			t.Fatalf("projectPublicNetBoundary must not admit negative recovered public_net_usage: %+v", negProj)
		}
	})

	// Java evaluation-order parity in free bandwidth (CHAIN-12 P2-3):
	// when account free bandwidth is exhausted, skip public recovery so an
	// overflowing public_net_usage == MaxInt64 does NOT panic and falls through
	// cleanly to TRX fee burn.
	t.Run("java_parity/free_net_exhausted_skips_public_recovery_and_burns_trx", func(t *testing.T) {
		const resourceTime = int64(1_000_000)
		const prevBlockTime = resourceTime * 3000

		dp := newNetWindowDynProps(true, true)
		dp.Set("allow_harden_resource_calculation", 1)
		dp.Set("free_net_limit", 5_000)
		dp.Set("public_net_limit", 100_000)
		dp.Set("public_net_usage", math.MaxInt64)
		dp.Set("public_net_time", resourceTime)
		dp.Set("transaction_fee", 1_000)

		sdb := newTestState(t)
		sender := testProcessorAddr(98)
		recip := testProcessorAddr(100)
		sdb.CreateAccount(sender, corepb.AccountType_Normal)
		sdb.CreateAccount(recip, corepb.AccountType_Normal)
		sdb.AddBalance(sender, 10_000_000)
		// Exhaust account free bandwidth at the current resource slot.
		sdb.SetFreeNetUsage(sender, 5_000)
		sdb.SetLatestConsumeFreeTime(sender, resourceTime)

		param, err := anypb.New(&contractpb.TransferContract{
			OwnerAddress: sender.Bytes(),
			ToAddress:    recip.Bytes(),
			Amount:       100,
		})
		if err != nil {
			t.Fatal(err)
		}
		tx := types.NewTransactionFromPB(&corepb.Transaction{
			RawData: &corepb.TransactionRaw{
				Contract: []*corepb.Transaction_Contract{{
					Type:      corepb.Transaction_Contract_TransferContract,
					Parameter: param,
				}},
			},
		})
		wantSize := txBandwidthSize(tx, dp.AllowCreationOfContracts())
		wantFee := wantSize * 1_000

		res, err := consumeBandwidthWithResourceTime(sdb, dp, tx, prevBlockTime, resourceTime)
		if err != nil {
			t.Fatalf("consumeBandwidthWithResourceTime failed instead of burning TRX: %v", err)
		}
		if !res.NetFeeForBandwidth || res.NetFee != wantFee || res.NetUsage != 0 {
			t.Fatalf("BandwidthResult = %+v, want NetFee=%d NetFeeForBandwidth=true NetUsage=0", res, wantFee)
		}
		if gotBal := sdb.GetBalance(sender); gotBal != 10_000_000-wantFee {
			t.Fatalf("sender balance = %d, want %d", gotBal, 10_000_000-wantFee)
		}
		if gotPub := dp.PublicNetUsage(); gotPub != math.MaxInt64 {
			t.Fatalf("public_net_usage mutated on fallback: got %d", gotPub)
		}
	})

	// Assert 0 allocs/op on hardened computeResourceIncrease fast path.
	if allocs := testing.AllocsPerRun(100, func() {
		_, _, _ = computeResourceIncrease(28_800_000, true, 500_000, 268, 1_000_000, 1_000_500, true, true)
	}); allocs != 0 {
		t.Fatalf("hardened computeResourceIncrease allocs/op = %v, want 0", allocs)
	}

	// Assert 0 allocs/op on hardened chargeStakedNet fast path (warmed account).
	dp := newNetWindowDynProps(true, true)
	dp.Set("allow_harden_resource_calculation", 1)
	sdb := newTestState(t)
	addr := testProcessorAddr(99)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 100_000_000)
	sdb.SetNetUsage(addr, 10_000)
	sdb.SetNetWindow(addr, 28_800_000, true)
	sdb.SetLatestConsumeTime(addr, 1_000_000)
	// Warm journal/cache entries once.
	_ = chargeStakedNet(sdb, dp, addr, 268, 1_000_010)
	if allocs := testing.AllocsPerRun(100, func() {
		sdb.SetNetUsage(addr, 10_000)
		sdb.SetNetWindow(addr, 28_800_000, true)
		sdb.SetLatestConsumeTime(addr, 1_000_000)
		if !chargeStakedNet(sdb, dp, addr, 268, 1_000_010) {
			t.Fatal("chargeStakedNet unexpectedly rejected")
		}
	}); allocs != 0 {
		t.Fatalf("hardened chargeStakedNet allocs/op = %v, want 0", allocs)
	}
}

func BenchmarkComputeResourceIncreaseHardened(b *testing.B) {
	b.ReportAllocs()
	var sink int64
	for i := 0; i < b.N; i++ {
		u, w, _ := computeResourceIncrease(28_800_000, true, 500_000, 268, 1_000_000, 1_000_500, true, true)
		sink += u + w
	}
	if sink == 0 {
		b.Fatal("unexpected zero sink")
	}
}

func BenchmarkChargeStakedNetHardened(b *testing.B) {
	dp := newNetWindowDynProps(true, true)
	dp.Set("allow_harden_resource_calculation", 1)
	sdb := newTestState(b)
	addr := testProcessorAddr(99)
	sdb.CreateAccount(addr, corepb.AccountType_Normal)
	sdb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, 100_000_000)
	sdb.SetNetUsage(addr, 10_000)
	sdb.SetNetWindow(addr, 28_800_000, true)
	sdb.SetLatestConsumeTime(addr, 1_000_000)
	_ = chargeStakedNet(sdb, dp, addr, 268, 1_000_010)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		snap := sdb.Snapshot()
		if !chargeStakedNet(sdb, dp, addr, 268, 1_000_010) {
			b.Fatal("chargeStakedNet rejected")
		}
		sdb.RevertToSnapshot(snap)
	}
}
