package core

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/state"
	corepb "github.com/tronprotocol/go-tron/proto/core"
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

// TestChargeStakedNet_SharedDecayDifferentialAndZeroAllocs verifies CHAIN-12:
//  1. prepareResourceWindowDecay + finishResourceIncrease matches the two-pass
//     computeResourceIncrease reference across V1/V2, harden on/off, cancelAllV2
//     on/off, and exact limit-rejection boundaries.
//  2. Hardened computeResourceIncrease and chargeStakedNet fast paths perform 0 allocs/op.
func TestChargeStakedNet_SharedDecayDifferentialAndZeroAllocs(t *testing.T) {
	cases := []struct {
		rawWindow int64
		opt       bool
		lastUsage int64
		cost      int64
		lastTime  int64
		now       int64
		frozen    int64
	}{
		{0, false, 0, 268, 1000, 1000, 10_000_000},
		{28_800, false, 500_000, 268, 1_000_000, 1_000_001, 50_000_000},
		{28_800_000, true, 999_999, 1_234, 1_000_000, 1_003_333, 50_000_000},
		{15_000_123, true, 43_199_800, 300, 1_000_000, 1_000_000, 10_000_000}, // near limit boundary
		{28_800, false, 1_234_567, 50_000, 1_000_000, 1_028_800, 50_000_000},  // full decay
		{28_800_000, true, 123_456, 789, 1_000_000, 1_028_799, 50_000_000},    // 1 slot left
	}

	for _, harden := range []bool{false, true} {
		for _, cancelAllV2 := range []bool{false, true} {
			for idx, tc := range cases {
				dp := newNetWindowDynProps(true, cancelAllV2)
				if harden {
					dp.Set("allow_harden_resource_calculation", 1)
				}
				// Reference two-pass evaluation.
				refRec, _, _ := computeResourceIncrease(tc.rawWindow, tc.opt, tc.lastUsage, 0, tc.lastTime, tc.now, harden, cancelAllV2)
				netLimit := availableAccountNetForFrozen(tc.frozen, dp)
				refOK := refRec+tc.cost <= netLimit
				var refUsage, refRaw int64
				var refOpt bool
				if refOK {
					refUsage, refRaw, refOpt = computeResourceIncrease(tc.rawWindow, tc.opt, tc.lastUsage, tc.cost, tc.lastTime, tc.now, harden, cancelAllV2)
				}

				// Production chargeStakedNet path.
				sdb := newTestState(t)
				addr := testProcessorAddr(byte(10 + idx))
				sdb.CreateAccount(addr, corepb.AccountType_Normal)
				sdb.AddFreezeV2(addr, corepb.ResourceCode_BANDWIDTH, tc.frozen)
				sdb.SetNetUsage(addr, tc.lastUsage)
				sdb.SetNetWindow(addr, tc.rawWindow, tc.opt)
				sdb.SetLatestConsumeTime(addr, tc.lastTime)

				gotOK := chargeStakedNet(sdb, dp, addr, tc.cost, tc.now)
				if gotOK != refOK {
					t.Fatalf("case=%d harden=%v cancelAllV2=%v: ok=%v want=%v (refRec=%d cost=%d limit=%d)",
						idx, harden, cancelAllV2, gotOK, refOK, refRec, tc.cost, netLimit)
				}
				if gotOK {
					gotUsage := sdb.GetNetUsage(addr)
					gotRaw, gotOpt := sdb.GetNetWindow(addr)
					if gotUsage != refUsage || gotRaw != refRaw || gotOpt != refOpt {
						t.Fatalf("case=%d harden=%v cancelAllV2=%v: got=(%d,%d,%v) want=(%d,%d,%v)",
							idx, harden, cancelAllV2, gotUsage, gotRaw, gotOpt, refUsage, refRaw, refOpt)
					}
				}
			}
		}
	}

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
