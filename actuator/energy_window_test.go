package actuator

import (
	"math"
	"math/big"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/params"
)

func refMulDivBigInt(a, b, c int64, op string) int64 {
	n := new(big.Int).Mul(big.NewInt(a), big.NewInt(b))
	n.Quo(n, big.NewInt(c))
	return common.BigInt64Exact(n, op)
}

func refMulDivCeilBigInt(a, b, c int64) int64 {
	return divideCeilBigInt(new(big.Int).Mul(big.NewInt(a), big.NewInt(b)), big.NewInt(c))
}

func refMulAddMulDivBigInt(a, b, c, d, den int64, ceil bool, op string) int64 {
	bi := new(big.Int).Add(
		new(big.Int).Mul(big.NewInt(a), big.NewInt(b)),
		new(big.Int).Mul(big.NewInt(c), big.NewInt(d)),
	)
	if ceil {
		return divideCeilBigInt(bi, big.NewInt(den))
	}
	return common.BigInt64Exact(new(big.Int).Quo(bi, big.NewInt(den)), op)
}

func catchResult(fn func() int64) (val int64, panicked bool, overflowOp string) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			if err, ok := common.ArithmeticOverflowFromPanic(r); ok {
				overflowOp = err.Error()
			}
		}
	}()
	return fn(), false, ""
}

// TestEnergy128BitExactParityWithBigInt verifies EXEC-07:
// 128-bit math/bits fast paths match reference *big.Int calculations bit-for-bit
// across normal, boundary, negative, remainder-1, exact-multiple, and overflow-panic inputs.
func TestEnergy128BitExactParityWithBigInt(t *testing.T) {
	vals := []int64{
		0, 1, 2, 3, 7, 1000, 28800, 1_000_000, 28_800_000,
		1 << 30, 1 << 40, (1 << 53) + 1,
		math.MaxInt64 - 1, math.MaxInt64,
		-1, -7, -1_000_000, math.MinInt64 + 1, math.MinInt64,
	}
	dens := []int64{1, 2, 3, 28800, 1_000_000, 28_800_000, 1 << 30, math.MaxInt64 - 1, math.MaxInt64, -1, -28800}

	for _, a := range vals {
		for _, b := range vals {
			for _, c := range dens {
				gotV, gotP, gotOp := catchResult(func() int64 { return mulDivInt64Exact(a, b, c, "test-op") })
				refV, refP, refOp := catchResult(func() int64 { return refMulDivBigInt(a, b, c, "test-op") })
				if gotV != refV || gotP != refP || gotOp != refOp {
					t.Fatalf("mulDivInt64Exact(%d,%d,%d): got=(%d,%v,%q) ref=(%d,%v,%q)",
						a, b, c, gotV, gotP, gotOp, refV, refP, refOp)
				}

				gotV, gotP, gotOp = catchResult(func() int64 { return mulDivCeilInt64Exact(a, b, c) })
				refV, refP, refOp = catchResult(func() int64 { return refMulDivCeilBigInt(a, b, c) })
				if gotV != refV || gotP != refP || gotOp != refOp {
					t.Fatalf("mulDivCeilInt64Exact(%d,%d,%d): got=(%d,%v,%q) ref=(%d,%v,%q)",
						a, b, c, gotV, gotP, gotOp, refV, refP, refOp)
				}
			}
		}
	}

	// Explicit overflow panic check on MaxInt64 * 2 / 1 and ceil(MaxInt64*2+1)/2.
	_, panicked, opStr := catchResult(func() int64 { return bigMulDivInt64(math.MaxInt64, 2, 1) })
	if !panicked || opStr == "" {
		t.Fatalf("expected ArithmeticOverflowError panic on bigMulDivInt64(MaxInt64,2,1), got panicked=%v op=%q", panicked, opStr)
	}
	_, panicked, opStr = catchResult(func() int64 { return mulDivCeilInt64Exact(math.MaxInt64, 2, 2) })
	if panicked {
		t.Fatalf("exact MaxInt64*2/2 should not panic, got %q", opStr)
	}
	// Remainder-1 boundary at MaxInt64: (MaxInt64*2 + 1) -> q=MaxInt64, rem=1 -> ceil=MaxInt64+1 -> overflow panic!
	_, panicked, opStr = catchResult(func() int64 {
		return mulAddMulDivInt64Exact(math.MaxInt64, 2, 1, 1, 2, true, "energy divideCeil")
	})
	if !panicked || opStr == "" {
		t.Fatalf("expected overflow panic when ceil bumps MaxInt64 to MaxInt64+1")
	}

	// Exhaustive 2-term sum cases (including 128-bit sum carry & overflow).
	smallVals := []int64{0, 1, 1000, 28800, 1 << 40, math.MaxInt64 - 1, math.MaxInt64, -1, math.MinInt64}
	smallDens := []int64{1, 2, 1_000_000, math.MaxInt64, -1}
	for _, a := range smallVals {
		for _, b := range smallVals {
			for _, c := range smallVals[:5] {
				for _, d := range smallVals[:5] {
					for _, den := range smallDens {
						for _, ceil := range []bool{false, true} {
							gotV, gotP, gotOp := catchResult(func() int64 {
								return mulAddMulDivInt64Exact(a, b, c, d, den, ceil, "test-sum")
							})
							refV, refP, refOp := catchResult(func() int64 {
								return refMulAddMulDivBigInt(a, b, c, d, den, ceil, "test-sum")
							})
							if gotV != refV || gotP != refP || gotOp != refOp {
								t.Fatalf("mulAddMulDivInt64Exact(%d,%d,%d,%d,%d,ceil=%v): got=(%d,%v,%q) ref=(%d,%v,%q)",
									a, b, c, d, den, ceil, gotV, gotP, gotOp, refV, refP, refOp)
							}
						}
					}
				}
			}
		}
	}
}

func FuzzEnergy128BitExactParity(f *testing.F) {
	f.Add(int64(123456789), int64(28800), int64(987654321), int64(28_800_000), int64(1_000_000))
	f.Add(int64(math.MaxInt64), int64(1_000_000), int64(math.MaxInt64), int64(1_000_000), int64(math.MaxInt64))
	f.Add(int64(-5), int64(100), int64(7), int64(-3), int64(13))
	f.Fuzz(func(t *testing.T, a, b, c, d, den int64) {
		if den == 0 {
			return
		}
		gotV, gotP, gotOp := catchResult(func() int64 { return mulDivInt64Exact(a, b, den, "fuzz") })
		refV, refP, refOp := catchResult(func() int64 { return refMulDivBigInt(a, b, den, "fuzz") })
		if gotV != refV || gotP != refP || gotOp != refOp {
			t.Fatalf("mulDiv(%d,%d,%d): got=(%d,%v,%q) ref=(%d,%v,%q)", a, b, den, gotV, gotP, gotOp, refV, refP, refOp)
		}
		gotV, gotP, gotOp = catchResult(func() int64 { return mulDivCeilInt64Exact(a, b, den) })
		refV, refP, refOp = catchResult(func() int64 { return refMulDivCeilBigInt(a, b, den) })
		if gotV != refV || gotP != refP || gotOp != refOp {
			t.Fatalf("mulDivCeil(%d,%d,%d): got=(%d,%v,%q) ref=(%d,%v,%q)", a, b, den, gotV, gotP, gotOp, refV, refP, refOp)
		}
		for _, ceil := range []bool{false, true} {
			gotV, gotP, gotOp = catchResult(func() int64 { return mulAddMulDivInt64Exact(a, b, c, d, den, ceil, "fuzz") })
			refV, refP, refOp = catchResult(func() int64 { return refMulAddMulDivBigInt(a, b, c, d, den, ceil, "fuzz") })
			if gotV != refV || gotP != refP || gotOp != refOp {
				t.Fatalf("mulAddMulDiv(%d,%d,%d,%d,%d,%v): got=(%d,%v,%q) ref=(%d,%v,%q)",
					a, b, c, d, den, ceil, gotV, gotP, gotOp, refV, refP, refOp)
			}
		}
	})
}

// TestHardenedEnergyWindowZeroAllocs asserts 0 allocs/op on hardened
// computeEnergyIncrease (both V1 and cancelAllV2) and bigMulDivInt64.
func TestHardenedEnergyWindowZeroAllocs(t *testing.T) {
	var sink int64
	allocsV2 := testing.AllocsPerRun(100, func() {
		u, w, _ := computeEnergyIncrease(params.WindowSizeSlots*params.WindowSizePrecision, true, 500_000, 65_000, 1000, 1012, true, true)
		sink += u + w
	})
	if allocsV2 != 0 {
		t.Fatalf("hardened computeEnergyIncrease (cancelAllV2) allocs = %.1f, want 0", allocsV2)
	}
	allocsV1 := testing.AllocsPerRun(100, func() {
		u, w, _ := computeEnergyIncrease(params.WindowSizeSlots, false, 500_000, 65_000, 1000, 1012, true, false)
		sink += u + w
	})
	if allocsV1 != 0 {
		t.Fatalf("hardened computeEnergyIncrease (V1) allocs = %.1f, want 0", allocsV1)
	}
	allocsMulDiv := testing.AllocsPerRun(100, func() {
		sink += bigMulDivInt64(123_456_789_000, 90_000_000_000, 50_000_000_000)
	})
	if allocsMulDiv != 0 {
		t.Fatalf("bigMulDivInt64 allocs = %.1f, want 0", allocsMulDiv)
	}
	if sink == 0 {
		t.Fatal("unexpected zero sink")
	}
}

func BenchmarkComputeEnergyIncreaseHardenedEXEC07(b *testing.B) {
	var sink int64
	b.Run("cancelAllV2_harden", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			u, w, _ := computeEnergyIncrease(params.WindowSizeSlots*params.WindowSizePrecision, true, 500_000, 65_000, 1000, 1012, true, true)
			sink += u + w
		}
	})
	b.Run("V1_harden", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			u, w, _ := computeEnergyIncrease(params.WindowSizeSlots, false, 500_000, 65_000, 1000, 1012, true, false)
			sink += u + w
		}
	})
	b.Run("bigMulDivInt64", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			sink += bigMulDivInt64(123_456_789_000, 90_000_000_000, 50_000_000_000)
		}
	})
	_ = sink
}
