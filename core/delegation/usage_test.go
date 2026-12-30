package delegation

import (
	"math"
	"math/big"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

// TestResourceUsageToFrozenBalance_AlwaysPlainDouble locks the L7 fix: the
// usage->frozen conversion must use the plain (long)(double) formula on every
// path, matching java DelegateResourceActuator.validate /
// DelegateResourceProcessor. java never applies BigInteger / harden here
// (AllowHardenResourceCalculation only switches the recovery averaging in
// ResourceProcessor.increase). Pre-fix go switched to exact big.Int under harden,
// which diverges from java at the rounding boundary.
func TestResourceUsageToFrozenBalance_AlwaysPlainDouble(t *testing.T) {
	// usage=7, totalLimit=7*P, totalWeight=1:
	//   exact big.Int  : 7*P*1 / (7*P) = 1
	//   plain double    : 7*P * (1.0/(7*P)) = 0.999...  -> (long) 0
	const usage, totalWeight = int64(7), int64(1)
	totalLimit := int64(7) * params.TRXPrecision

	got := resourceUsageToFrozenBalance(usage, totalLimit, totalWeight)

	want := int64(float64(usage) * float64(params.TRXPrecision) * (float64(totalWeight) / float64(totalLimit)))
	if got != want {
		t.Fatalf("resourceUsageToFrozenBalance = %d, want plain-double %d", got, want)
	}
	if got != 0 {
		t.Fatalf("plain-double result = %d, want 0 (proves no big.Int rounding)", got)
	}

	// Cross-check: the exact big.Int formula java does NOT use would give 1 here,
	// so the test has teeth against re-introducing the big.Int branch.
	exact := new(big.Int).Mul(big.NewInt(usage), big.NewInt(params.TRXPrecision))
	exact.Mul(exact, big.NewInt(totalWeight))
	exact.Quo(exact, big.NewInt(totalLimit))
	if exact.Int64() == got {
		t.Fatalf("test ineffective: big.Int and double agree (%d); pick a diverging triple", got)
	}
}

func TestResourceUsageToFrozenBalanceJavaDoubleSaturation(t *testing.T) {
	if got := resourceUsageToFrozenBalance(1, 0, 1); got != math.MaxInt64 {
		t.Fatalf("positive/zero limit: got %d, want MaxInt64", got)
	}
	if got := resourceUsageToFrozenBalance(0, 0, 0); got != 0 {
		t.Fatalf("zero/zero limit: got %d, want Java NaN cast 0", got)
	}
}

func TestResourceUsageLongProductBeforePromotion(t *testing.T) {
	// MaxInt64 * 1_000_000 wraps to -1_000_000 in Java.
	if got := resourceUsageToFrozenBalance(math.MaxInt64, 2, 1); got != -500_000 {
		t.Fatalf("got %d, want -500000", got)
	}
}

func TestEstimateConsumeBandWidthSizePQ(t *testing.T) {
	for _, dp := range []*state.DynamicProperties{nil, state.NewDynamicProperties()} {
		if got := EstimateConsumeBandWidthSize(dp, 0, corepb.PQScheme_FN_DSA_512); got != 1849 {
			t.Fatalf("zero addSize got %d, want 1849", got)
		}
		base := EstimateConsumeBandWidthSize(dp, params.TRXPrecision)
		for scheme, overhead := range map[corepb.PQScheme]int64{0: 0, -1: 0, corepb.PQScheme_FN_DSA_512: 1574} {
			if got := EstimateConsumeBandWidthSize(dp, params.TRXPrecision, scheme); got != base+overhead {
				t.Fatalf("scheme %v got %d, want %d", scheme, got, base+overhead)
			}
		}
	}
}

func TestDelegationWindowRequiresUnfreezeDelay(t *testing.T) {
	db := state.NewDatabase(rawdb.WrapKeyValueStore(rawdb.NewMemoryDatabase()))
	defer db.Close()
	s, err := state.New(common.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	dp := state.NewDynamicProperties()
	dp.SetAllowCancelAllUnfreezeV2(true)
	for _, days := range []int64{0, 1} {
		dp.SetUnfreezeDelayDays(days)
		addr := demandAddress(int(days))
		s.CreateAccount(addr, corepb.AccountType_Normal)
		_, _, optimized := TransferUsageFromReceiver(s, dp, addr, corepb.ResourceCode_BANDWIDTH, 1, 1, false)
		if optimized != (days > 0) {
			t.Fatalf("delay %d, optimized %t", days, optimized)
		}
	}
}

func TestDelegationLiveAndSnapshotParity(t *testing.T) {
	db := state.NewDatabase(rawdb.WrapKeyValueStore(rawdb.NewMemoryDatabase()))
	defer db.Close()
	s, err := state.New(common.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	owner := demandAddress(7)
	s.CreateAccount(owner, corepb.AccountType_Normal)
	const frozen = 1_000_000_000
	s.AddFreezeV2(owner, corepb.ResourceCode_BANDWIDTH, frozen)
	s.SetNetUsage(owner, 100)
	s.SetLatestConsumeTime(owner, 5)
	dp := state.NewDynamicProperties()
	dp.SetTotalNetWeight(dp.TotalNetLimit() / 100)
	dp.SetAllowCancelAllUnfreezeV2(true)
	const resource = corepb.ResourceCode_BANDWIDTH
	const scheme = corepb.PQScheme_FN_DSA_512
	for _, days := range []int64{0, 14} {
		dp.SetUnfreezeDelayDays(days)
		acct := s.GetAccount(owner).Copy()
		const available = frozen - 100*10_000
		if live, snapshot := AvailableFrozenV2ForDelegation(s, dp, owner, resource, 5), AvailableFrozenV2ForDelegationFromAccount(acct, dp, resource, 5); live != available || snapshot != available {
			t.Fatalf("delay %d available live=%d snapshot=%d want=%d", days, live, snapshot, available)
		}
		want := available - EstimateConsumeBandWidthSize(dp, frozen, scheme)*10_000
		if live, snapshot := CalcCanDelegatedMaxSize(s, dp, owner, resource, 5, scheme), CalcCanDelegatedMaxSizeFromAccount(acct, dp, resource, 5, scheme); live != want || snapshot != want {
			t.Fatalf("delay %d maximum live=%d snapshot=%d want=%d", days, live, snapshot, want)
		}
	}
}
