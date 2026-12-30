package forks_test

import (
	"testing"

	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/state"
)

// The legacy DynamicProperties getter remains an alias for proposal #51.
// The execution predicate below is independently gated by proposal #70.
func TestAliasFlags_FlipTogether(t *testing.T) {
	cases := []struct {
		name  string
		setup func(dp *state.DynamicProperties)
		check func(dp *state.DynamicProperties) bool
	}{
		{
			name:  "proposal-51 activates both legacy getters AllowStakingV2 and AllowNewResourceModel",
			setup: func(dp *state.DynamicProperties) { dp.Set("allow_new_resource_model", 1) },
			check: func(dp *state.DynamicProperties) bool {
				return dp.AllowStakingV2() && dp.AllowNewResourceModel()
			},
		},
		{
			name:  "proposal-39 activates AllowTvmShieldedToken via ShieldedTrc20",
			setup: func(dp *state.DynamicProperties) { dp.Set("allow_shielded_trc20_transaction", 1) },
			check: func(dp *state.DynamicProperties) bool {
				return dp.AllowTvmShieldedToken() && dp.AllowShieldedTrc20Transaction()
			},
		},
	}
	for _, c := range cases {
		dp := state.NewDynamicProperties()
		c.setup(dp)
		if !c.check(dp) {
			t.Errorf("%s: alias + canonical getters diverged", c.name)
		}
	}
}

func TestAllowStakingV2_ProposalRoute(t *testing.T) {
	dp := state.NewDynamicProperties()
	dp.Set(forks.ProposalParamKey(51), 1)
	if !forks.IsActive(forks.AllowNewResourceModel, 0, dp) || forks.IsActive(forks.AllowStakingV2, 0, dp) {
		t.Fatal("proposal #51 must only activate the new resource model")
	}
	dp.Set(forks.ProposalParamKey(51), 0)
	for _, days := range []int64{-1, 0, 1, 14} {
		dp.Set(forks.ProposalParamKey(70), days)
		if forks.IsActive(forks.AllowStakingV2, 0, dp) != (days > 0) {
			t.Fatalf("delay %d", days)
		}
	}
}
