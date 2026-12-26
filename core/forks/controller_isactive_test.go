package forks

import (
	"testing"

	"github.com/ethereum/go-ethereum/core/rawdb"
)

func TestProposalCreationVersion_MainnetAndNileParity(t *testing.T) {
	// Ungated early parameters have no version-quorum creation requirement.
	for _, id := range []int64{0, 15, 16, 18} {
		if v, ok := ProposalCreationVersion(id, false); ok || v != 0 {
			t.Errorf("Mainnet ProposalCreationVersion(%d) = (%d, %v), want (0, false)", id, v, ok)
		}
		if v, ok := ProposalCreationVersion(id, true); ok || v != 0 {
			t.Errorf("Nile ProposalCreationVersion(%d) = (%d, %v), want (0, false)", id, v, ok)
		}
	}

	// Verify historical (#21 VERSION_3_5=7, #26 VERSION_3_6=8), Nile 4.8.1 swap
	// (#92/#94: 34 Mainnet vs 33 Nile), and v4.8.2.3..v4.8.3 release offsets.
	cases := []struct {
		id      int64
		mainnet int32
		nile    int32
	}{
		{17, VersionEnergyLimit, VersionEnergyLimit},
		{21, 7, 7},
		{26, 8, 8},
		{30, 9, 9},
		{92, 34, 33},
		{94, 34, 33},
		{95, 36, 36},
		{96, 36, 36},
		{97, 36, 36},
		{98, 36, 36},
		{99, 38, 39},
		{102, 39, 40},
		{100, 40, 41},
		{101, 40, 41},
		{103, 40, 41},
		{104, 40, 41},
	}
	for _, tc := range cases {
		if got, ok := ProposalCreationVersion(tc.id, false); !ok || got != tc.mainnet {
			t.Errorf("Mainnet ProposalCreationVersion(%d) = (%d, %v), want (%d, true)", tc.id, got, ok, tc.mainnet)
		}
		if got, ok := ProposalCreationVersion(tc.id, true); !ok || got != tc.nile {
			t.Errorf("Nile ProposalCreationVersion(%d) = (%d, %v), want (%d, true)", tc.id, got, ok, tc.nile)
		}
	}

	// Nile PQ1 parameters (1000, 1001) are Nile-only at wire version 37.
	for _, id := range []int64{1000, 1001} {
		if got, ok := ProposalCreationVersion(id, false); ok || got != 0 {
			t.Errorf("Mainnet ProposalCreationVersion(%d) = (%d, %v), want (0, false)", id, got, ok)
		}
		if got, ok := ProposalCreationVersion(id, true); !ok || got != 37 {
			t.Errorf("Nile ProposalCreationVersion(%d) = (%d, %v), want (37, true)", id, got, ok)
		}
	}
}

func TestForkController_PassAtBlockEnergyLimit(t *testing.T) {
	fc := NewForkController(rawdb.NewMemoryDatabase())
	fc.SetEnergyLimitForkBlockNum(4_727_890)

	if fc.PassAtBlock(VersionEnergyLimit, 4_727_889, 0, 21_600_000) {
		t.Fatal("VersionEnergyLimit must not pass before energyLimitForkBlockNum")
	}
	if !fc.PassAtBlock(VersionEnergyLimit, 4_727_890, 0, 21_600_000) {
		t.Fatal("VersionEnergyLimit must pass at energyLimitForkBlockNum")
	}
}
