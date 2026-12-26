package forks

// proposalBaseCreationVersion records the Mainnet ForkBlockVersion required by
// java-tron ProposalUtil.java before a governance proposal for parameter ID
// may be created. Network-dependent release forks (4.8.1, 4.8.2.3, 4.8.2.4,
// 4.8.3, and Nile PQ1) are resolved dynamically in ProposalCreationVersion.
//
// Runtime feature execution in java-tron reads DynamicProperties directly via
// forks.IsActive(flag, blockNum, dp) without consulting ForkController; SR
// software-version quorums gate proposal creation (actuator/proposal_validation.go)
// and explicit PassVersion checks (such as ProposalService #21 side effects).
var proposalBaseCreationVersion = map[int64]int32{
	17: VersionEnergyLimit, // lower gate; upper sunset (!VERSION_3_2_2) is enforced in validateProposalForkGate
	19: 6,
	20: 7, 21: 7, 22: 7, 23: 7,
	24: 8, 25: 8, 26: 8,
	29: 9, 30: 9, 31: 9, 32: 9, 33: 9,
	35: 10,
	39: 17,
	40: 19, 41: 19, 44: 19, 45: 19, 46: 19, // #44 also enforces a VERSION_4_8_1 sunset/disable gate
	47: 20, 48: 20, 49: 20,
	51: 21, 52: 21,
	53: 22, 59: 22, 61: 22, 62: 22,
	60: 23, 63: 23,
	65: 24, 66: 24,
	67: 25, 68: 25, 69: 25,
	70: 26, 71: 26, 72: 26, 73: 26, 74: 26, 75: 26,
	76: 28, 77: 28, 78: 28,
	79: 29,
	81: 30, 82: 30,
	87: 31,
	83: 32, 88: 32, 89: 32,
	92: 34, 94: 34, // VERSION_4_8_1 (wire 34 on Mainnet, wire 33 on Nile)
	95: 36, 96: 36, 97: 36, 98: 36,
}

// ProposalCreationVersion returns the wire ForkBlockVersion that must have
// activated on the target network (Mainnet when nile is false, Nile when nile
// is true) before parameter id can be proposed in ProposalCreateContract.
// Returns (0, false) when parameter id has no version-quorum creation gate or
// is unsupported on the selected network (e.g. Nile-only PQ IDs 1000/1001 on
// Mainnet).
func ProposalCreationVersion(id int64, nile bool) (int32, bool) {
	switch id {
	case 99:
		return Version4822(nile) + 1, true
	case 102:
		return Version4822(nile) + 2, true
	case 100, 101, 103, 104:
		return Version483(nile), true
	case 1000, 1001:
		if !nile {
			return 0, false
		}
		return 37, true
	}
	v, ok := proposalBaseCreationVersion[id]
	if !ok {
		return 0, false
	}
	if nile && v == 34 {
		return 33, true
	}
	return v, true
}
