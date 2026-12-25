package common

import "encoding/binary"

// knownPrecompileDiscriminants enumerates all 40 canonical TRON/EVM/PQ
// precompiled contract discriminants in a stable bit-index order (0..39) that
// fits inside a single uint64 segment-header presence mask.
var knownPrecompileDiscriminants = [...]uint64{
	// 0..7: Standard EVM precompiles
	0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08,
	// 8..9: TRON signature precompiles (AllowTvmSolidity059)
	0x09, 0x0a,
	// 10: Osaka P256VERIFY
	0x0100,
	// 11..13: Compatibility EVM + Nile EIP-4844 KZG
	0x020003, 0x020009, 0x02000a,
	// 14..17: Shielded token precompiles
	0x01000001, 0x01000002, 0x01000003, 0x01000004,
	// 18..23: Voting precompiles
	0x01000005, 0x01000006, 0x01000007, 0x01000008, 0x01000009, 0x0100000a,
	// 24..34: StakingV2 precompiles
	0x0100000b, 0x0100000c, 0x0100000d, 0x0100000e, 0x0100000f,
	0x01000010, 0x01000011, 0x01000012, 0x01000013, 0x01000014, 0x01000015,
	// 35..39: PQ1 post-quantum precompiles
	0x02000016, 0x02000017, 0x02000018, 0x02000019, 0x0200001a,
}

// KnownPrecompileDiscriminants returns a copy of all 40 canonical TRON/EVM/PQ
// precompile discriminants.
func KnownPrecompileDiscriminants() []uint64 {
	out := make([]uint64, len(knownPrecompileDiscriminants))
	copy(out, knownPrecompileDiscriminants[:])
	return out
}

// PrecompileAccountID constructs the canonical 20-byte AccountID (without 0x41
// prefix) for a precompile discriminant.
func PrecompileAccountID(disc uint64) AccountID {
	var id AccountID
	binary.BigEndian.PutUint64(id[12:20], disc)
	return id
}

// PrecompileAddress constructs the canonical 21-byte TRON Address (0x41 00..n)
// for a precompile discriminant.
func PrecompileAddress(disc uint64) Address {
	return PrecompileAccountID(disc).Address(AddressPrefixMainnet)
}

// PrecompileBitIndex maps a known precompile discriminant to its stable bit
// slot [0, 39] for uint64 presence masks.
func PrecompileBitIndex(disc uint64) (uint, bool) {
	switch {
	case disc >= 0x01 && disc <= 0x0a:
		return uint(disc - 0x01), true
	case disc == 0x0100:
		return 10, true
	case disc == 0x020003:
		return 11, true
	case disc == 0x020009:
		return 12, true
	case disc == 0x02000a:
		return 13, true
	case disc >= 0x01000001 && disc <= 0x01000015:
		return uint(14 + (disc - 0x01000001)), true
	case disc >= 0x02000016 && disc <= 0x0200001a:
		return uint(35 + (disc - 0x02000016)), true
	default:
		return 0, false
	}
}

// IsKnownPrecompileAccountID reports whether a 20-byte AccountID corresponds to
// one of the 40 canonical TRON/EVM/PQ precompiled contract addresses.
func IsKnownPrecompileAccountID(id AccountID) (uint64, bool) {
	if binary.BigEndian.Uint64(id[0:8]) != 0 || binary.BigEndian.Uint32(id[8:12]) != 0 {
		return 0, false
	}
	disc := binary.BigEndian.Uint64(id[12:20])
	if _, ok := PrecompileBitIndex(disc); !ok {
		return 0, false
	}
	return disc, true
}

// IsKnownPrecompileAddress reports whether addr is one of the 40 canonical
// TRON/EVM/PQ precompiled contract addresses.
func IsKnownPrecompileAddress(addr Address) (uint64, bool) {
	if addr[0] != AddressPrefixMainnet {
		return 0, false
	}
	return IsKnownPrecompileAccountID(addr.AccountID())
}

// PrecompileBitMaskFromAccountID returns the single-bit uint64 presence mask
// for a 20-byte AccountID, or 0 if it is not a known precompile.
func PrecompileBitMaskFromAccountID(id AccountID) uint64 {
	disc, ok := IsKnownPrecompileAccountID(id)
	if !ok {
		return 0
	}
	bit, ok := PrecompileBitIndex(disc)
	if !ok {
		return 0
	}
	return uint64(1) << bit
}

// PrecompileBitMask returns the single-bit uint64 presence mask for addr, or 0
// if addr is not a known precompile.
func PrecompileBitMask(addr Address) uint64 {
	disc, ok := IsKnownPrecompileAddress(addr)
	if !ok {
		return 0
	}
	bit, ok := PrecompileBitIndex(disc)
	if !ok {
		return 0
	}
	return uint64(1) << bit
}
