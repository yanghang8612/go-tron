package state

import corepb "github.com/tronprotocol/go-tron/proto/core"

// Frozen from 5915d3cb: pre-arena membership/complete-entry control for
// verifying exact set equivalence.
func legacyDelegationSetEqualsMap(got *legacyDelegationSet, want map[string]struct{}) bool {
	if got == nil {
		return want == nil
	}
	if want == nil || got.len() != len(want) {
		return false
	}
	for k := range want {
		if !got.contains([]byte(k)) {
			return false
		}
	}
	return true
}

func frozenLegacyDelegationEntry(key []byte, rec *corepb.DelegatedResourceAccountIndex) (charge int, fromSet, toSet map[string]struct{}) {
	// Conservative accounting includes message/entry/cache-map overhead, the
	// decoder's complete byte/header arenas, and separately owned membership
	// keys plus map buckets. Oversized rows do not allocate membership tables.
	charge = 512 + len(key) + len(rec.Account) + len(rec.ProtoReflect().GetUnknown())
	for _, list := range [][][]byte{rec.FromAccounts, rec.ToAccounts} {
		charge += cap(list) * 24
		for _, addr := range list {
			charge += len(addr)
		}
		if len(list) >= legacyDelegationSetMinimum {
			for _, addr := range list {
				charge += 96 + len(addr)
			}
		}
	}
	if charge <= legacyDelegationCacheBytes {
		fromSet = frozenLegacyDelegationMembership(rec.FromAccounts)
		toSet = frozenLegacyDelegationMembership(rec.ToAccounts)
	}
	return charge, fromSet, toSet
}

func frozenLegacyDelegationMembership(list [][]byte) map[string]struct{} {
	if len(list) < legacyDelegationSetMinimum {
		return nil
	}
	set := make(map[string]struct{}, len(list))
	for _, addr := range list {
		set[string(addr)] = struct{}{}
	}
	return set
}
