package state

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestLegacyDelegationMembershipArenaOwnedKeys(t *testing.T) {
	for _, count := range []int{0, 1, 15, 16, 17, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			values := [][]byte{nil, {}, {0}, {0xff, 0, 0x80}, []byte("a"), []byte("ab"), []byte("bc"), []byte("c"), bytes.Repeat([]byte{0x41}, 21), bytes.Repeat([]byte{0x41}, 1025)}
			list := make([][]byte, count)
			for i := range list {
				list[i] = bytes.Clone(values[i%len(values)])
			}
			want := frozenLegacyDelegationMembership(list)
			got := legacyDelegationMembership(list)
			if !legacyDelegationSetEqualsMap(got, want) {
				t.Fatal("membership differs from frozen pre-arena builder")
			}
			for _, peer := range values {
				_, wantOK := want[string(peer)]
				if len(list) < legacyDelegationSetMinimum {
					wantOK = legacyDelegationContains(list, nil, peer)
				}
				if legacyDelegationContains(list, got, peer) != wantOK {
					t.Fatalf("contains differs for %x", peer)
				}
			}
			// A map key must never borrow the record's mutable bytes, even when
			// earlier entries are empty or identical and share arena boundaries.
			for i := range list {
				for j := range list[i] {
					list[i][j] ^= 0xff
				}
				list[i] = []byte("replacement")
			}
			if !legacyDelegationSetEqualsMap(got, want) {
				t.Fatal("mutating the source changed owned keys")
			}
			for key := range want {
				got.remove([]byte(key))
				delete(want, key)
				break
			}
			if !legacyDelegationSetEqualsMap(got, want) {
				t.Fatal("deleting a key changed another key sharing the arena")
			}
		})
	}
}

func TestLegacyDelegationMembershipArenaRandomOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(20260914))
	for iteration := 0; iteration < 200; iteration++ {
		list := make([][]byte, rng.Intn(400))
		for i := range list {
			if i > 0 && rng.Intn(3) == 0 {
				list[i] = list[rng.Intn(i)]
				continue
			}
			list[i] = make([]byte, rng.Intn(130))
			_, _ = rng.Read(list[i])
		}
		want, got := frozenLegacyDelegationMembership(list), legacyDelegationMembership(list)
		if !legacyDelegationSetEqualsMap(got, want) {
			t.Fatalf("iteration %d: set differs", iteration)
		}
	}
}

func TestLegacyDelegationMembershipArenaDirectOversizeFallback(t *testing.T) {
	// Production complete-row admission rejects this before constructing a
	// table. A direct call still uses the original builder instead of requesting
	// an oversized/overflowed contiguous arena. Aliases keep input size small.
	peer := bytes.Repeat([]byte{0x41}, legacyDelegationCacheBytes/legacyDelegationSetMinimum+1)
	list := make([][]byte, legacyDelegationSetMinimum)
	for i := range list {
		list[i] = peer
	}
	set := legacyDelegationMembership(list)
	if set.len() != 1 || !legacyDelegationContains(nil, set, peer) {
		t.Fatal("direct oversized call lost duplicate membership")
	}
	peer[0] = 0x42
	if legacyDelegationContains(nil, set, peer) {
		t.Fatal("oversized fallback borrowed mutable bytes")
	}
}

func TestLegacyDelegationMembershipArenaEntryBudget(t *testing.T) {
	for _, degree := range []int{15, 16, 10_000, 250_000, 400_000, 600_000} {
		t.Run(fmt.Sprint(degree), func(t *testing.T) {
			peer := bytes.Repeat([]byte{0x41}, 21)
			list := make([][]byte, degree)
			for i := range list {
				list[i] = peer
			}
			record := &corepb.DelegatedResourceAccountIndex{Account: []byte("owner"), ToAccounts: list}
			got := newLegacyDelegationEntry([]byte("key"), record)
			wantCharge, _, wantTo := frozenLegacyDelegationEntry([]byte("key"), record)
			if got.key != "key" || got.record != record {
				t.Fatal("entry changed key or record ownership")
			}
			if degree < legacyDelegationSetMinimum {
				if got.toSet != nil || wantTo != nil {
					t.Fatal("below-threshold entry built membership set")
				}
			} else if degree <= 400_000 {
				// Compact 21-byte noscan set + 64 MiB cache must keep O(1)
				// membership active for real mainnet mega-delegators (250k-400k+).
				if got.toSet == nil || got.charge > legacyDelegationCacheBytes {
					t.Fatalf("degree=%d expected resident O(1) set within budget: set=%v charge=%d budget=%d", degree, got.toSet != nil, got.charge, legacyDelegationCacheBytes)
				}
				if !legacyDelegationSetEqualsMap(got.toSet, frozenLegacyDelegationMembership(list)) {
					t.Fatal("compact membership set disagrees with oracle")
				}
			} else if degree == 600_000 {
				// Base (~47.4 MiB) fits in 64 MiB, while base + set (~76.2 MiB)
				// exceeds 64 MiB: must admit map-free without bypassing the cache.
				if got.charge > legacyDelegationCacheBytes || got.toSet != nil || wantCharge <= legacyDelegationCacheBytes {
					t.Fatalf("degree=%d expected map-free admission: charge=%d set=%v wantCharge=%d", degree, got.charge, got.toSet != nil, wantCharge)
				}
			}
			cache := &legacyDelegationCache{entries: make(map[string]*legacyDelegationEntry)}
			cache.admit(got)
			assertDelegationCacheBounds(t, cache)
			if got.charge <= legacyDelegationCacheBytes && cache.entries[got.key] != got {
				t.Fatal("fitting entry was bypassed")
			}
			if got.charge > legacyDelegationCacheBytes && (got.toSet != nil || cache.entries[got.key] != nil) {
				t.Fatal("oversized row built or retained membership")
			}
		})
	}
}
