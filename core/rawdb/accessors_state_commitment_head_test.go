package rawdb

import (
	"bytes"
	"fmt"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestMuHashHeadStrictCodec(t *testing.T) {
	h := NewStateCommitmentHead()
	h.BlockNum = 7
	h.TxNum = 19
	h.BlockHash = common.Hash{1}
	h.ParentHash = common.Hash{2}
	encoded, err := EncodeStateCommitmentHead(h)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeStateCommitmentHead(encoded)
	if err != nil || decoded != h {
		t.Fatal("HEAD roundtrip", err)
	}
	for _, bad := range [][]byte{nil, encoded[:len(encoded)-1], append(bytes.Clone(encoded), 0), append([]byte("BADMAGIC"), encoded[8:]...)} {
		if _, err = DecodeStateCommitmentHead(bad); err == nil {
			t.Fatal("accepted malformed HEAD")
		}
	}
	h.State = [384]byte{}
	if _, err = EncodeStateCommitmentHead(h); err == nil {
		t.Fatal("accepted zero state")
	}
	h = NewStateCommitmentHead()
	h.Root[0] ^= 1
	if _, err = EncodeStateCommitmentHead(h); err == nil {
		t.Fatal("accepted state/digest mismatch")
	}
}
func TestMuHashDeltaOwnsBeforeAndChecksIntermediateChain(t *testing.T) {
	key := StateAccountLatestCommitmentKey(common.Address{0x41, 1})
	a, b, c := []byte("a"), []byte("b"), []byte("c")
	deltas, err := CoalesceStateCommitmentDeltas([]StateCommitmentDelta{{Key: key, BeforeExists: true, Before: a, AfterExists: true, After: b}, {Key: key, BeforeExists: true, Before: b, AfterExists: true, After: c}})
	if err != nil || len(deltas) != 1 || string(deltas[0].Before) != "a" || string(deltas[0].After) != "c" {
		t.Fatal("coalesce", err)
	}
	a[0] = 'X'
	b[0] = 'X'
	c[0] = 'X'
	key[0] = 'X'
	if string(deltas[0].Before) != "a" || string(deltas[0].After) != "c" {
		t.Fatal("delta borrowed caller storage")
	}
	key = StateAccountLatestCommitmentKey(common.Address{0x41, 2})
	if _, err = CoalesceStateCommitmentDeltas([]StateCommitmentDelta{{Key: key, AfterExists: true, After: []byte("b")}, {Key: key, BeforeExists: true, Before: []byte("wrong"), AfterExists: false}}); err == nil {
		t.Fatal("broken supplied intermediate chain accepted")
	}
	if _, err = StateCommitmentDeltasFromUpdates([]StateCommitmentUpdate{NewStateCommitmentPut(key, nil)}); err == nil {
		t.Fatal("after-only update silently assumed absent before")
	}
}
func TestStateGenesisRecipeStrictCodec(t *testing.T) {
	db := NewMemoryDatabase()
	defer db.Close()
	hash := common.Hash{9}
	payload := []byte(`{"Config":{}}`)
	if err := WriteStateGenesisRecipe(db, hash, payload); err != nil {
		t.Fatal(err)
	}
	got, data, present, err := ReadStateGenesisRecipe(db)
	if err != nil || !present || got != hash || !bytes.Equal(data, payload) {
		t.Fatal("recipe roundtrip", err)
	}
	raw, err := db.Get(stateGenesisRecipeKey)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 1
	if err = db.Put(stateGenesisRecipeKey, raw); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err = ReadStateGenesisRecipe(db); err == nil {
		t.Fatal("recipe corruption accepted")
	}
	if err = WriteStateGenesisRecipe(db, hash, make([]byte, MaxStateGenesisRecipeBytes+1)); err == nil {
		t.Fatal("oversized recipe accepted")
	}
}

func TestStateCommitmentElementFamilyZeroAllocs(t *testing.T) {
	addr := common.Address{0x41, 7}
	accKey := StateAccountLatestCommitmentKey(addr)
	genKey := stateKVGenerationKey(addr)
	kvKey := stateKVLatestKey(addr, 11, kvdomains.ContractStorage, []byte("slot-zero-alloc-check"))
	for _, tc := range []struct {
		name string
		key  []byte
		want byte
	}{
		{name: "account", key: accKey, want: 1},
		{name: "generation", key: genKey, want: 2},
		{name: "kv", key: kvKey, want: 3},
	} {
		if got, err := StateCommitmentElementFamily(tc.key); err != nil || got != tc.want {
			t.Fatalf("%s family = (%d,%v), want (%d,nil)", tc.name, got, err, tc.want)
		}
		if allocs := testing.AllocsPerRun(50, func() {
			if got, err := StateCommitmentElementFamily(tc.key); err != nil || got != tc.want {
				t.Fatalf("%s family = (%d,%v)", tc.name, got, err)
			}
		}); allocs != 0 {
			t.Fatalf("%s allocs = %.1f, want 0", tc.name, allocs)
		}
	}
}

func TestCoalesceStateCommitmentSingleSlabSemantics(t *testing.T) {
	k1 := stateKVLatestKey(common.Address{0x41, 1}, 1, kvdomains.ContractStorage, []byte("k1"))
	k2 := stateKVLatestKey(common.Address{0x41, 2}, 1, kvdomains.ContractStorage, []byte("k2"))
	k3 := stateKVLatestKey(common.Address{0x41, 3}, 1, kvdomains.ContractStorage, []byte("k3"))

	// A -> B -> A cancels out; nil -> empty -> []byte("z") survives sorted; append isolation holds.
	v1 := []byte("alpha")
	v2 := []byte("beta")
	v3 := []byte("z")
	deltas, err := CoalesceStateCommitmentDeltas([]StateCommitmentDelta{
		{Key: bytes.Clone(k2), BeforeExists: true, Before: v1, AfterExists: true, After: v2},
		{Key: bytes.Clone(k1), BeforeExists: false, AfterExists: true, After: []byte{}},
		{Key: bytes.Clone(k3), BeforeExists: true, Before: []byte{}, AfterExists: false},
		{Key: bytes.Clone(k2), BeforeExists: true, Before: v2, AfterExists: true, After: bytes.Clone(v1)},
		{Key: bytes.Clone(k1), BeforeExists: true, Before: []byte{}, AfterExists: true, After: v3},
	})
	if err != nil {
		t.Fatalf("coalesce: %v", err)
	}
	if len(deltas) != 2 {
		t.Fatalf("len=%d, want 2: %+v", len(deltas), deltas)
	}
	if !bytes.Equal(deltas[0].Key, k1) || deltas[0].BeforeExists || !deltas[0].AfterExists || string(deltas[0].After) != "z" {
		t.Fatalf("delta[0]=%+v", deltas[0])
	}
	if !bytes.Equal(deltas[1].Key, k3) || !deltas[1].BeforeExists || deltas[1].Before == nil || len(deltas[1].Before) != 0 || deltas[1].AfterExists || deltas[1].After != nil {
		t.Fatalf("delta[1]=%+v", deltas[1])
	}
	v3[0] = 'X'
	deltas[0].Key = append(deltas[0].Key, 0xff)
	if string(deltas[0].After) != "z" || !bytes.Equal(deltas[1].Key, k3) {
		t.Fatalf("slab isolation broken: %+v", deltas)
	}

	// Preserve BeforeKnown precedence before invalid key check.
	if _, err := StateCommitmentDeltasFromUpdates([]StateCommitmentUpdate{
		{Key: []byte("bad"), BeforeKnown: false},
	}); err == nil || !bytes.Contains([]byte(err.Error()), []byte("pre-write before image")) {
		t.Fatalf("unexpected error precedence: %v", err)
	}
}

func benchmarkCommitmentUpdates(n int) []StateCommitmentUpdate {
	updates := make([]StateCommitmentUpdate, 0, n)
	for i := 0; i < n; i++ {
		var addr common.Address
		addr[0] = 0x41
		addr[19] = byte(i)
		addr[18] = byte(i >> 8)
		key := stateKVLatestKey(addr, uint64(i/4), kvdomains.ContractStorage, []byte(fmt.Sprintf("slot-%04d", i%256)))
		before := []byte(fmt.Sprintf("before-%04d", i))
		after := []byte(fmt.Sprintf("after-%04d", i))
		u := StateCommitmentUpdate{
			Key:          key,
			Value:        after,
			BeforeKnown:  true,
			BeforeExists: true,
			Before:       before,
		}
		updates = append(updates, u)
	}
	return updates
}

func BenchmarkCoalesceStateCommitmentDeltas(b *testing.B) {
	updates := benchmarkCommitmentUpdates(400)
	deltas := make([]StateCommitmentDelta, len(updates))
	for i, u := range updates {
		deltas[i] = StateCommitmentDelta{
			Key:          u.Key,
			BeforeExists: u.BeforeExists,
			Before:       u.Before,
			AfterExists:  !u.Delete,
			After:        u.Value,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := CoalesceStateCommitmentDeltas(deltas)
		if err != nil || len(out) == 0 {
			b.Fatalf("coalesce: len=%d err=%v", len(out), err)
		}
	}
}

func BenchmarkStateCommitmentDeltasFromUpdates(b *testing.B) {
	updates := benchmarkCommitmentUpdates(400)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := StateCommitmentDeltasFromUpdates(updates)
		if err != nil || len(out) == 0 {
			b.Fatalf("fromUpdates: len=%d err=%v", len(out), err)
		}
	}
}
