package rawdb

import (
	"bytes"
	"fmt"
	"testing"
	"unsafe"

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

func TestCommitmentCoalesceScratchPoolCapAndClear(t *testing.T) {
	itemBytes := func(s *commitmentCoalesceScratch) int {
		return int(unsafe.Sizeof(*s)) +
			cap(s.slots)*int(unsafe.Sizeof(StateCommitmentDelta{})) +
			cap(s.hashes)*int(unsafe.Sizeof(uint64(0))) +
			cap(s.buckets)*int(unsafe.Sizeof(int32(0)))
	}
	if got := itemBytes(&commitmentCoalesceScratch{}); got > commitmentCoalescePoolMaxBytes {
		t.Fatalf("empty scratch %d > %d", got, commitmentCoalescePoolMaxBytes)
	}

	over := &commitmentCoalesceScratch{
		slots:   make([]StateCommitmentDelta, 0, (1<<20)/int(unsafe.Sizeof(StateCommitmentDelta{}))+16),
		hashes:  make([]uint64, 0, 1024),
		buckets: make([]int32, 0, 2048),
	}
	if over.backingBytes() <= commitmentCoalescePoolMaxBytes {
		t.Fatalf("expected oversized fixture > 1 MiB, got %d", over.backingBytes())
	}
	// Page-rounding boundary fixture: logical capacities sum to <= 1 MiB, but
	// independent 8 KiB page rounding per slice exceeds 1 MiB and must be rejected.
	pageBoundary := &commitmentCoalesceScratch{
		slots:   make([]StateCommitmentDelta, 0, 9550),
		hashes:  make([]uint64, 0, 9550),
		buckets: make([]int32, 0, 32768),
	}
	if pageBoundary.backingBytes() <= commitmentCoalescePoolMaxBytes {
		t.Fatalf("expected page-rounded boundary fixture > 1 MiB, got %d", pageBoundary.backingBytes())
	}
	// Release must deterministically reject oversized scratch without invoking put.
	putCalls := 0
	releaseCommitmentCoalesceScratchTo(over, func(any) { putCalls++ })
	releaseCommitmentCoalesceScratchTo(pageBoundary, func(any) { putCalls++ })
	if putCalls != 0 {
		t.Fatalf("oversized scratch pooled %d times, want 0", putCalls)
	}
	// Also smoke-test the default pool wrapper.
	releaseCommitmentCoalesceScratch(over)

	// Releasable scratch must clear slots, hashes, and buckets across full capacity.
	s := &commitmentCoalesceScratch{
		slots:   make([]StateCommitmentDelta, 2, 16),
		hashes:  make([]uint64, 2, 16),
		buckets: make([]int32, 16, 32),
	}
	s.slots[0] = StateCommitmentDelta{Key: []byte("k0"), AfterExists: true, After: []byte("v0")}
	s.slots[:cap(s.slots)][15] = StateCommitmentDelta{Key: []byte("tail")}
	s.hashes[0] = 0xdeadbeef
	s.hashes[:cap(s.hashes)][15] = 0xcafebabe
	s.buckets[0] = 42
	s.buckets[15] = 99
	s.buckets[:cap(s.buckets)][31] = 123
	if s.backingBytes() > commitmentCoalescePoolMaxBytes {
		t.Fatalf("small scratch %d exceeds max bytes", s.backingBytes())
	}
	releaseCommitmentCoalesceScratchTo(s, func(any) { putCalls++ })
	if putCalls != 1 {
		t.Fatalf("small scratch pooled %d times, want 1", putCalls)
	}
	if len(s.slots) != 0 || len(s.hashes) != 0 || len(s.buckets) != 0 {
		t.Fatalf("release left non-zero slice lengths: slots=%d hashes=%d buckets=%d",
			len(s.slots), len(s.hashes), len(s.buckets))
	}
	if s.slots[:cap(s.slots)][15].Key != nil || s.slots[:cap(s.slots)][0].After != nil {
		t.Fatal("release did not clear slots across capacity")
	}
	if s.hashes[:cap(s.hashes)][0] != 0 || s.hashes[:cap(s.hashes)][15] != 0 {
		t.Fatal("release did not clear hashes across capacity")
	}
	if s.buckets[:cap(s.buckets)][0] != 0 || s.buckets[:cap(s.buckets)][15] != 0 || s.buckets[:cap(s.buckets)][31] != 0 {
		t.Fatal("release did not clear buckets across capacity")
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

func TestWithBorrowedStateCommitmentDeltasFromUpdates(t *testing.T) {
	k1 := stateKVLatestKey(common.Address{0x41, 1}, 1, kvdomains.ContractStorage, []byte("k1"))
	k2 := stateKVLatestKey(common.Address{0x41, 2}, 1, kvdomains.ContractStorage, []byte("k2"))

	// 1. Empty slice invokes fn with empty slice and zero error.
	var emptyCalls int
	if err := WithBorrowedStateCommitmentDeltasFromUpdates(nil, func(d []StateCommitmentDelta) error {
		emptyCalls++
		if d == nil || len(d) != 0 {
			t.Fatalf("expected non-nil empty deltas, got %+v", d)
		}
		return nil
	}); err != nil || emptyCalls != 1 {
		t.Fatalf("empty call = (%d, %v)", emptyCalls, err)
	}

	// 2. All-cancelled updates invoke fn with 0 surviving deltas.
	cancelled := []StateCommitmentUpdate{
		{Key: k1, BeforeKnown: true, BeforeExists: true, Before: []byte("same"), Value: []byte("other")},
		{Key: k1, BeforeKnown: true, BeforeExists: true, Before: []byte("other"), Value: []byte("same")},
	}
	var cancelledCalls int
	if err := WithBorrowedStateCommitmentDeltasFromUpdates(cancelled, func(d []StateCommitmentDelta) error {
		cancelledCalls++
		if len(d) != 0 {
			t.Fatalf("expected 0 surviving deltas, got %+v", d)
		}
		return nil
	}); err != nil || cancelledCalls != 1 {
		t.Fatalf("cancelled call = (%d, %v)", cancelledCalls, err)
	}

	// 3. Error precedence: BeforeKnown before family before consistency, without calling fn.
	if err := WithBorrowedStateCommitmentDeltasFromUpdates([]StateCommitmentUpdate{{Key: []byte("bad")}}, func([]StateCommitmentDelta) error {
		t.Fatal("fn called on missing BeforeKnown")
		return nil
	}); err == nil {
		t.Fatal("expected BeforeKnown error")
	}

	// 4. Parity with StateCommitmentDeltasFromUpdates, sorted, zero allocs after warmup, and fn error cleans scratch.
	updates := []StateCommitmentUpdate{
		{Key: k2, BeforeKnown: true, BeforeExists: true, Before: []byte("v1"), Value: []byte("v2")},
		{Key: k1, BeforeKnown: true, BeforeExists: false, Value: []byte{}},
		{Key: k1, BeforeKnown: true, BeforeExists: true, Before: []byte{}, Value: []byte("z")},
	}
	want, err := StateCommitmentDeltasFromUpdates(updates)
	if err != nil {
		t.Fatal(err)
	}
	if err := WithBorrowedStateCommitmentDeltasFromUpdates(updates, func(got []StateCommitmentDelta) error {
		if len(got) != len(want) {
			t.Fatalf("len=%d want %d", len(got), len(want))
		}
		for i := range want {
			if !bytes.Equal(got[i].Key, want[i].Key) ||
				got[i].BeforeExists != want[i].BeforeExists ||
				!bytes.Equal(got[i].Before, want[i].Before) ||
				got[i].AfterExists != want[i].AfterExists ||
				!bytes.Equal(got[i].After, want[i].After) {
				t.Fatalf("delta[%d] mismatch: got=%+v want=%+v", i, got[i], want[i])
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	wantErr := fmt.Errorf("boom")
	if gotErr := WithBorrowedStateCommitmentDeltasFromUpdates(updates, func([]StateCommitmentDelta) error {
		return wantErr
	}); gotErr != wantErr {
		t.Fatalf("fn error = %v, want %v", gotErr, wantErr)
	}
	allocs := testing.AllocsPerRun(50, func() {
		if err := WithBorrowedStateCommitmentDeltasFromUpdates(updates, func(d []StateCommitmentDelta) error {
			if len(d) != 2 {
				t.Fatalf("unexpected len %d", len(d))
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
	if !rawdbRaceEnabled && allocs != 0 {
		t.Fatalf("WithBorrowedStateCommitmentDeltasFromUpdates allocs = %.1f, want 0", allocs)
	}
}
