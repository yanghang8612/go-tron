package domains

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestOverlayPutDeleteAndParentReadThrough(t *testing.T) {
	owner := testAddress(0x21)
	parent := NewMemoryStore()
	if err := parent.DomainPut(owner, kvdomains.SystemDynamicProperty, []byte("k"), []byte("parent")); err != nil {
		t.Fatal(err)
	}
	overlay := NewOverlay(parent)

	got, ok, err := overlay.GetLatest(owner, kvdomains.SystemDynamicProperty, []byte("k"))
	if err != nil || !ok || string(got) != "parent" {
		t.Fatalf("parent read-through = %q ok=%v err=%v", got, ok, err)
	}
	if err := overlay.DomainPut(owner, kvdomains.SystemDynamicProperty, []byte("k"), []byte("overlay")); err != nil {
		t.Fatal(err)
	}
	got, ok, err = overlay.GetLatest(owner, kvdomains.SystemDynamicProperty, []byte("k"))
	if err != nil || !ok || string(got) != "overlay" {
		t.Fatalf("overlay put = %q ok=%v err=%v", got, ok, err)
	}
	if err := overlay.DomainDel(owner, kvdomains.SystemDynamicProperty, []byte("k")); err != nil {
		t.Fatal(err)
	}
	if got, ok, err = overlay.GetLatest(owner, kvdomains.SystemDynamicProperty, []byte("k")); err != nil || ok {
		t.Fatalf("overlay delete = %q ok=%v err=%v", got, ok, err)
	}
}

func TestOverlayPrefixDeleteOrdersAgainstExactWrites(t *testing.T) {
	owner := testAddress(0x22)
	parent := NewMemoryStore()
	_ = parent.DomainPut(owner, kvdomains.SystemDelegation, []byte("aa/1"), []byte("parent-1"))
	_ = parent.DomainPut(owner, kvdomains.SystemDelegation, []byte("bb/1"), []byte("parent-2"))
	overlay := NewOverlay(parent)

	if err := overlay.DomainPut(owner, kvdomains.SystemDelegation, []byte("aa/new-before"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := overlay.DomainDelPrefix(owner, kvdomains.SystemDelegation, []byte("aa/")); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := overlay.GetLatest(owner, kvdomains.SystemDelegation, []byte("aa/1")); err != nil || ok {
		t.Fatalf("prefix delete should hide parent key: ok=%v err=%v", ok, err)
	}
	if _, ok, err := overlay.GetLatest(owner, kvdomains.SystemDelegation, []byte("aa/new-before")); err != nil || ok {
		t.Fatalf("prefix delete should hide earlier overlay key: ok=%v err=%v", ok, err)
	}
	got, ok, err := overlay.GetLatest(owner, kvdomains.SystemDelegation, []byte("bb/1"))
	if err != nil || !ok || string(got) != "parent-2" {
		t.Fatalf("unmatched parent key = %q ok=%v err=%v", got, ok, err)
	}

	if err := overlay.DomainPut(owner, kvdomains.SystemDelegation, []byte("aa/new-after"), []byte("new")); err != nil {
		t.Fatal(err)
	}
	got, ok, err = overlay.GetLatest(owner, kvdomains.SystemDelegation, []byte("aa/new-after"))
	if err != nil || !ok || string(got) != "new" {
		t.Fatalf("post-prefix put = %q ok=%v err=%v", got, ok, err)
	}
}

func TestOverlayFlushAndDiscard(t *testing.T) {
	owner := testAddress(0x23)
	dst := NewMemoryStore()
	overlay := NewOverlay(nil)
	_ = overlay.DomainPut(owner, kvdomains.SystemReward, []byte("cycle/1"), []byte("one"))
	_ = overlay.DomainPut(owner, kvdomains.SystemReward, []byte("cycle/2"), []byte("two"))
	_ = overlay.DomainDelPrefix(owner, kvdomains.SystemReward, []byte("cycle/1"))

	if err := overlay.FlushTo(dst); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := dst.GetLatest(owner, kvdomains.SystemReward, []byte("cycle/1")); err != nil || ok {
		t.Fatalf("flushed prefix delete left cycle/1: ok=%v err=%v", ok, err)
	}
	got, ok, err := dst.GetLatest(owner, kvdomains.SystemReward, []byte("cycle/2"))
	if err != nil || !ok || string(got) != "two" {
		t.Fatalf("flushed cycle/2 = %q ok=%v err=%v", got, ok, err)
	}
	if len(overlay.Mutations()) != 0 {
		t.Fatal("FlushTo must clear overlay mutations")
	}

	_ = overlay.DomainPut(owner, kvdomains.SystemReward, []byte("x"), []byte("y"))
	overlay.Discard()
	if _, ok, err := overlay.GetLatest(owner, kvdomains.SystemReward, []byte("x")); err != nil || ok {
		t.Fatalf("discarded overlay key visible: ok=%v err=%v", ok, err)
	}
}

func TestOverlayHooksAndMetrics(t *testing.T) {
	owner := testAddress(0x24)
	var mutations []Mutation
	var gets []GetEvent
	overlay := NewOverlay(NewMemoryStore(), WithHooks(Hooks{
		OnMutation: func(m Mutation) { mutations = append(mutations, m) },
		OnGetLatest: func(e GetEvent) {
			gets = append(gets, e)
		},
	}))
	if err := overlay.DomainPut(owner, kvdomains.ContractABI, []byte("abi"), []byte{}); err != nil {
		t.Fatal(err)
	}
	got, ok, err := overlay.GetLatest(owner, kvdomains.ContractABI, []byte("abi"))
	if err != nil || !ok || len(got) != 0 {
		t.Fatalf("empty value should be present: got=%x ok=%v err=%v", got, ok, err)
	}
	if len(mutations) != 1 || mutations[0].Kind != MutationPut {
		t.Fatalf("mutation hook = %+v", mutations)
	}
	if len(gets) != 1 || gets[0].Source != GetSourceOverlay || !gets[0].Found {
		t.Fatalf("get hook = %+v", gets)
	}
	metrics := overlay.Metrics()
	if metrics.Gets != 1 || metrics.Puts != 1 || metrics.OverlayHits != 1 {
		t.Fatalf("metrics = %+v", metrics)
	}

	mutations[0].Key[0] = 'x'
	if bytes.Equal(overlay.Mutations()[0].Key, mutations[0].Key) {
		t.Fatal("mutation hook leaked mutable overlay key storage")
	}
}

func TestOverlayOwnsMutationInputs(t *testing.T) {
	owner := testAddress(0x26)
	overlay := NewOverlay(nil)
	key := []byte("key")
	value := []byte("value")
	if err := overlay.DomainPut(owner, kvdomains.ContractStorage, key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'x'
	value[0] = 'x'

	got, ok, err := overlay.GetLatest(owner, kvdomains.ContractStorage, []byte("key"))
	if err != nil || !ok || string(got) != "value" {
		t.Fatalf("owned mutation = %q ok=%v err=%v", got, ok, err)
	}
	mutations := overlay.Mutations()
	if len(mutations) != 1 || string(mutations[0].Key) != "key" || string(mutations[0].Value) != "value" {
		t.Fatalf("mutations = %+v", mutations)
	}
}

type ownedFlushWriter struct {
	key   []byte
	value []byte
}

type ownedMutationBatchWriter struct {
	ownedFlushWriter
	mutations []Mutation
}

func (w *ownedMutationBatchWriter) DomainApplyEncodedOwnedMutations(mutations []Mutation) error {
	w.mutations = append([]Mutation(nil), mutations...)
	return nil
}

func (*ownedFlushWriter) DomainPut(common.Address, kvdomains.KVDomain, []byte, []byte) error {
	return errors.New("unexpected defensive put")
}
func (*ownedFlushWriter) DomainDel(common.Address, kvdomains.KVDomain, []byte) error {
	return errors.New("unexpected defensive delete")
}
func (*ownedFlushWriter) DomainDelPrefix(common.Address, kvdomains.KVDomain, []byte) error {
	return nil
}
func (w *ownedFlushWriter) DomainPutOwned(_ common.Address, _ kvdomains.KVDomain, key, value []byte) error {
	w.key, w.value = key, value
	return nil
}
func (*ownedFlushWriter) DomainDelOwned(common.Address, kvdomains.KVDomain, []byte) error {
	return nil
}

func TestOverlayFlushTransfersOwnedMutationStorage(t *testing.T) {
	overlay := NewOverlay(nil)
	if err := overlay.DomainPut(testAddress(0x29), kvdomains.ContractStorage, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	view := overlay.mutationsView()[0]
	writer := new(ownedFlushWriter)
	if err := overlay.FlushTo(writer); err != nil {
		t.Fatal(err)
	}
	if &writer.key[0] != &view.Key[0] || &writer.value[0] != &view.Value[0] {
		t.Fatal("FlushTo cloned storage before owned writer")
	}
}

func TestOverlayFlushPrefersOwnedMutationBatch(t *testing.T) {
	overlay := NewOverlay(nil)
	owner := testAddress(0x2b)
	if err := overlay.DomainPut(owner, kvdomains.ContractStorage, []byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	view := overlay.mutationsView()[0]
	writer := new(ownedMutationBatchWriter)
	if err := overlay.FlushTo(writer); err != nil {
		t.Fatal(err)
	}
	if len(writer.mutations) != 1 || &writer.mutations[0].Key[0] != &view.Key[0] {
		t.Fatal("FlushTo did not transfer the original ordered mutation batch")
	}
	if len(overlay.mutationsView()) != 0 {
		t.Fatal("successful batch flush did not discard overlay mutations")
	}
}

func TestOverlayFlushTransferPreservesPublicInputOwnership(t *testing.T) {
	overlay := NewOverlay(nil)
	key := []byte("public-key")
	value := []byte("public-value")
	if err := overlay.DomainPut(testAddress(0x2a), kvdomains.ContractStorage, key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'X'
	value[0] = 'X'
	writer := new(ownedFlushWriter)
	if err := overlay.FlushTo(writer); err != nil {
		t.Fatal(err)
	}
	if string(writer.key) != "public-key" || string(writer.value) != "public-value" {
		t.Fatalf("public mutation input leaked through ownership transfer: key=%q value=%q", writer.key, writer.value)
	}
}

func TestOverlayRejectsUnregisteredDomain(t *testing.T) {
	owner := testAddress(0x25)
	overlay := NewOverlay(nil)
	if err := overlay.DomainPut(owner, kvdomains.KVDomain(0x0099), []byte("k"), []byte("v")); err == nil {
		t.Fatal("unregistered domain accepted")
	}
	if _, _, err := overlay.GetLatest(owner, kvdomains.KVDomain(0x0099), []byte("k")); err == nil {
		t.Fatal("unregistered domain read accepted")
	}
}

type failingOwnedMutationBatchWriter struct {
	ownedFlushWriter
	err error
}

func (w *failingOwnedMutationBatchWriter) DomainApplyEncodedOwnedMutations([]Mutation) error {
	return w.err
}

type noopEncodedOwnedBatchWriter struct {
	ownedFlushWriter
	count int
}

func (w *noopEncodedOwnedBatchWriter) DomainApplyEncodedOwnedMutations(mutations []Mutation) error {
	w.count += len(mutations)
	return nil
}

func TestOverlayFlushRetainsAndCapsOpsCapacity(t *testing.T) {
	owner := testAddress(0x2c)
	overlay := NewOverlay(nil)
	overlay.ReserveMutations(64)
	if cap(overlay.ops) < 64 {
		t.Fatalf("ReserveMutations(64) cap = %d, want >= 64", cap(overlay.ops))
	}
	if err := overlay.DomainPut(owner, kvdomains.ContractStorage, []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	origFirst := &overlay.ops[0]
	origCap := cap(overlay.ops)

	// Failing batch flush MUST restore o.ops intact.
	failErr := errors.New("batch apply failed")
	if err := overlay.FlushTo(&failingOwnedMutationBatchWriter{err: failErr}); !errors.Is(err, failErr) {
		t.Fatalf("failing FlushTo err = %v, want %v", err, failErr)
	}
	if len(overlay.ops) != 1 || string(overlay.ops[0].Key) != "k1" || string(overlay.ops[0].Value) != "v1" {
		t.Fatalf("failing FlushTo corrupted restored ops: %+v", overlay.ops)
	}

	// Successful batch flush retains backing slice up to maxRetainedOverlayOps
	// and zeroes flushed slots so old byte references are not retained.
	writer := new(ownedMutationBatchWriter)
	if err := overlay.FlushTo(writer); err != nil {
		t.Fatal(err)
	}
	if len(overlay.ops) != 0 || cap(overlay.ops) != origCap {
		t.Fatalf("post-FlushTo ops len/cap = %d/%d, want 0/%d", len(overlay.ops), cap(overlay.ops), origCap)
	}
	backing := overlay.ops[:1]
	if backing[0].Key != nil || backing[0].Value != nil {
		t.Fatalf("Discard left uncleared mutation pointers in backing array: %+v", backing[0])
	}
	if err := overlay.DomainPut(owner, kvdomains.ContractStorage, []byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if &overlay.ops[0] != origFirst {
		t.Fatal("subsequent DomainPut did not reuse retained ops backing array")
	}

	// Explicit Discard() also clears elements while retaining bounded cap.
	overlay.Discard()
	if len(overlay.ops) != 0 || cap(overlay.ops) != origCap {
		t.Fatalf("post-Discard ops len/cap = %d/%d, want 0/%d", len(overlay.ops), cap(overlay.ops), origCap)
	}
	if overlay.ops[:1][0].Key != nil || overlay.ops[:1][0].Value != nil {
		t.Fatal("Discard left uncleared element references")
	}

	// Oversized cap (> maxRetainedOverlayOps) MUST be dropped on Discard/FlushTo.
	overlay.ReserveMutations(maxRetainedOverlayOps + 1)
	if cap(overlay.ops) <= maxRetainedOverlayOps {
		t.Fatalf("oversized ReserveMutations cap = %d, want > %d", cap(overlay.ops), maxRetainedOverlayOps)
	}
	if err := overlay.DomainPut(owner, kvdomains.ContractStorage, []byte("big"), []byte("val")); err != nil {
		t.Fatal(err)
	}
	if err := overlay.FlushTo(new(noopEncodedOwnedBatchWriter)); err != nil {
		t.Fatal(err)
	}
	if overlay.ops != nil || cap(overlay.ops) != 0 {
		t.Fatalf("oversized ops backing array was retained: len=%d cap=%d", len(overlay.ops), cap(overlay.ops))
	}

	// SharedDomainTx.ReserveMutations forwards to underlying overlay cleanly.
	tx := NewSharedDomainTx(SharedDomainTxConfig{Writer: new(noopEncodedOwnedBatchWriter)})
	tx.ReserveMutations(128)
	if cap(tx.overlay.ops) < 128 {
		t.Fatalf("SharedDomainTx.ReserveMutations(128) cap = %d, want >= 128", cap(tx.overlay.ops))
	}
	if err := tx.DomainPutOwned(owner, kvdomains.ContractStorage, []byte("txk"), []byte("txv")); err != nil {
		t.Fatal(err)
	}
	if err := tx.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(tx.overlay.ops) != 0 || cap(tx.overlay.ops) < 128 {
		t.Fatalf("SharedDomainTx post-Flush ops len/cap = %d/%d, want 0/>=128", len(tx.overlay.ops), cap(tx.overlay.ops))
	}
}

func BenchmarkOverlayFlushEncodedOwnedBatch(b *testing.B) {
	const count = 256
	owner := testAddress(0x2d)
	keys := make([][]byte, count)
	vals := make([][]byte, count)
	for i := range count {
		keys[i] = []byte{byte(i >> 8), byte(i), 0xaa, 0xbb}
		vals[i] = []byte{byte(i), 0x11, 0x22, 0x33}
	}
	overlay := NewOverlay(nil, withoutPendingReadIndex())
	sink := new(noopEncodedOwnedBatchWriter)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		overlay.ReserveMutations(count)
		for i := range count {
			if err := overlay.appendOwnedMutation(Mutation{
				Kind:   MutationPut,
				Owner:  owner,
				Domain: kvdomains.ContractStorage,
				Key:    keys[i],
				Value:  vals[i],
			}); err != nil {
				b.Fatal(err)
			}
		}
		if err := overlay.FlushTo(sink); err != nil {
			b.Fatal(err)
		}
	}
}
