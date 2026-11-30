package rawdb

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func TestStatePrefetchPlanBoundDedupAndLogicalValues(t *testing.T) {
	db := NewMemoryDatabase()
	owner := common.BytesToAddress([]byte{0x41, 1})
	if err := WriteStateAccountLatest(db, owner, []byte("envelope")); err != nil {
		t.Fatal(err)
	}
	if err := WriteStateKVLatest(db, owner, 7, kvdomains.AccountResourceAux, []byte{0}, []byte("resource")); err != nil {
		t.Fatal(err)
	}
	plan := NewStatePrefetchPlan(3)
	first := plan.AddAccount(owner)
	second := plan.AddAccount(owner)
	if first != 0 || second != first {
		t.Fatal("account dedup")
	}
	if plan.AddKV(owner, 7, kvdomains.AccountResourceAux, []byte{0}) != 1 {
		t.Fatal("KV ID")
	}
	if plan.AddKV(owner, 8, kvdomains.AccountResourceAux, []byte{0}) != 2 {
		t.Fatal("generation not distinguished")
	}
	if plan.AddCode(common.Hash{1}) != -1 || plan.AddCode(common.Hash{}) != -1 {
		t.Fatal("plan limit or zero code hash")
	}
	if plan.AddAccount(owner) != 0 {
		t.Fatal("dedup at capacity")
	}
	seen := 0
	err := plan.Execute(db, func(i int, value []byte, present bool, err error) error {
		seen++
		want := []string{"envelope", "resource", ""}[i]
		if err != nil || string(value) != want || present != (i != 2) {
			t.Fatalf("row %d: %q/%v/%v", i, value, present, err)
		}
		return nil
	})
	if err != nil || seen != 3 {
		t.Fatalf("execute = %v visits=%d", err, seen)
	}
	if err := db.Put(stateKVLatestKey(owner, 7, kvdomains.AccountResourceAux, []byte{0}), []byte{0xff}); err != nil {
		t.Fatal(err)
	}
	var decodeError bool
	if err := plan.Execute(db, func(i int, _ []byte, present bool, err error) error {
		if i == 1 {
			decodeError = err != nil && !present
		}
		return nil
	}); err != nil || !decodeError {
		t.Fatalf("corrupt KV accepted: %v", err)
	}
}

type reversePlanReader struct{ ethdb.KeyValueReader }

func (r reversePlanReader) PrefetchBatch(keys [][]byte, visit func(int, []byte, bool, error) error) error {
	for i := len(keys) - 1; i >= 0; i-- {
		value, present, err := readStatePresentNoCopy(r.KeyValueReader, keys[i], "test")
		if err := visit(i, value, present, err); err != nil {
			return err
		}
	}
	return nil
}

func TestStatePrefetchPlanUnorderedCallbacksAndCancellation(t *testing.T) {
	db := NewMemoryDatabase()
	plan := NewStatePrefetchPlan(4)
	for i := 0; i < 4; i++ {
		plan.AddCode(common.Hash{byte(i + 1)})
	}
	stop := errors.New("cancel")
	var ids []int
	err := plan.Execute(reversePlanReader{db}, func(i int, _ []byte, _ bool, _ error) error {
		ids = append(ids, i)
		if len(ids) == 2 {
			return stop
		}
		return nil
	})
	if !errors.Is(err, stop) || len(ids) != 2 || ids[0] != 3 || ids[1] != 2 {
		t.Fatalf("visit order/cancel = %v/%v", ids, err)
	}
}

func TestStatePrefetchPlanPoolIsolationAndLargeKeys(t *testing.T) {
	largeLogical := bytes.Repeat([]byte{0x5a}, statePrefetchKeySlabSize+64)
	owner := common.BytesToAddress([]byte{0x41, 0x09})

	p1 := AcquireStatePrefetchPlan(4)
	id0 := p1.AddAccount(owner)
	id1 := p1.AddKV(owner, 3, kvdomains.ContractStorage, largeLogical)
	id2 := p1.AddKV(owner, 3, kvdomains.ContractStorage, largeLogical)
	if id0 != 0 || id1 != 1 || id2 != 1 {
		t.Fatalf("unexpected ids: %d %d %d", id0, id1, id2)
	}
	p1.Release()

	p2 := AcquireStatePrefetchPlan(4)
	defer p2.Release()
	if id := p2.AddKV(owner, 3, kvdomains.ContractStorage, largeLogical); id != 0 {
		t.Fatalf("released plan leaked previous key, id=%d", id)
	}
	if len(p2.keys) != 1 || len(p2.keys[0]) <= statePrefetchKeySlabSize {
		t.Fatalf("large key corrupted: len=%d", len(p2.keys[0]))
	}
}

func BenchmarkStatePrefetchPlanAdd(b *testing.B) {
	addrs := make([]common.Address, 64)
	slots := make([][]byte, 64)
	for i := range addrs {
		addrs[i][0] = 0x41
		addrs[i][19] = byte(i + 1)
		slots[i] = []byte(fmt.Sprintf("slot-key-%04d", i))
	}
	// Warm pool once before measurement.
	warm := AcquireStatePrefetchPlan(512)
	for i := range addrs {
		warm.AddAccount(addrs[i])
		warm.AddKV(addrs[i], 1, kvdomains.ContractStorage, slots[i])
	}
	warm.Release()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p := AcquireStatePrefetchPlan(512)
		for j := range addrs {
			p.AddAccount(addrs[j])
			p.AddKV(addrs[j], 1, kvdomains.ContractStorage, slots[j])
			p.AddKV(addrs[j], 1, kvdomains.ContractStorage, slots[j])
		}
		p.Release()
	}
}
