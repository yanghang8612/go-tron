package rawdb

import (
	"bytes"
	"context"
	"reflect"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

type hotCacheCountingView struct {
	StateHistoryReadView
	chunkGets    int
	postingSeeks int
	changeSets   int
}

func (v *hotCacheCountingView) Get(key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, stateHistorySharedChunkPrefix) {
		v.chunkGets++
	}
	return v.StateHistoryReadView.Get(key)
}

func (v *hotCacheCountingView) NewIterator(prefix, start []byte) ethdb.Iterator {
	if bytes.HasPrefix(prefix, stateChangePostingPrefix) {
		v.postingSeeks++
	}
	if bytes.Equal(prefix, stateChangeSetPrefix) {
		v.changeSets++
	}
	return v.StateHistoryReadView.NewIterator(prefix, start)
}

func TestStateHistoryHotTailBlockCacheSharedPackAndReorgSafety(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	ownerA := common.Address{0x41, 0x11}
	ownerB := common.Address{0x41, 0x12}
	keyA := []byte("slot-a")
	keyB := []byte("slot-b")
	keyMiss := []byte("slot-miss")

	for block := uint64(2); block <= 5; block++ {
		rows := []*StateDomainChange{
			{
				BlockNum: block, Seq: 1, TxNum: block * 100,
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyA,
				PrevExists: true, Prev: []byte{byte(block), 0xa1},
			},
			{
				BlockNum: block, Seq: 2, TxNum: block*100 + 5,
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerB, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyB,
				PrevExists: true, Prev: []byte{byte(block), 0xb2},
			},
		}
		if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
			t.Fatal(err)
		}
		writeHistoryReadViewSharedFixture(t, f.KeyValueStore, block)
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	hotCache := NewStateHistoryHotTailCache()

	view1Raw, release1, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted1 := &hotCacheCountingView{StateHistoryReadView: view1Raw}
	v1 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted1, hotCache, 0)

	// Request 1 warms both chunk cache and tip block cache for blocks 2..5.
	batch1, err := ReadFirstStateKVChangesByKeysBlockRange(v1, 1, 5, 100, 1000, ownerA, 1, kvdomains.ContractStorage, [][]byte{keyA, keyMiss})
	_ = release1()
	if err != nil {
		t.Fatal(err)
	}
	if batch1[string(keyA)] == nil || !bytes.Equal(batch1[string(keyA)].Prev, []byte{2, 0xa1}) || batch1[string(keyMiss)] != nil {
		t.Fatalf("unexpected request 1 batch result: %+v", batch1)
	}
	if counted1.chunkGets == 0 {
		t.Fatal("expected first request to read shared chunks")
	}

	// Request 2 opens a brand new view sharing hotCache and queries ownerB -> 0 chunk reads!
	view2Raw, release2, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted2 := &hotCacheCountingView{StateHistoryReadView: view2Raw}
	v2 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted2, hotCache, 0)
	gotB, err := ReadFirstStateDomainChangeByKeyBlockRange(v2, 1, 5, 100, 1000, StateFlatDomainKVLatest, ownerB, 1, kvdomains.ContractStorage, keyB)
	_ = release2()
	if err != nil {
		t.Fatal(err)
	}
	if gotB == nil || !bytes.Equal(gotB.Prev, []byte{2, 0xb2}) {
		t.Fatalf("unexpected cached block lookup for ownerB: %+v", gotB)
	}
	if counted2.chunkGets != 0 {
		t.Fatalf("expected 0 chunk reads on hot block cache hit, got %d", counted2.chunkGets)
	}

	// Sub-block tx window falls back accurately inside cached block 2 (tx 200 vs 205).
	view3Raw, release3, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	v3 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), view3Raw, hotCache, 0)
	gotSub, err := ReadFirstStateDomainChangeByKeyBlockRange(v3, 1, 5, 200, 1000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA)
	_ = release3()
	if err != nil {
		t.Fatal(err)
	}
	if gotSub == nil || gotSub.BlockNum != 3 {
		t.Fatalf("expected block 3 when targetTxNum=200 skips block 2 row at tx 200, got %+v", gotSub)
	}

	// Simulate reorg at block 2 changing pack digest -> cache must miss and read new value.
	if err := WriteStateDomainChangeBlockRows(f, []*StateDomainChange{
		{
			BlockNum: 2, Seq: 1, TxNum: 200,
			FlatDomain: StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyA,
			PrevExists: true, Prev: []byte("reorg-v2"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	view4Raw, release4, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	v4 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), view4Raw, hotCache, 0)
	gotReorg, err := ReadFirstStateDomainChangeByKeyBlockRange(v4, 1, 5, 100, 1000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA)
	_ = release4()
	if err != nil {
		t.Fatal(err)
	}
	if gotReorg == nil || !bytes.Equal(gotReorg.Prev, []byte("reorg-v2")) {
		t.Fatalf("reorged block pack served stale cached entry: %+v", gotReorg)
	}

	// Repaired (seq > 0) complex fixture with hotCache must match uncached oracle byte-for-byte.
	rf, rOwner := queryTailFixture(t)
	rv, rRelease, err := AcquireStateHistoryReadView(rf)
	if err != nil {
		t.Fatal(err)
	}
	defer rRelease()
	rHot := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), rv, NewStateHistoryHotTailCache(), 0)
	for _, k := range [][]byte{{0}, {1}, {2}, []byte("not-in-history")} {
		want, err := ReadFirstStateDomainChangeByKeyBlockRange(rv, 1, 10, 100, 2000, StateFlatDomainKVLatest, rOwner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ReadFirstStateDomainChangeByKeyBlockRange(rHot, 1, 10, 100, 2000, StateFlatDomainKVLatest, rOwner, 1, kvdomains.ContractStorage, k)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("repaired hotCache parity mismatch for key %x: got=%+v want=%+v err=%v", k, got, want, err)
		}
	}
}

func TestStateHistorySolidPostingCacheHitAbsenceAndExtension(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	owner := common.Address{0x41, 0x22}
	keyHit := []byte("dp-hit")
	keyExt := []byte("dp-ext")
	keyUnchecked := []byte("dp-unsolid")

	writeBlockRow := func(block uint64, key []byte, prev []byte) {
		row := &StateDomainChange{
			BlockNum: block, Seq: 1, TxNum: block * 10,
			FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 0, Domain: kvdomains.SystemDynamicProperty, Key: key,
			PrevExists: true, Prev: prev,
		}
		if err := WriteStateDomainChangeBlockRows(f, []*StateDomainChange{row}); err != nil {
			t.Fatal(err)
		}
		if block <= 100 {
			if err := WriteStateDomainChangePostingIndex(f, row); err != nil {
				t.Fatal(err)
			}
		}
	}

	writeBlockRow(30, keyHit, []byte("b3"))
	writeBlockRow(90, keyExt, []byte("b5"))
	writeBlockRow(110, keyUnchecked, []byte("b7-v1"))
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 100, common.Hash{6}); err != nil {
		t.Fatal(err)
	}

	hotCache := NewStateHistoryHotTailCache()

	// Step 1: Query >64 blocks (1..120) with solidBlock = 80 across indexed head 100.
	// keyHit (at 30 <= 80) caches hit; keyExt (absent in 2..80, present at 90 > 80) caches absence in 2..80.
	r1Raw, rel1, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	c1 := &hotCacheCountingView{StateHistoryReadView: r1Raw}
	v1 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), c1, hotCache, 80)
	res1, err := ReadFirstStateKVChangesByKeysBlockRange(v1, 1, 120, 10, 10000, owner, 0, kvdomains.SystemDynamicProperty, [][]byte{keyHit, keyExt, keyUnchecked})
	_ = rel1()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(res1[string(keyHit)].Prev, []byte("b3")) || !bytes.Equal(res1[string(keyExt)].Prev, []byte("b5")) || !bytes.Equal(res1[string(keyUnchecked)].Prev, []byte("b7-v1")) {
		t.Fatalf("unexpected initial results: %+v", res1)
	}
	if c1.postingSeeks == 0 {
		t.Fatal("expected initial request to seek posting index")
	}

	// Step 2: Advance solidBlock -> 100 and modify unsolid block 110 -> must bypass posting seek for keyHit,
	// extend keyExt cleanly from [2..80] to 81..100, and pick up updated unsolid block 110!
	writeBlockRow(110, keyUnchecked, []byte("b7-v2"))
	r2Raw, rel2, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	c2 := &hotCacheCountingView{StateHistoryReadView: r2Raw}
	v2 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), c2, hotCache, 100)

	// Re-query only keyHit across 1..100 -> zero posting seeks!
	hitOnly, err := ReadFirstStateDomainChangeByKeyBlockRange(v2, 1, 100, 10, 10000, StateFlatDomainKVLatest, owner, 0, kvdomains.SystemDynamicProperty, keyHit)
	if err != nil || hitOnly == nil || !bytes.Equal(hitOnly.Prev, []byte("b3")) {
		_ = rel2()
		t.Fatalf("solid hit cache error: %+v %v", hitOnly, err)
	}
	if c2.postingSeeks != 0 {
		_ = rel2()
		t.Fatalf("expected 0 posting seeks on solidified hit reuse, got %d", c2.postingSeeks)
	}

	// Re-query all three keys across 1..120 -> keyUnchecked picks up b7-v2 (never falsely cached when solidBlock=80).
	res2, err := ReadFirstStateKVChangesByKeysBlockRange(v2, 1, 120, 10, 10000, owner, 0, kvdomains.SystemDynamicProperty, [][]byte{keyHit, keyExt, keyUnchecked})
	_ = rel2()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(res2[string(keyUnchecked)].Prev, []byte("b7-v2")) {
		t.Fatalf("unsolidified block 7 change masked by cache: %+v", res2[string(keyUnchecked)])
	}
	if !bytes.Equal(res2[string(keyExt)].Prev, []byte("b5")) {
		t.Fatalf("keyExt extension mismatch: %+v", res2[string(keyExt)])
	}
}
