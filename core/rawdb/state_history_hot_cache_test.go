package rawdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"reflect"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

type hotCacheCountingView struct {
	StateHistoryReadView
	chunkGets     int
	ownerSpanGets int
	postingSeeks  int
	changeSets    int
}

func (v *hotCacheCountingView) Get(key []byte) ([]byte, error) {
	if bytes.HasPrefix(key, stateHistorySharedChunkPrefix) {
		v.chunkGets++
	}
	if bytes.HasPrefix(key, stateChangeOwnerSpansPrefix) {
		v.ownerSpanGets++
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

func TestStateHistoryHotTailOwnerAndKeyCache(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	ownerA := common.Address{0x41, 0x11}
	ownerBig := common.Address{0x41, 0x12}
	keyA1 := []byte("slot-a1")
	keyA2 := []byte("slot-a2")
	keyAMiss := []byte("slot-a-miss")
	keyBigHit := []byte("big-hit")
	keyBigAbs1 := []byte("big-abs-1")
	keyBigAbs2 := []byte("big-abs-2")

	for block := uint64(2); block <= 5; block++ {
		var rows []*StateDomainChange
		var seq uint64 = 1
		if block == 4 || block == 5 {
			rows = append(rows, &StateDomainChange{
				BlockNum: block, Seq: seq, TxNum: block*100 + 1,
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyA1,
				PrevExists: true, Prev: []byte{byte(block), 0xa1},
			})
			seq++
			rows = append(rows, &StateDomainChange{
				BlockNum: block, Seq: seq, TxNum: block*100 + 2,
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyA2,
				PrevExists: true, Prev: []byte{byte(block), 0xa2},
			})
			seq++
		}
		// High-churn owner exceeding stateHistoryHotOwnerBlockMaxKeys (512) per block.
		for i := 0; i < 600; i++ {
			var k [8]byte
			binary.BigEndian.PutUint64(k[:], uint64(i))
			rows = append(rows, &StateDomainChange{
				BlockNum: block, Seq: seq, TxNum: block*100 + 10 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerBig, Generation: 1, Domain: kvdomains.ContractStorage, Key: append([]byte("noise-"), k[:]...),
				PrevExists: true, Prev: bytes.Repeat([]byte{byte(i), byte(block)}, 16),
			})
			seq++
		}
		if block == 2 || block == 4 {
			rows = append(rows, &StateDomainChange{
				BlockNum: block, Seq: seq, TxNum: block*100 + 700,
				FlatDomain: StateFlatDomainKVLatest, Owner: ownerBig, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyBigHit,
				PrevExists: true, Prev: []byte{byte(block), 0xbb},
			})
			seq++
		}
		if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
			t.Fatal(err)
		}
		writeHistoryReadViewSharedFixture(t, f.KeyValueStore, block)
		vBuild, relBuild, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := BuildStateHistoryOwnerSpans(context.Background(), vBuild, f, block); err != nil {
			_ = relBuild()
			t.Fatal(err)
		}
		_ = relBuild()
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	hotCache := NewStateHistoryHotTailCache()

	// 1) Request 1 queries compact ownerA across blocks 2..5 (blocks 2,3 empty; 4,5 present).
	view1Raw, release1, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted1 := &hotCacheCountingView{StateHistoryReadView: view1Raw}
	v1 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted1, hotCache, 0)
	batch1, err := ReadFirstStateKVChangesByKeysBlockRange(v1, 1, 5, 100, 2000, ownerA, 1, kvdomains.ContractStorage, [][]byte{keyA1, keyAMiss})
	_ = release1()
	if err != nil {
		t.Fatal(err)
	}
	if batch1[string(keyA1)] == nil || !bytes.Equal(batch1[string(keyA1)].Prev, []byte{4, 0xa1}) || batch1[string(keyAMiss)] != nil {
		t.Fatalf("unexpected request 1 compact owner result: %+v", batch1)
	}
	if counted1.chunkGets == 0 {
		t.Fatal("expected initial compact owner scan to read shared chunks")
	}

	// 2) Request 2 opens a new view sharing hotCache and queries another key keyA2 + keyA1 of ownerA -> 0 chunk reads & 0 owner-span reads!
	view2Raw, release2, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted2 := &hotCacheCountingView{StateHistoryReadView: view2Raw}
	v2 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted2, hotCache, 0)
	batch2, err := ReadFirstStateKVChangesByKeysBlockRange(v2, 1, 5, 100, 2000, ownerA, 1, kvdomains.ContractStorage, [][]byte{keyA1, keyA2, keyAMiss})
	_ = release2()
	if err != nil {
		t.Fatal(err)
	}
	if batch2[string(keyA2)] == nil || !bytes.Equal(batch2[string(keyA2)].Prev, []byte{4, 0xa2}) || batch2[string(keyAMiss)] != nil {
		t.Fatalf("unexpected request 2 compact owner result: %+v", batch2)
	}
	if counted2.chunkGets != 0 || counted2.ownerSpanGets != 0 {
		t.Fatalf("expected 0 chunk and owner-span reads on compact owner hit, got chunkGets=%d ownerSpanGets=%d", counted2.chunkGets, counted2.ownerSpanGets)
	}

	// 3) Large high-churn ownerBig in Request 3: query keyBigAbs1 first (warms keyBlocks + per-request ownerTailFirst),
	// then query keyBigHit + keyBigAbs2 in the SAME Request 3 (must not scan DB chunks again, and backfills keyBlocks!).
	view3Raw, release3, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted3 := &hotCacheCountingView{StateHistoryReadView: view3Raw}
	v3 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted3, hotCache, 0)
	gotBigAbs1, err := ReadFirstStateDomainChangeByKeyBlockRange(v3, 1, 5, 100, 2000, StateFlatDomainKVLatest, ownerBig, 1, kvdomains.ContractStorage, keyBigAbs1)
	if err != nil || gotBigAbs1 != nil {
		_ = release3()
		t.Fatalf("expected nil for absent keyBigAbs1, got %+v err=%v", gotBigAbs1, err)
	}
	chunksAfterScan3 := counted3.chunkGets
	spansAfterScan3 := counted3.ownerSpanGets
	changeSetsAfterScan3 := counted3.changeSets
	if changeSetsAfterScan3 == 0 || spansAfterScan3 == 0 {
		_ = release3()
		t.Fatalf("expected initial large owner tail scan to read changesets and owner-spans, got changeSets=%d spans=%d", changeSetsAfterScan3, spansAfterScan3)
	}
	batchBigInSameReq, err := ReadFirstStateKVChangesByKeysBlockRange(v3, 1, 5, 100, 2000, ownerBig, 1, kvdomains.ContractStorage, [][]byte{keyBigHit, keyBigAbs2})
	_ = release3()
	if err != nil {
		t.Fatal(err)
	}
	if batchBigInSameReq[string(keyBigHit)] == nil || !bytes.Equal(batchBigInSameReq[string(keyBigHit)].Prev, []byte{2, 0xbb}) || batchBigInSameReq[string(keyBigAbs2)] != nil {
		t.Fatalf("unexpected same-request large owner summary result: %+v", batchBigInSameReq)
	}
	if counted3.chunkGets != chunksAfterScan3 || counted3.ownerSpanGets != spansAfterScan3 || counted3.changeSets != changeSetsAfterScan3 {
		t.Fatalf("expected 0 extra DB reads on per-request large-owner summary, got delta chunks=%d spans=%d changeSets=%d",
			counted3.chunkGets-chunksAfterScan3, counted3.ownerSpanGets-spansAfterScan3, counted3.changeSets-changeSetsAfterScan3)
	}

	// 4) Request 4 (fresh view) re-queries keyBigHit, keyBigAbs1, keyBigAbs2 AND ownerA -> 0 chunk reads and 0 owner-span reads!
	// Also confirms ownerBig did NOT evict ownerA from ownerBlocks.
	view4Raw, release4, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	counted4 := &hotCacheCountingView{StateHistoryReadView: view4Raw}
	v4 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), counted4, hotCache, 0)
	batchBigCached, err := ReadFirstStateKVChangesByKeysBlockRange(v4, 1, 5, 100, 2000, ownerBig, 1, kvdomains.ContractStorage, [][]byte{keyBigHit, keyBigAbs1, keyBigAbs2})
	gotAStillCached, err2 := ReadFirstStateDomainChangeByKeyBlockRange(v4, 1, 5, 100, 2000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA1)
	_ = release4()
	if err != nil || err2 != nil {
		t.Fatalf("request 4 errors: %v / %v", err, err2)
	}
	if batchBigCached[string(keyBigHit)] == nil || !bytes.Equal(batchBigCached[string(keyBigHit)].Prev, []byte{2, 0xbb}) || batchBigCached[string(keyBigAbs1)] != nil || batchBigCached[string(keyBigAbs2)] != nil {
		t.Fatalf("unexpected cross-request keyBlocks result: %+v", batchBigCached)
	}
	if gotAStillCached == nil || !bytes.Equal(gotAStillCached.Prev, []byte{4, 0xa1}) {
		t.Fatalf("ownerA cache corrupted or evicted by ownerBig: %+v", gotAStillCached)
	}
	if counted4.chunkGets != 0 || counted4.ownerSpanGets != 0 {
		t.Fatalf("expected 0 chunk/span reads on cached keyBlocks + preserved ownerBlocks, got chunkGets=%d ownerSpanGets=%d", counted4.chunkGets, counted4.ownerSpanGets)
	}

	// 5) Sub-block TxNum boundary matches uncached oracle byte-for-byte for both ownerA and ownerBig.
	view5Raw, release5, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	v5 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), view5Raw, hotCache, 0)
	gotSubA, errA := ReadFirstStateDomainChangeByKeyBlockRange(v5, 1, 5, 401, 2000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA1)
	wantSubA, wantErrA := ReadFirstStateDomainChangeByKeyBlockRange(view5Raw, 1, 5, 401, 2000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA1)
	gotSubBig, errB := ReadFirstStateDomainChangeByKeyBlockRange(v5, 1, 5, 900, 2000, StateFlatDomainKVLatest, ownerBig, 1, kvdomains.ContractStorage, keyBigHit)
	wantSubBig, wantErrB := ReadFirstStateDomainChangeByKeyBlockRange(view5Raw, 1, 5, 900, 2000, StateFlatDomainKVLatest, ownerBig, 1, kvdomains.ContractStorage, keyBigHit)
	_ = release5()
	if errA != nil || wantErrA != nil || !reflect.DeepEqual(gotSubA, wantSubA) || gotSubA == nil || gotSubA.BlockNum != 5 {
		t.Fatalf("sub-block parity mismatch for ownerA: got=%+v want=%+v err=%v/%v", gotSubA, wantSubA, errA, wantErrA)
	}
	if errB != nil || wantErrB != nil || !reflect.DeepEqual(gotSubBig, wantSubBig) || gotSubBig == nil || gotSubBig.BlockNum != 4 {
		t.Fatalf("sub-block parity mismatch for ownerBig: got=%+v want=%+v err=%v/%v", gotSubBig, wantSubBig, errB, wantErrB)
	}

	// 6) Reorg at block 4 changing pack digest -> invalidates ownerBlocks & keyBlocks immediately.
	if err := WriteStateDomainChangeBlockRows(f, []*StateDomainChange{
		{
			BlockNum: 4, Seq: 1, TxNum: 401,
			FlatDomain: StateFlatDomainKVLatest, Owner: ownerA, Generation: 1, Domain: kvdomains.ContractStorage, Key: keyA1,
			PrevExists: true, Prev: []byte("reorg-v4"),
		},
	}); err != nil {
		t.Fatal(err)
	}
	view6Raw, release6, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	v6 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), view6Raw, hotCache, 0)
	gotReorg, err := ReadFirstStateDomainChangeByKeyBlockRange(v6, 1, 5, 100, 2000, StateFlatDomainKVLatest, ownerA, 1, kvdomains.ContractStorage, keyA1)
	_ = release6()
	if err != nil {
		t.Fatal(err)
	}
	if gotReorg == nil || !bytes.Equal(gotReorg.Prev, []byte("reorg-v4")) {
		t.Fatalf("reorged block pack served stale cached entry: %+v", gotReorg)
	}

	// 7) Repaired (seq > 0) complex fixture with hotCache must match uncached oracle byte-for-byte.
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
