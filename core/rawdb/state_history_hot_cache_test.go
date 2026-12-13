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
	if isStateChangePostingKeyPrefix(prefix) {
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

func makeSlotKey32(n uint64) []byte {
	k := make([]byte, 32)
	binary.BigEndian.PutUint64(k[24:], n)
	return k
}

func assertStateDomainChangeParity(t *testing.T, label string, got, want *StateDomainChange) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("%s mismatch:\n got=%+v\nwant=%+v", label, got, want)
	}
}

func TestStateHistoryHotTailLargeOwnerPrefixPreservationKeyAndByteLimits(t *testing.T) {
	for _, tc := range []struct {
		name      string
		numKeys   int
		valBytes  int
		probeIdxs []int // 1-based indices to verify
	}{
		{
			name:      "512-key-limit",
			numKeys:   600,
			valBytes:  32,
			probeIdxs: []int{1, 2, 256, 511, 512, 513, 514, 600},
		},
		{
			name:      "128KiB-byte-limit-under-512-keys",
			numKeys:   60,
			valBytes:  4096, // ~31 keys fit in 128 KiB, triggering byte limit well below 512 keys
			probeIdxs: []int{1, 2, 16, 30, 31, 32, 33, 60},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
			defer f.KeyValueStore.Close()

			owner := common.Address{0x41, 0x31}
			rows := make([]*StateDomainChange, 0, tc.numKeys)
			for i := 1; i <= tc.numKeys; i++ {
				rows = append(rows, &StateDomainChange{
					BlockNum: 2, Seq: uint64(i), TxNum: 100 + uint64(i),
					FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
					Key:        makeSlotKey32(uint64(i)),
					PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, tc.valBytes),
				})
			}
			if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
				t.Fatal(err)
			}
			if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
				t.Fatal(err)
			}

			rawView, relRaw, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			defer relRaw()

			query := func(r StateKVHistoryReader, k []byte) *StateDomainChange {
				t.Helper()
				row, err := ReadFirstStateDomainChangeByKeyBlockRange(r, 1, 2, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					t.Fatalf("query key %x: %v", k, err)
				}
				return row
			}

			hotCache := NewStateHistoryHotTailCache()
			absentKey := makeSlotKey32(999999)

			// Request 1: absent key triggers full scan & publishes reqSummary, then probe keys hit reqSummary + backfill keyBlocks.
			v1Raw, rel1, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			defer rel1()
			c1 := &hotCacheCountingView{StateHistoryReadView: v1Raw}
			req1 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), c1, hotCache, 0)
			if got := query(req1, absentKey); got != nil {
				t.Fatalf("req1 absent key got %+v, want nil", got)
			}
			csAfterWarm := c1.changeSets
			for _, idx := range tc.probeIdxs {
				k := makeSlotKey32(uint64(idx))
				want := query(rawView, k)
				if want == nil || want.Seq != uint64(idx) {
					t.Fatalf("oracle idx=%d got %+v", idx, want)
				}
				got := query(req1, k)
				assertStateDomainChangeParity(t, "req1", got, want)
			}
			if c1.changeSets != csAfterWarm {
				t.Fatalf("expected req1 probes to hit per-request summary with 0 extra changeset scans, got delta %d", c1.changeSets-csAfterWarm)
			}

			// Request 2: fresh view sharing hotCache must match uncached oracle from keyBlocks with zero chunk/span reads.
			v2Raw, rel2, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			defer rel2()
			c2 := &hotCacheCountingView{StateHistoryReadView: v2Raw}
			req2 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), c2, hotCache, 0)
			if got := query(req2, absentKey); got != nil {
				t.Fatalf("req2 absent key got %+v, want nil", got)
			}
			for _, idx := range tc.probeIdxs {
				k := makeSlotKey32(uint64(idx))
				want := query(rawView, k)
				got := query(req2, k)
				assertStateDomainChangeParity(t, "req2", got, want)
			}
			if c2.chunkGets != 0 || c2.ownerSpanGets != 0 {
				t.Fatalf("expected 0 chunk/span reads on req2 keyBlocks hit, got chunks=%d spans=%d", c2.chunkGets, c2.ownerSpanGets)
			}
		})
	}
}

func TestStateHistoryHotTailLargeOwnerSameKeyMultipleUpdates(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	owner := common.Address{0x41, 0x32}
	keyEarlyTwice := makeSlotKey32(1)
	keySpanThreshold := makeSlotKey32(2)
	keyLateTwice := makeSlotKey32(520)

	var rows []*StateDomainChange
	seq := uint64(1)
	addRow := func(k []byte, prevByte byte) {
		rows = append(rows, &StateDomainChange{
			BlockNum: 2, Seq: seq, TxNum: 100 + seq,
			FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: k, PrevExists: true, Prev: bytes.Repeat([]byte{prevByte}, 32),
		})
		seq++
	}

	// Keys 1..512 before threshold, with keyEarlyTwice updated again at seq 5.
	addRow(keyEarlyTwice, 0x01)
	addRow(keySpanThreshold, 0x02)
	for i := 3; i <= 512; i++ {
		if i == 5 {
			addRow(keyEarlyTwice, 0xe5) // duplicate update before threshold
		}
		addRow(makeSlotKey32(uint64(i)), byte(i))
	}
	// Keys 513..600 after threshold, including updates to keySpanThreshold and keyLateTwice.
	for i := 513; i <= 600; i++ {
		addRow(makeSlotKey32(uint64(i)), byte(i))
		if i == 550 {
			addRow(keySpanThreshold, 0xf5) // second update after threshold
		}
		if i == 580 {
			addRow(keyLateTwice, 0xf8) // second update after threshold
		}
	}

	if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
		t.Fatal(err)
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	rawView, relRaw, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer relRaw()

	query := func(r StateKVHistoryReader, k []byte) *StateDomainChange {
		t.Helper()
		row, err := ReadFirstStateDomainChangeByKeyBlockRange(r, 1, 2, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			t.Fatal(err)
		}
		return row
	}

	hotCache := NewStateHistoryHotTailCache()
	for _, reqNum := range []int{1, 2} {
		vRaw, rel, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		req := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), vRaw, hotCache, 0)
		if reqNum == 1 {
			if got := query(req, makeSlotKey32(999999)); got != nil {
				_ = rel()
				t.Fatalf("absent key got %+v", got)
			}
		}
		for _, tc := range []struct {
			name     string
			key      []byte
			wantPrev byte
		}{
			{"early-twice", keyEarlyTwice, 0x01},
			{"span-threshold", keySpanThreshold, 0x02},
			{"late-twice", keyLateTwice, byte(520 & 0xff)},
		} {
			want := query(rawView, tc.key)
			got := query(req, tc.key)
			assertStateDomainChangeParity(t, tc.name, got, want)
			if got == nil || got.Prev[0] != tc.wantPrev {
				_ = rel()
				t.Fatalf("req%d %s got=%+v want prev byte 0x%x", reqNum, tc.name, got, tc.wantPrev)
			}
		}
		_ = rel()
	}
}

func TestStateHistoryHotTailMultiBlockCombinations(t *testing.T) {
	t.Run("compact-large-compact", func(t *testing.T) {
		f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
		defer f.KeyValueStore.Close()
		owner := common.Address{0x41, 0x33}

		// Block 2: compact (keys 1..10)
		var b2 []*StateDomainChange
		for i := 1; i <= 10; i++ {
			b2 = append(b2, &StateDomainChange{
				BlockNum: 2, Seq: uint64(i), TxNum: 200 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(uint64(i)), PrevExists: true, Prev: []byte{2, byte(i)},
			})
		}
		// Block 3: large (keys 5..604, overlapping 5..10 with block 2, early 11..516, late 517..604)
		var b3 []*StateDomainChange
		for i := 1; i <= 600; i++ {
			kNum := uint64(i + 4)
			b3 = append(b3, &StateDomainChange{
				BlockNum: 3, Seq: uint64(i), TxNum: 300 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(kNum), PrevExists: true, Prev: []byte{3, byte(kNum)},
			})
		}
		// Block 4: compact (keys 1, 20, 550 overlapping earlier blocks + new keys 701..705)
		var b4 []*StateDomainChange
		for idx, kNum := range []uint64{1, 20, 550, 701, 702, 703, 704, 705} {
			b4 = append(b4, &StateDomainChange{
				BlockNum: 4, Seq: uint64(idx + 1), TxNum: 1000 + uint64(idx+1),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(kNum), PrevExists: true, Prev: []byte{4, byte(kNum)},
			})
		}
		for _, rows := range [][]*StateDomainChange{b2, b3, b4} {
			if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
			t.Fatal(err)
		}

		rawView, relRaw, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		defer relRaw()

		hotCache := NewStateHistoryHotTailCache()
		probeKeys := []uint64{1, 5, 10, 11, 20, 515, 516, 517, 550, 604, 701, 705, 9999}
		for _, reqNum := range []int{1, 2} {
			vRaw, rel, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			c := &hotCacheCountingView{StateHistoryReadView: vRaw}
			req := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), c, hotCache, 0)
			if reqNum == 1 {
				got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 4, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(888888))
				if err != nil || got != nil {
					_ = rel()
					t.Fatalf("req1 warm absent got=%+v err=%v", got, err)
				}
			}
			csAfter := c.changeSets
			for _, kNum := range probeKeys {
				k := makeSlotKey32(kNum)
				want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 4, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 4, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				assertStateDomainChangeParity(t, "compact-large-compact", got, want)
			}
			if reqNum == 1 && c.changeSets != csAfter {
				_ = rel()
				t.Fatalf("req1 expected 0 extra changeset scans from summary, got %d", c.changeSets-csAfter)
			}
			_ = rel()
		}
	})

	t.Run("large-then-large", func(t *testing.T) {
		f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
		defer f.KeyValueStore.Close()
		owner := common.Address{0x41, 0x34}

		var b2, b3 []*StateDomainChange
		for i := 1; i <= 600; i++ {
			b2 = append(b2, &StateDomainChange{
				BlockNum: 2, Seq: uint64(i), TxNum: 200 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(uint64(i)), PrevExists: true, Prev: []byte{2, byte(i)},
			})
			// Block 3 overlaps 301..600 and adds new keys 601..900 (first 300 overlap, next 212 before threshold, rest after threshold).
			kNum := uint64(i + 300)
			b3 = append(b3, &StateDomainChange{
				BlockNum: 3, Seq: uint64(i), TxNum: 1000 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(kNum), PrevExists: true, Prev: []byte{3, byte(kNum)},
			})
		}
		if err := WriteStateDomainChangeBlockRows(f, b2); err != nil {
			t.Fatal(err)
		}
		if err := WriteStateDomainChangeBlockRows(f, b3); err != nil {
			t.Fatal(err)
		}
		if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
			t.Fatal(err)
		}

		rawView, relRaw, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		defer relRaw()

		hotCache := NewStateHistoryHotTailCache()
		probeKeys := []uint64{1, 300, 301, 512, 513, 600, 601, 811, 812, 813, 900, 9999}
		for _, reqNum := range []int{1, 2} {
			vRaw, rel, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			req := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), vRaw, hotCache, 0)
			if reqNum == 1 {
				got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 3, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(888888))
				if err != nil || got != nil {
					_ = rel()
					t.Fatalf("req1 warm absent got=%+v err=%v", got, err)
				}
			}
			for _, kNum := range probeKeys {
				k := makeSlotKey32(kNum)
				want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 3, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 3, 100, 2000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				assertStateDomainChangeParity(t, "large-then-large", got, want)
			}
			_ = rel()
		}
	})

	t.Run("cached-compact-subblock-boundary-then-large", func(t *testing.T) {
		f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
		defer f.KeyValueStore.Close()
		owner := common.Address{0x41, 0x35}

		// Block 2: compact with TxNum 201..210.
		var b2 []*StateDomainChange
		for i := 1; i <= 10; i++ {
			b2 = append(b2, &StateDomainChange{
				BlockNum: 2, Seq: uint64(i), TxNum: 200 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(uint64(i)), PrevExists: true, Prev: []byte{2, byte(i)},
			})
		}
		// Block 3: large with TxNum 301..900, touching keys 1..600.
		var b3 []*StateDomainChange
		for i := 1; i <= 600; i++ {
			b3 = append(b3, &StateDomainChange{
				BlockNum: 3, Seq: uint64(i), TxNum: 300 + uint64(i),
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(uint64(i)), PrevExists: true, Prev: []byte{3, byte(i)},
			})
		}
		if err := WriteStateDomainChangeBlockRows(f, b2); err != nil {
			t.Fatal(err)
		}
		if err := WriteStateDomainChangeBlockRows(f, b3); err != nil {
			t.Fatal(err)
		}
		if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
			t.Fatal(err)
		}

		rawView, relRaw, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		defer relRaw()

		hotCache := NewStateHistoryHotTailCache()
		// Step 1: Warm Block 2 into ownerBlocks with a full-block query (1..2).
		vWarm, relWarm, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		warmReq := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), vWarm, hotCache, 0)
		if got, err := ReadFirstStateDomainChangeByKeyBlockRange(warmReq, 1, 2, 100, 300, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(1)); err != nil || got == nil || got.BlockNum != 2 {
			_ = relWarm()
			t.Fatalf("warm block 2 failed: got=%+v err=%v", got, err)
		}
		_ = relWarm()

		// Step 2: Query blocks 1..3 with sub-block targetTxNum=205 (straddles cached compact Block 2!).
		// Must abandon reqSummary so Block 2's in-window keys (6..10) are NOT omitted from a published summary.
		for _, reqNum := range []int{1, 2} {
			vRaw, rel, err := AcquireStateHistoryReadView(f)
			if err != nil {
				t.Fatal(err)
			}
			req := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), vRaw, hotCache, 0)
			if _, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 3, 205, 1000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(999999)); err != nil {
				_ = rel()
				t.Fatal(err)
			}
			// Verify reqSummary was NOT published on the sub-block request.
			if tv, ok := req.(*stateHistoryQueryTailView); ok {
				tv.mu.Lock()
				hasSummary := tv.ownerTailFirst[owner] != nil
				tv.mu.Unlock()
				if hasSummary {
					_ = rel()
					t.Fatalf("req%d published incomplete reqSummary across sub-block compact boundary", reqNum)
				}
			}
			for _, kNum := range []uint64{1, 5, 6, 8, 10, 11, 512, 513, 600} {
				k := makeSlotKey32(kNum)
				want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 3, 205, 1000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 3, 205, 1000, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
				if err != nil {
					_ = rel()
					t.Fatal(err)
				}
				assertStateDomainChangeParity(t, "subblock-compact-then-large", got, want)
			}
			_ = rel()
		}
	})
}

func TestStateHistoryHotTailPartialTxWindowStraddlingLargeBlock(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()
	owner := common.Address{0x41, 0x36}

	// Block 2: 600 keys with TxNum 201..800, plus key 2 updated again at TxNum 750.
	var rows []*StateDomainChange
	seq := uint64(1)
	for i := 1; i <= 600; i++ {
		rows = append(rows, &StateDomainChange{
			BlockNum: 2, Seq: seq, TxNum: 200 + uint64(i),
			FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: makeSlotKey32(uint64(i)), PrevExists: true, Prev: []byte{0x10, byte(i)},
		})
		seq++
	}
	rows = append(rows, &StateDomainChange{
		BlockNum: 2, Seq: seq, TxNum: 850,
		FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
		Key: makeSlotKey32(2), PrevExists: true, Prev: []byte{0x20, 2},
	})
	if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
		t.Fatal(err)
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	rawView, relRaw, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer relRaw()

	hotCache := NewStateHistoryHotTailCache()
	probeKeys := []uint64{1, 2, 199, 200, 201, 512, 513, 600, 9999}

	// Request 1: partial lower TxNum window (400, 900] straddling the large block.
	v1Raw, rel1, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	req1 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), v1Raw, hotCache, 0)
	if got, err := ReadFirstStateDomainChangeByKeyBlockRange(req1, 1, 2, 400, 900, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(9999)); err != nil || got != nil {
		_ = rel1()
		t.Fatalf("partial lower warm absent got=%+v err=%v", got, err)
	}
	if tv, ok := req1.(*stateHistoryQueryTailView); ok {
		tv.mu.Lock()
		hasSummary := tv.ownerTailFirst[owner] != nil
		tv.mu.Unlock()
		if hasSummary {
			_ = rel1()
			t.Fatal("partial lower TxNum window published reqSummary")
		}
	}
	for _, kNum := range probeKeys {
		k := makeSlotKey32(kNum)
		want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 2, 400, 900, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			_ = rel1()
			t.Fatal(err)
		}
		got, err := ReadFirstStateDomainChangeByKeyBlockRange(req1, 1, 2, 400, 900, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			_ = rel1()
			t.Fatal(err)
		}
		assertStateDomainChangeParity(t, "partial-lower", got, want)
	}
	_ = rel1()

	// Request 2: partial upper TxNum window (100, 400] straddling the large block.
	v2Raw, rel2, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	req2 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), v2Raw, hotCache, 0)
	if got, err := ReadFirstStateDomainChangeByKeyBlockRange(req2, 1, 2, 100, 400, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(9999)); err != nil || got != nil {
		_ = rel2()
		t.Fatalf("partial upper warm absent got=%+v err=%v", got, err)
	}
	if tv, ok := req2.(*stateHistoryQueryTailView); ok {
		tv.mu.Lock()
		hasSummary := tv.ownerTailFirst[owner] != nil
		tv.mu.Unlock()
		if hasSummary {
			_ = rel2()
			t.Fatal("partial upper TxNum window published reqSummary")
		}
	}
	for _, kNum := range probeKeys {
		k := makeSlotKey32(kNum)
		want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 2, 100, 400, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			_ = rel2()
			t.Fatal(err)
		}
		got, err := ReadFirstStateDomainChangeByKeyBlockRange(req2, 1, 2, 100, 400, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			_ = rel2()
			t.Fatal(err)
		}
		assertStateDomainChangeParity(t, "partial-upper", got, want)
	}
	_ = rel2()

	// Request 3: full window (100, 900] sharing the SAME hotCache proves keySlots was never poisoned by Requests 1 or 2.
	v3Raw, rel3, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer rel3()
	req3 := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), v3Raw, hotCache, 0)
	for _, kNum := range probeKeys {
		k := makeSlotKey32(kNum)
		want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 2, 100, 900, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			t.Fatal(err)
		}
		got, err := ReadFirstStateDomainChangeByKeyBlockRange(req3, 1, 2, 100, 900, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
		if err != nil {
			t.Fatal(err)
		}
		assertStateDomainChangeParity(t, "full-after-partial", got, want)
	}
}

func TestStateHistoryHotTailSummaryOverflowDuringPrefixSpill(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()
	owner := common.Address{0x41, 0x37}

	// Populate 32 preceding compact blocks with 510 unique keys each (32 * 510 = 16,320 rows,
	// just under stateHistoryQueryTailRows = 16,384), so ensureReqSummary() succeeds and fills
	// reqSummary to 16,320 rows.
	nextKeyID := uint64(1)
	nextTx := uint64(1000)
	for block := uint64(2); block <= 33; block++ {
		rows := make([]*StateDomainChange, 0, 510)
		for seq := uint64(1); seq <= 510; seq++ {
			rows = append(rows, &StateDomainChange{
				BlockNum: block, Seq: seq, TxNum: nextTx,
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(nextKeyID), PrevExists: true, Prev: []byte{byte(block), byte(seq)},
			})
			nextKeyID++
			nextTx++
		}
		if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
			t.Fatal(err)
		}
	}
	// Block 34: large block with 600 unique keys (> 512). When row 513 spills the 512-key
	// prefix of block 34 into reqSummary, 16,320 + 65 > 16,384 triggers budget abandonment mid-spill.
	largeFirstKeyID := nextKeyID
	largeRows := make([]*StateDomainChange, 0, 600)
	for seq := uint64(1); seq <= 600; seq++ {
		largeRows = append(largeRows, &StateDomainChange{
			BlockNum: 34, Seq: seq, TxNum: nextTx,
			FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: makeSlotKey32(nextKeyID), PrevExists: true, Prev: []byte{34, byte(seq)},
		})
		nextKeyID++
		nextTx++
	}
	if err := WriteStateDomainChangeBlockRows(f, largeRows); err != nil {
		t.Fatal(err)
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	rawView, relRaw, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer relRaw()

	hotCache := NewStateHistoryHotTailCache()
	probeKeyIDs := []uint64{1, 510, largeFirstKeyID, largeFirstKeyID + 255, largeFirstKeyID + 511, largeFirstKeyID + 512, largeFirstKeyID + 599, 9999999}

	for _, reqNum := range []int{1, 2} {
		vRaw, rel, err := AcquireStateHistoryReadView(f)
		if err != nil {
			t.Fatal(err)
		}
		req := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), vRaw, hotCache, 0)
		// Query absent key first to trigger full scan + spill overflow.
		if got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 34, 999, nextTx+10, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, makeSlotKey32(8888888)); err != nil || got != nil {
			_ = rel()
			t.Fatalf("req%d absent got=%+v err=%v", reqNum, got, err)
		}
		if tv, ok := req.(*stateHistoryQueryTailView); ok {
			tv.mu.Lock()
			hasSummary := tv.ownerTailFirst[owner] != nil
			tv.mu.Unlock()
			if hasSummary {
				_ = rel()
				t.Fatalf("req%d published reqSummary despite spill overflow", reqNum)
			}
		}
		for _, kID := range probeKeyIDs {
			k := makeSlotKey32(kID)
			want, err := ReadFirstStateDomainChangeByKeyBlockRange(rawView, 1, 34, 999, nextTx+10, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
			if err != nil {
				_ = rel()
				t.Fatal(err)
			}
			got, err := ReadFirstStateDomainChangeByKeyBlockRange(req, 1, 34, 999, nextTx+10, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, k)
			if err != nil {
				_ = rel()
				t.Fatal(err)
			}
			assertStateDomainChangeParity(t, "overflow-spill", got, want)
		}
		_ = rel()
	}
}

func TestStateHistoryHotTailCache_FullClockEvictionReusesSlotO1(t *testing.T) {
	c := NewStateHistoryHotTailCache()
	var digest [32]byte
	digest[0] = 0xab

	// 1) Fill keySlots to capacity and churn 20,000 more entries via putKeyBlock
	//    and backfillKeyBlocksFromSummary. Without the free-slot stack, every
	//    eviction would walk ~32,767 slots to wrap back to the evicted index.
	totalKeyInserts := stateHistoryHotKeyBlockEntries + 20_000
	for i := 0; i < totalKeyInserts; i++ {
		c.putKeyBlock(uint64(i), digest, "k", nil)
	}
	blocks := make([]hotTailBlockRef, 256)
	for i := range blocks {
		blocks[i] = hotTailBlockRef{blockNum: uint64(totalKeyInserts + i), digest: digest}
	}
	backfillKeyBlocksFromSummary(c, blocks, "summary-key", &StateDomainChange{
		BlockNum: uint64(totalKeyInserts + 255),
		TxNum:    999,
		Seq:      1,
	})

	c.keyMu.Lock()
	if got, want := len(c.keyIndex)+len(c.keyFree), len(c.keySlots); got != want {
		c.keyMu.Unlock()
		t.Fatalf("keySlots invariant violated: index=%d free=%d slots=%d", len(c.keyIndex), len(c.keyFree), len(c.keySlots))
	}
	if len(c.keySlots) > stateHistoryHotKeyBlockEntries {
		c.keyMu.Unlock()
		t.Fatalf("keySlots exceeded cap: %d > %d", len(c.keySlots), stateHistoryHotKeyBlockEntries)
	}
	if c.keyUsedBytes > stateHistoryHotKeyBlockCacheBytes {
		c.keyMu.Unlock()
		t.Fatalf("keyUsedBytes exceeded cap: %d > %d", c.keyUsedBytes, stateHistoryHotKeyBlockCacheBytes)
	}
	c.keyMu.Unlock()
	if hit, ok := c.getKeyBlock(uint64(totalKeyInserts+255), digest, "summary-key"); !ok || hit == nil || hit.TxNum != 999 {
		t.Fatalf("summary-key hit = (%+v, %v), want txNum=999", hit, ok)
	}
	if hit, ok := c.getKeyBlock(uint64(totalKeyInserts), digest, "summary-key"); !ok || hit != nil {
		t.Fatalf("summary-key absence = (%+v, %v), want (nil, true)", hit, ok)
	}

	// 2) Fill ownerSlots to capacity and churn past cap.
	var owner common.Address
	owner[0] = 0x41
	totalOwnerInserts := stateHistoryHotOwnerBlockEntries + 4_000
	for i := 0; i < totalOwnerInserts; i++ {
		c.putOwnerBlock(uint64(i), digest, owner, &hotTailOwnerBlockEntry{empty: true, bytes: 128})
	}
	c.ownerMu.Lock()
	if got, want := len(c.ownerIndex)+len(c.ownerFree), len(c.ownerSlots); got != want {
		c.ownerMu.Unlock()
		t.Fatalf("ownerSlots invariant violated: index=%d free=%d slots=%d", len(c.ownerIndex), len(c.ownerFree), len(c.ownerSlots))
	}
	if len(c.ownerSlots) > stateHistoryHotOwnerBlockEntries {
		c.ownerMu.Unlock()
		t.Fatalf("ownerSlots exceeded cap: %d > %d", len(c.ownerSlots), stateHistoryHotOwnerBlockEntries)
	}
	c.ownerMu.Unlock()
	if got := c.getOwnerBlock(uint64(totalOwnerInserts-1), digest, owner); got == nil || !got.empty {
		t.Fatalf("latest ownerBlock = %+v, want empty entry", got)
	}

	// 3) Fill postingSlots to capacity and churn past cap.
	totalPostingInserts := stateHistorySolidPostingCacheEntries + 4_000
	var keyBuf [8]byte
	for i := 0; i < totalPostingInserts; i++ {
		keyBuf[0] = byte(i >> 24)
		keyBuf[1] = byte(i >> 16)
		keyBuf[2] = byte(i >> 8)
		keyBuf[3] = byte(i)
		c.recordSolidPosting(0, keyBuf[:], 1, 1, 10, nil)
	}
	c.postingMu.Lock()
	if got, want := len(c.postingIndex)+len(c.postingFree), len(c.postingSlots); got != want {
		c.postingMu.Unlock()
		t.Fatalf("postingSlots invariant violated: index=%d free=%d slots=%d", len(c.postingIndex), len(c.postingFree), len(c.postingSlots))
	}
	if len(c.postingSlots) > stateHistorySolidPostingCacheEntries {
		c.postingMu.Unlock()
		t.Fatalf("postingSlots exceeded cap: %d > %d", len(c.postingSlots), stateHistorySolidPostingCacheEntries)
	}
	c.postingMu.Unlock()

	// 4) Reset must clear all free lists alongside slots and indices.
	c.Reset()
	if len(c.ownerFree) != 0 || len(c.keyFree) != 0 || len(c.postingFree) != 0 {
		t.Fatalf("Reset left non-empty free lists: owner=%d key=%d posting=%d", len(c.ownerFree), len(c.keyFree), len(c.postingFree))
	}
}

func TestStateHistoryHotTailPrecedingCompactRespectsRequestBudget(t *testing.T) {
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	owner1 := common.Address{0x41, 0x77}
	owner2 := common.Address{0x41, 0x78}
	const compactBlocks = 20
	const largeBlock = uint64(compactBlocks + 2) // block 22
	const largeKeys = 520                        // > stateHistoryHotOwnerBlockMaxKeys (512) -> sawLargeOwner=true
	absentKey := makeSlotKey32(999_999)
	presentLargeKey := makeSlotKey32(10_001)

	for b := uint64(2); b <= compactBlocks+1; b++ {
		rows := []*StateDomainChange{
			{
				BlockNum: b, Seq: 1, TxNum: b * 1000,
				FlatDomain: StateFlatDomainKVLatest, Owner: owner1, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(b), PrevExists: true, Prev: bytes.Repeat([]byte{byte(b)}, 64),
			},
			{
				BlockNum: b, Seq: 2, TxNum: b*1000 + 1,
				FlatDomain: StateFlatDomainKVLatest, Owner: owner2, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: makeSlotKey32(b), PrevExists: true, Prev: bytes.Repeat([]byte{byte(b)}, 64),
			},
		}
		if err := WriteStateDomainChangeBlockRows(f, rows); err != nil {
			t.Fatal(err)
		}
	}
	// Block 22 makes BOTH owner1 and owner2 large owners (>512 keys), so querying
	// absentKey reaches the end with sawLargeOwner=true and stoppedEarly=false.
	var largeRows []*StateDomainChange
	seq := uint64(1)
	for _, owner := range []common.Address{owner1, owner2} {
		for i := 1; i <= largeKeys; i++ {
			k := makeSlotKey32(uint64(10_000 + i))
			largeRows = append(largeRows, &StateDomainChange{
				BlockNum: largeBlock, Seq: seq, TxNum: largeBlock*1000 + seq,
				FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
				Key: k, PrevExists: true, Prev: bytes.Repeat([]byte{byte(i)}, 32),
			})
			seq++
		}
	}
	if err := WriteStateDomainChangeBlockRows(f, largeRows); err != nil {
		t.Fatal(err)
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, 1, common.Hash{1}); err != nil {
		t.Fatal(err)
	}

	headTx := largeBlock*1000 + seq + 10

	// 1. Under-budget control case: summary IS published and view.used is charged.
	raw1, rel1, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer rel1()
	reqControl := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), raw1, NewStateHistoryHotTailCache(), 0)
	tvControl := reqControl.(*stateHistoryQueryTailView)
	gotControl, err := ReadFirstStateKVChangesByKeysBlockRange(reqControl, 1, largeBlock, 1, headTx, owner1, 1, kvdomains.ContractStorage, [][]byte{absentKey})
	if err != nil || len(gotControl) != 0 {
		t.Fatalf("control absent lookup: got=%+v err=%v", gotControl, err)
	}
	tvControl.mu.Lock()
	summaryControl := tvControl.ownerTailFirst[owner1]
	usedControl := tvControl.used
	tvControl.mu.Unlock()
	if summaryControl == nil || usedControl <= 0 || summaryControl.bytes != usedControl {
		t.Fatalf("control case failed to publish or charge summary: summary=%v used=%d", summaryControl, usedControl)
	}

	// 2. Tight budget case (1024 B): compact seeds exhaust budget before large block,
	// abandoning summary while streaming lookup still resolves both absent & present keys.
	raw2, rel2, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer rel2()
	reqTight := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), raw2, NewStateHistoryHotTailCache(), 0)
	tvTight := reqTight.(*stateHistoryQueryTailView)
	tvTight.budget = 1024
	if got, err := ReadFirstStateKVChangesByKeysBlockRange(reqTight, 1, largeBlock, 1, headTx, owner1, 1, kvdomains.ContractStorage, [][]byte{absentKey}); err != nil || len(got) != 0 {
		t.Fatalf("tight-budget absent lookup: got=%+v err=%v", got, err)
	}
	tvTight.mu.Lock()
	summaryTight := tvTight.ownerTailFirst[owner1]
	tvTight.mu.Unlock()
	if summaryTight != nil {
		t.Fatalf("expected summary abandoned under 1024B budget, got %+v", summaryTight)
	}
	gotPresent, err := ReadFirstStateKVChangesByKeysBlockRange(reqTight, 1, largeBlock, 1, headTx, owner1, 1, kvdomains.ContractStorage, [][]byte{presentLargeKey})
	if err != nil || gotPresent[string(presentLargeKey)] == nil || gotPresent[string(presentLargeKey)].BlockNum != largeBlock {
		t.Fatalf("tight-budget present lookup failed: got=%+v err=%v", gotPresent, err)
	}

	// 3. Multi-owner aggregate budget cap (M6): budget fits owner1's summary
	// (~usedControl) but NOT owner1 + owner2 combined.
	raw3, rel3, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer rel3()
	reqMulti := WithStateHistoryQueryTailCacheWithHotCache(context.Background(), raw3, NewStateHistoryHotTailCache(), 0)
	tvMulti := reqMulti.(*stateHistoryQueryTailView)
	tvMulti.budget = usedControl + usedControl/2
	if _, err := ReadFirstStateKVChangesByKeysBlockRange(reqMulti, 1, largeBlock, 1, headTx, owner1, 1, kvdomains.ContractStorage, [][]byte{absentKey}); err != nil {
		t.Fatalf("multi-owner owner1 lookup: %v", err)
	}
	if _, err := ReadFirstStateKVChangesByKeysBlockRange(reqMulti, 1, largeBlock, 1, headTx, owner2, 1, kvdomains.ContractStorage, [][]byte{absentKey}); err != nil {
		t.Fatalf("multi-owner owner2 lookup: %v", err)
	}
	tvMulti.mu.Lock()
	s1 := tvMulti.ownerTailFirst[owner1]
	s2 := tvMulti.ownerTailFirst[owner2]
	usedMulti := tvMulti.used
	budgetMulti := tvMulti.budget
	tvMulti.mu.Unlock()
	if s1 == nil {
		t.Fatal("owner1 summary should fit within aggregate budget")
	}
	if s2 != nil {
		t.Fatalf("owner2 summary bypassed aggregate request budget (M6): used=%d budget=%d", usedMulti, budgetMulti)
	}
	if usedMulti > budgetMulti {
		t.Fatalf("aggregate request memory exceeded budget: used=%d > budget=%d", usedMulti, budgetMulti)
	}
}

type laggingTailCountingView struct {
	StateHistoryReadView
	rangeScans   int
	openedBlocks []uint64
}

func (v *laggingTailCountingView) NewIterator(prefix, start []byte) ethdb.Iterator {
	if bytes.Equal(prefix, stateChangeSetPrefix) {
		v.rangeScans++
	} else if bytes.HasPrefix(prefix, stateChangeSetPrefix) && len(prefix) == len(stateChangeSetPrefix)+8 {
		v.openedBlocks = append(v.openedBlocks, binary.BigEndian.Uint64(prefix[len(stateChangeSetPrefix):]))
	}
	return v.StateHistoryReadView.NewIterator(prefix, start)
}

func TestUnboundedTailReadersDecodeOnlyIntersectingBlocksUnderIndexLag(t *testing.T) {
	// M11 regression: when StageStateHistoryIndex lags behind head by many blocks,
	// an unbounded exact-key or prefix lookup covering only the last block must
	// decode changesets ONLY for that intersecting block, not the entire tail.
	f := &historyViewTestFactory{KeyValueStore: NewMemoryDatabase()}
	defer f.KeyValueStore.Close()

	owner := common.Address{0x41, 0x88}
	const (
		indexedHead = uint64(5)
		headBlock   = uint64(25)
	)
	for b := uint64(1); b <= headBlock; b++ {
		if err := WriteStateTxRange(f, b, common.Hash{byte(b)}, b*10, b*10+5); err != nil {
			t.Fatal(err)
		}
		if err := WriteStateDomainChangeBlockRows(f, []*StateDomainChange{{
			BlockNum: b, Seq: 1, TxNum: b*10 + 1,
			FlatDomain: StateFlatDomainKVLatest, Owner: owner, Generation: 1, Domain: kvdomains.ContractStorage,
			Key: makeSlotKey32(b), PrevExists: true, Prev: []byte{byte(b)},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := WriteStageProgressWithHash(f, StageStateHistoryIndex, indexedHead, common.Hash{byte(indexedHead)}); err != nil {
		t.Fatal(err)
	}
	if err := WriteStateHistoryIndexSkippedThrough(f, indexedHead); err != nil {
		t.Fatal(err)
	}

	rawView, rel, err := AcquireStateHistoryReadView(f)
	if err != nil {
		t.Fatal(err)
	}
	defer rel()

	targetTx := (headBlock-1)*10 + 5 // end of block 24 -> only block 25 intersects!
	headTx := headBlock*10 + 5

	// 1. Exact-key absent lookup: must open changesets for ONLY block 25 (1 block), not blocks 6..25 (20 blocks).
	counterKey := &laggingTailCountingView{StateHistoryReadView: rawView}
	absentKey := makeSlotKey32(999_999)
	if err := IterateStateDomainChangesByKey(counterKey, targetTx, headTx, StateFlatDomainKVLatest, owner, 1, kvdomains.ContractStorage, absentKey, func(*StateDomainChange) (bool, error) {
		t.Fatal("unexpected callback for absent key")
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByKey: %v", err)
	}
	if counterKey.rangeScans != 0 || !reflect.DeepEqual(counterKey.openedBlocks, []uint64{headBlock}) {
		t.Fatalf("exact-key lagging-tail scans=%d openedBlocks=%v, want scans=0 openedBlocks=[%d] (M11)", counterKey.rangeScans, counterKey.openedBlocks, headBlock)
	}

	// 2. Prefix absent lookup: must also open changesets for ONLY block 25 (1 block).
	counterPfx := &laggingTailCountingView{StateHistoryReadView: rawView}
	if err := IterateStateDomainChangesByPrefix(counterPfx, targetTx, headTx, owner, 1, kvdomains.ContractStorage, []byte{0xff, 0xfe}, func(*StateDomainChange) (bool, error) {
		t.Fatal("unexpected callback for absent prefix")
		return true, nil
	}); err != nil {
		t.Fatalf("IterateStateDomainChangesByPrefix: %v", err)
	}
	if counterPfx.rangeScans != 0 || !reflect.DeepEqual(counterPfx.openedBlocks, []uint64{headBlock}) {
		t.Fatalf("prefix lagging-tail scans=%d openedBlocks=%v, want scans=0 openedBlocks=[%d] (M11)", counterPfx.rangeScans, counterPfx.openedBlocks, headBlock)
	}
}
