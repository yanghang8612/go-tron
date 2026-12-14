package state

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"runtime"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/state/statecodec"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	contractpb "github.com/tronprotocol/go-tron/proto/core/contract"
	"google.golang.org/protobuf/types/known/anypb"
)

// STATE-20: Single-entry last-owner cache in accountCommitPlanGenerationResolver
// must match full binary search on hits, switches, generation recreations, and
// missing owners.
func TestAccountCommitPlanGenerationResolverCacheAndRecreation(t *testing.T) {
	addrA := testAddr(0x10)
	addrB := testAddr(0x20)
	addrC := testAddr(0x30)
	addrMissing := testAddr(0x25)

	objA := newStateObject(addrA, types.NewAccount(addrA, corepb.AccountType_Contract))
	objA.accountKVGeneration = 3
	objB := newStateObject(addrB, types.NewAccount(addrB, corepb.AccountType_Contract))
	objB.accountKVGeneration = 9
	objC := newStateObject(addrC, types.NewAccount(addrC, corepb.AccountType_Normal))
	objC.accountKVGeneration = 0

	plans := []*accountCommitPlan{
		{addr: addrA, obj: objA},
		{addr: addrB, obj: objB},
		{addr: addrC, obj: objC},
	}
	resolve := accountCommitPlanGenerationResolver(plans)

	// Repeated same-owner calls (cache hits) and transitions across owners.
	seq := []struct {
		addr tcommon.Address
		want uint64
	}{
		{addrB, 9}, {addrB, 9}, {addrB, 9},
		{addrA, 3}, {addrA, 3},
		{addrC, 0}, {addrC, 0},
		{addrB, 9},
	}
	for i, tc := range seq {
		got, err := resolve(tc.addr)
		if err != nil || got != tc.want {
			t.Fatalf("step %d resolve(%s) = (%d, %v), want (%d, nil)", i, tc.addr.Hex(), got, err, tc.want)
		}
	}
	if _, err := resolve(addrMissing); err == nil {
		t.Fatal("expected error for owner absent from commit plan")
	}
	// Missing lookup must not poison cached last owner.
	if got, err := resolve(addrB); err != nil || got != 9 {
		t.Fatalf("post-miss resolve(addrB) = (%d, %v), want (9, nil)", got, err)
	}

	// End-to-end recreation commit parity: create gen 0 -> delete -> recreate gen 1
	// with multiple slots under one contract.
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(addrA, corepb.AccountType_Contract)
	s.SetState(addrA, tcommon.Hash{31: 1}, tcommon.Hash{31: 0xaa})
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}
	s.DeleteAccount(addrA)
	s.CreateAccount(addrA, corepb.AccountType_Contract)
	for i := 1; i <= 16; i++ {
		s.SetState(addrA, tcommon.Hash{31: byte(i)}, tcommon.Hash{31: byte(0x80 + i)})
	}
	root, err := s.Commit()
	if err != nil {
		t.Fatal(err)
	}
	s2, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 16; i++ {
		want := tcommon.Hash{31: byte(0x80 + i)}
		if got := s2.GetState(addrA, tcommon.Hash{31: byte(i)}); got != want {
			t.Fatalf("slot %d = %x, want %x", i, got, want)
		}
	}
}

// STATE-21: IterateAccountKV single-map single-sort merge across physical +
// pending + dirty overlays, tombstones, early stop, and caller mutation isolation.
func TestIterateAccountKVSingleMergeOverlayAndMutationIsolation(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	owner := testAddr(0x41)
	domain := kvdomains.AccountAssetV2

	// Block 1: persist physical rows a, b, c, d.
	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(owner, corepb.AccountType_Normal)
	for k, v := range map[string]string{"p/a": "phys-a", "p/b": "phys-b", "p/c": "phys-c", "p/d": "phys-d", "other/x": "other"} {
		if err := s.SetAccountKV(owner, domain, []byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Stage pending puts/tombstones ONLY in scope.latestWriter.pending (NOT on
	// physical disk/atomicBuffer!) so IterateAccountKV MUST merge the pending
	// overlay rather than observing pre-materialized physical rows.
	scope := s.NewCommitScope()
	defer scope.Discard()
	scope.latestWriter.rememberPut(owner, 0, domain, []byte("p/b"), []byte("pend-b"))
	scope.latestWriter.rememberDelete(owner, 0, domain, []byte("p/c"))
	scope.latestWriter.rememberPut(owner, 0, domain, []byte("p/e"), []byte("pend-e"))

	// Assert physical layer STILL holds old rows ("phys-b", "phys-c", absent "p/e").
	if physB, ok, err := rawdb.ReadStateKVLatest(s.accountKVIndex(), owner, 0, domain, []byte("p/b")); err != nil || !ok || string(physB) != "phys-b" {
		t.Fatalf("physical layer leaked pending p/b: got (%q, %v, %v), want phys-b", physB, ok, err)
	}
	if physC, ok, err := rawdb.ReadStateKVLatest(s.accountKVIndex(), owner, 0, domain, []byte("p/c")); err != nil || !ok || string(physC) != "phys-c" {
		t.Fatalf("physical layer leaked pending delete p/c: got (%q, %v, %v), want phys-c", physC, ok, err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(s.accountKVIndex(), owner, 0, domain, []byte("p/e")); err != nil || ok {
		t.Fatalf("physical layer unexpectedly contains pending p/e: ok=%v err=%v", ok, err)
	}

	// Uncommitted dirty layer on top of pending + physical (plus unrelated domain dirty row).
	if err := s.SetAccountKV(owner, domain, []byte("p/d"), []byte("dirty-d")); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteAccountKV(owner, domain, []byte("p/a")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(owner, domain, []byte("p/f"), []byte("dirty-f")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetAccountKV(owner, kvdomains.AccountAsset, []byte("p/z"), []byte("wrong-domain")); err != nil {
		t.Fatal(err)
	}

	wantOrder := []string{"p/b", "p/d", "p/e", "p/f"}
	wantVals := map[string]string{
		"p/b": "pend-b",
		"p/d": "dirty-d",
		"p/e": "pend-e",
		"p/f": "dirty-f",
	}

	var gotOrder []string
	gotVals := make(map[string]string)
	if err := s.IterateAccountKV(owner, domain, []byte("p/"), func(k, v []byte) (bool, error) {
		gotOrder = append(gotOrder, string(k))
		gotVals[string(k)] = string(v)
		// Mutate yielded slices aggressively to verify caller mutation isolation.
		for i := range k {
			k[i] ^= 0xff
		}
		for i := range v {
			v[i] ^= 0xff
		}
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(gotOrder) != len(wantOrder) {
		t.Fatalf("order=%v, want %v", gotOrder, wantOrder)
	}
	for i, wk := range wantOrder {
		if gotOrder[i] != wk || gotVals[wk] != wantVals[wk] {
			t.Fatalf("idx %d got (%q=%q), want (%q=%q)", i, gotOrder[i], gotVals[gotOrder[i]], wk, wantVals[wk])
		}
	}

	// Re-read after caller mutated yielded slices: pending and dirty layers must be intact!
	for wk, wv := range wantVals {
		got, ok, err := s.GetAccountKV(owner, domain, []byte(wk))
		if err != nil || !ok || string(got) != wv {
			t.Fatalf("post-mutation GetAccountKV(%q) = (%q, %v, %v), want %q", wk, got, ok, err, wv)
		}
	}

	// Early stop after 2 rows.
	var early []string
	if err := s.IterateAccountKV(owner, domain, []byte("p/"), func(k, _ []byte) (bool, error) {
		early = append(early, string(k))
		return len(early) < 2, nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(early) != 2 || early[0] != "p/b" || early[1] != "p/d" {
		t.Fatalf("early stop got %v, want [p/b p/d]", early)
	}
}

func BenchmarkIterateAccountKV(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	b.Cleanup(func() { _ = db.Close() })
	owner := testAddr(0x42)
	domain := kvdomains.AccountAssetV2

	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		b.Fatal(err)
	}
	s.CreateAccount(owner, corepb.AccountType_Normal)
	for i := 0; i < 64; i++ {
		if err := s.SetAccountKV(owner, domain, []byte(fmt.Sprintf("tok/%04d", i)), []byte("12345678")); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := s.Commit(); err != nil {
		b.Fatal(err)
	}
	scope := s.NewCommitScope()
	defer scope.Discard()
	for i := 0; i < 8; i++ {
		if err := s.SetAccountKV(owner, domain, []byte(fmt.Sprintf("tok/%04d", i)), []byte("99999999")); err != nil {
			b.Fatal(err)
		}
	}
	if _, _, err := s.CommitWithStatsOptionsInScope(scope, CommitOptions{
		BlockNumber:       2,
		FlushLatestDomain: func() error { return nil },
	}); err != nil {
		b.Fatal(err)
	}
	// Stage unrelated dirty keys (different domain) + 2 matching dirty keys.
	for i := 0; i < 16; i++ {
		if err := s.SetAccountKV(owner, kvdomains.AccountAsset, []byte(fmt.Sprintf("other/%04d", i)), []byte("x")); err != nil {
			b.Fatal(err)
		}
	}
	_ = s.SetAccountKV(owner, domain, []byte("tok/0000"), []byte("dirty"))

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		if err := s.IterateAccountKV(owner, domain, []byte("tok/"), func(_, _ []byte) (bool, error) {
			count++
			return true, nil
		}); err != nil {
			b.Fatal(err)
		}
		if count != 64 {
			b.Fatalf("count=%d, want 64", count)
		}
	}
}

// STATE-22: prepareFlush deduplicates by physical key digest backwards before
// computing value digest, preserving last-writer-wins on colliding raw slots.
func TestStoragePreimagePrepareFlushDeduplicatesKeyBeforeValDigest(t *testing.T) {
	cache := newStoragePreimageCache(4096)
	defer cache.close()

	owner := testAddr(0x45)
	var physKey [rawdb.StateStoragePreimageOptimizedKeyLen]byte
	copy(physKey[:], bytes.Repeat([]byte{0xab}, 32))

	slotA := tcommon.Hash{31: 0x01}
	slotB := tcommon.Hash{31: 0x02}
	records := []StoragePreimageRecord{
		{Owner: owner, Generation: 0, PhysicalKey: physKey, PhysicalKeyLen: 32, RawSlot: slotA},
		{Owner: owner, Generation: 0, PhysicalKey: physKey, PhysicalKeyLen: 32, RawSlot: slotA},
		{Owner: owner, Generation: 0, PhysicalKey: physKey, PhysicalKeyLen: 32, RawSlot: slotB},
	}

	var keyDigests, valDigests int
	storagePreimageDigestHook = func(isVal bool) {
		if isVal {
			valDigests++
		} else {
			keyDigests++
		}
	}
	defer func() { storagePreimageDigestHook = nil }()

	toWrite, dedupHits := cache.prepareFlush(records, true)
	if len(toWrite) != 1 || dedupHits != 2 {
		t.Fatalf("prepareFlush got len=%d dedupHits=%d, want 1 and 2", len(toWrite), dedupHits)
	}
	if keyDigests != 3 || valDigests != 1 {
		t.Fatalf("prepareFlush digests: keyDigests=%d valDigests=%d, want 3 and 1 (deduplicated records must skip raw-slot SHA-256)", keyDigests, valDigests)
	}
	if records[toWrite[0].idx].RawSlot != slotB {
		t.Fatalf("winner slot=%x, want last-writer-wins slotB=%x", records[toWrite[0].idx].RawSlot, slotB)
	}

	disk := ethrawdb.NewMemoryDatabase()
	coord, seq := cache.beginWrite()
	if err := writeStoragePreimageRecords(disk, records, toWrite); err != nil {
		cache.abortWrite(coord, toWrite)
		t.Fatal(err)
	}
	cache.recordFlushed(toWrite, dedupHits, true, coord, seq)

	got, ok, err := rawdb.ReadStateStoragePreimage(disk, owner, 0, physKey[:32])
	if err != nil || !ok || got != slotB {
		t.Fatalf("persisted preimage=(%x, %v, %v), want %x", got, ok, err, slotB)
	}

	// Subsequent identical batch should be 100% cache-deduplicated.
	toWrite2, dedupHits2 := cache.prepareFlush(records, true)
	if len(toWrite2) != 0 || dedupHits2 != len(records) {
		t.Fatalf("second prepareFlush got len=%d dedupHits=%d, want 0 and %d", len(toWrite2), dedupHits2, len(records))
	}
}

// STATE-24: countPredictedStorageSlots must match len(appendPredictedStorageSlots)
// across every template shape and actor combination, and budget-saturated
// storageCapped arithmetic must match exact per-slot semantics.
func TestCountPredictedStorageSlotsParity(t *testing.T) {
	var zero20 [20]byte
	caller := [20]byte{1: 0x11}
	arg0 := [20]byte{2: 0x22}
	arg1 := [20]byte{3: 0x33}

	templates := []storageSlotTemplate{
		{},
		{callerMapSlots: []uint8{0, 1, 2}},
		{arg0MapSlots: []uint8{3, 4}, arg1MapSlots: []uint8{5}},
		{constSlots: []uint8{0, 7, 15}},
		{
			callerMapSlots: []uint8{0, 2},
			arg0MapSlots:   []uint8{1},
			arg1MapSlots:   []uint8{4, 5},
			nestedMapSlots: []nestedMapSlotSpec{
				{slot: 1, outerRole: slotActorCaller, innerRole: slotActorArg0},
				{slot: 2, outerRole: slotActorArg0, innerRole: slotActorArg1},
				{slot: 3, outerRole: slotActorArg1, innerRole: slotActorCaller},
			},
			constSlots: []uint8{6, 9},
		},
	}
	actors := [][3][20]byte{
		{zero20, zero20, zero20},
		{caller, zero20, zero20},
		{caller, arg0, zero20},
		{caller, zero20, arg1},
		{caller, arg0, arg1},
		{zero20, arg0, arg1},
	}

	var buf []tcommon.Hash
	for ti, tpl := range templates {
		for ai, a := range actors {
			got := countPredictedStorageSlots(tpl, a[0], a[1], a[2])
			want := uint64(len(appendPredictedStorageSlots(buf[:0], tpl, a[0], a[1], a[2])))
			if got != want {
				t.Fatalf("template=%d actor=%d count=%d, want %d", ti, ai, got, want)
			}
		}
	}

	// Verify budget-saturation arithmetic matches legacy slot loop for both
	// useOptimized=false and useOptimized=true.
	tpl := templates[len(templates)-1]
	for _, useOptimized := range []bool{false, true} {
		// Simulate 400 triggers hitting maxStoragePrefetchRows=2048.
		refPlanned, refCapped := uint64(0), uint64(0)
		optPlanned, optCapped := uint64(0), uint64(0)
		for i := 0; i < 400; i++ {
			c := caller
			c[19] = byte(i)
			a0 := arg0
			a0[19] = byte(i >> 8)
			a1 := arg1
			if i%3 == 0 {
				a1 = zero20
			}
			// Reference loop (original).
			slots := appendPredictedStorageSlots(buf[:0], tpl, c, a0, a1)
			for _, _ = range slots {
				if refPlanned >= maxStoragePrefetchRows {
					refCapped++
					continue
				}
				refPlanned++
				if useOptimized {
					if refPlanned >= maxStoragePrefetchRows {
						refCapped++
						continue
					}
					refPlanned++
				}
			}
			// Optimized loop (STATE-24).
			if optPlanned >= maxStoragePrefetchRows {
				optCapped += countPredictedStorageSlots(tpl, c, a0, a1)
				continue
			}
			optSlots := appendPredictedStorageSlots(buf[:0], tpl, c, a0, a1)
			for idx := range optSlots {
				if optPlanned >= maxStoragePrefetchRows {
					optCapped += uint64(len(optSlots) - idx)
					break
				}
				optPlanned++
				if useOptimized {
					if optPlanned >= maxStoragePrefetchRows {
						optCapped++
						continue
					}
					optPlanned++
				}
			}
		}
		if optPlanned != refPlanned || optCapped != refCapped || optCapped == 0 {
			t.Fatalf("useOptimized=%v got (planned=%d capped=%d), want (%d, %d)",
				useOptimized, optPlanned, optCapped, refPlanned, refCapped)
		}
	}

	// Production StateReadAhead planner test: saturate maxStoragePrefetchRows
	// through NewStateReadAhead + EnqueueBlocks and verify actual scheduled and
	// capped telemetry counters match exact expected counts.
	for _, useOpt := range []bool{false, true} {
		disk := ethrawdb.NewMemoryDatabase()
		contract := readAheadAddress(0x88)
		owner0 := readAheadAddress(0x89)
		meta := &contractpb.SmartContract{OriginAddress: owner0.Bytes(), TrxHash: []byte{7, 8, 9}}
		metaEnc, err := statecodec.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		env, err := (&StateAccountV3{Version: StateAccountVersion, AccountKVGeneration: 1}).Encode()
		if err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateAccountLatest(disk, contract, env); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.WriteStateKVLatest(disk, contract, 1, kvdomains.ContractMetadata, contractMetaKVKey, metaEnc); err != nil {
			t.Fatal(err)
		}
		bufRA := blockbuffer.New(disk)
		bufRA.SetBaseReadCacheSize(1 << 20)
		prefetcher := NewStateReadAhead(bufRA, StateReadAheadConfig{
			Workers:             1,
			QueueBlocks:         4,
			QueueBytes:          4 << 20,
			UseOptimizedStorage: func() bool { return useOpt },
		})
		prefetcher.Start()

		// Warm contract metadata via block 1, then train a 2-slot ERC20 transfer template.
		toInit := [20]byte{19: 0x01}
		prefetcher.EnqueueBlocks([]*types.Block{testTriggerBlock(t, 1, owner0, contract, testTRC20Calldata(selectorERC20Transfer, toInit))})
		prefetcher.Wait()

		c1 := [20]byte{18: 0x01, 19: 0x01}
		t1 := [20]byte{18: 0x01, 19: 0x02}
		c2 := [20]byte{18: 0x02, 19: 0x01}
		t2 := [20]byte{18: 0x02, 19: 0x02}
		prefetcher.ObserveContractSlots(contract, 1, selectorERC20Transfer, c1, t1, [20]byte{}, []tcommon.Hash{testMapSlot(c1, 2), testMapSlot(t1, 2)})
		prefetcher.ObserveContractSlots(contract, 1, selectorERC20Transfer, c2, t2, [20]byte{}, []tcommon.Hash{testMapSlot(c2, 2), testMapSlot(t2, 2)})

		// Build a single block with 1,200 distinct triggers (each predicts 2 unique
		// slots -> 2,400 legacy rows or 4,800 legacy+opt rows, strictly exceeding
		// maxStoragePrefetchRows = 2,048).
		const numTriggers = 1200
		txs := make([]*corepb.Transaction, 0, numTriggers)
		for i := 0; i < numTriggers; i++ {
			var callerAddr tcommon.Address
			callerAddr[0] = tcommon.AddressPrefixMainnet
			binary.BigEndian.PutUint32(callerAddr[17:21], uint32(10000+i))
			var recipient20 [20]byte
			binary.BigEndian.PutUint32(recipient20[16:20], uint32(50000+i))
			param, err := anypb.New(&contractpb.TriggerSmartContract{
				OwnerAddress:    callerAddr.Bytes(),
				ContractAddress: contract.Bytes(),
				Data:            testTRC20Calldata(selectorERC20Transfer, recipient20),
			})
			if err != nil {
				t.Fatal(err)
			}
			txs = append(txs, &corepb.Transaction{
				RawData: &corepb.TransactionRaw{
					Contract: []*corepb.Transaction_Contract{{
						Type:      corepb.Transaction_Contract_TriggerSmartContract,
						Parameter: param,
					}},
				},
			})
		}
		bigBlock := types.NewBlockFromPB(&corepb.Block{
			BlockHeader:  &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 2}},
			Transactions: txs,
		})
		prefetcher.EnqueueBlocks([]*types.Block{bigBlock})
		prefetcher.Wait()
		stats := prefetcher.Stats()
		prefetcher.Close()

		// Expected exact budget-capped counts:
		// Each trigger produces 2 unique slots (caller + recipient, distinct across all 1200 txs).
		// - useOpt=false: 1024 triggers fill 2048 rows; remaining 176 triggers * 2 slots = 352 capped.
		// - useOpt=true:  512 triggers fill 2048 rows (4 rows/trigger); remaining 688 triggers * 2 slots = 1376 capped.
		wantCapped := uint64(352)
		if useOpt {
			wantCapped = 1376
		}
		if stats.StorageRows != maxStoragePrefetchRows || stats.StorageCappedAttempts != wantCapped {
			t.Fatalf("production StateReadAhead(useOpt=%v) StorageRows=%d (want %d), StorageCappedAttempts=%d (want %d)",
				useOpt, stats.StorageRows, maxStoragePrefetchRows, stats.StorageCappedAttempts, wantCapped)
		}
	}
}

// STATE-25: Recording wrappers + Recorded internal helpers preserve identical
// access sets on both cache hit and cache miss for permissions and assets.
func TestAccessSetSymmetryNoTripleRecordPermissionsAndAssets(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	owner := testAddr(0x51)

	setup, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	setup.CreateAccount(owner, corepb.AccountType_Normal)
	if err := setup.WriteAssetIssue(1000001, &contractpb.AssetIssueContract{
		Id:                      "1000001",
		OwnerAddress:            owner.Bytes(),
		Name:                    []byte("TOK"),
		FreeAssetNetLimit:       500,
		PublicFreeAssetNetLimit: 1000,
	}); err != nil {
		t.Fatal(err)
	}
	root, err := setup.Commit()
	if err != nil {
		t.Fatal(err)
	}

	collect := func(fn func(*StateDB)) (map[TransactionAccessKey]TransactionAccessMode, map[string]int) {
		sdb, err := New(root, db)
		if err != nil {
			t.Fatal(err)
		}
		var rec TransactionAccessRecorder
		rec.Reset(16)
		callCounts := make(map[string]int)
		recordAccountKVReadHook = func(o tcommon.Address, d kvdomains.KVDomain, lk []byte) {
			callCounts[fmt.Sprintf("%x:%d:%x", o[:], d, lk)]++
		}
		defer func() { recordAccountKVReadHook = nil }()
		sdb.SetTransactionAccessRecorder(&rec)
		fn(sdb)
		sdb.SetTransactionAccessRecorder(nil)
		out := make(map[TransactionAccessKey]TransactionAccessMode)
		rec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
			out[k] = m
			return true
		})
		return out, callCounts
	}

	// Permissions: cold miss vs warm cache hit must record the exact expected
	// dependency key set AND invoke recordAccountKVRead exactly once per key.
	wantPermLogicalKey := accountActivePermissionKey(2)
	wantPermCountKey := fmt.Sprintf("%x:%d:%x", owner[:], kvdomains.AccountPermissionAux, wantPermLogicalKey)
	wantPermAccessKey := TransactionAccessKey{
		Kind:       TransactionAccessAccountKV,
		Address:    owner,
		KVDomain:   kvdomains.AccountPermissionAux,
		LogicalKey: string(wantPermLogicalKey),
	}
	permCold, permColdCounts := collect(func(s *StateDB) {
		if _, err := s.AccountPermissionByID(owner, 2); err != nil {
			t.Fatalf("cold AccountPermissionByID err=%v", err)
		}
	})
	if len(permColdCounts) != 1 || permColdCounts[wantPermCountKey] != 1 {
		t.Fatalf("cold AccountPermissionByID recordAccountKVRead counts = %v, want {%s: 1}", permColdCounts, wantPermCountKey)
	}
	if permCold[wantPermAccessKey] != TransactionAccessRead {
		t.Fatalf("cold AccountPermissionByID missing expected access key %+v: got %v", wantPermAccessKey, permCold)
	}
	sdbWarm, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = sdbWarm.AccountPermissionByID(owner, 2) // populate cache
	var warmRec TransactionAccessRecorder
	warmRec.Reset(16)
	permWarmCounts := make(map[string]int)
	recordAccountKVReadHook = func(o tcommon.Address, d kvdomains.KVDomain, lk []byte) {
		permWarmCounts[fmt.Sprintf("%x:%d:%x", o[:], d, lk)]++
	}
	sdbWarm.SetTransactionAccessRecorder(&warmRec)
	if _, err := sdbWarm.AccountPermissionByID(owner, 2); err != nil {
		t.Fatalf("warm AccountPermissionByID err=%v", err)
	}
	sdbWarm.SetTransactionAccessRecorder(nil)
	recordAccountKVReadHook = nil
	if len(permWarmCounts) != 1 || permWarmCounts[wantPermCountKey] != 1 {
		t.Fatalf("warm AccountPermissionByID recordAccountKVRead counts = %v, want {%s: 1}", permWarmCounts, wantPermCountKey)
	}
	permWarm := make(map[TransactionAccessKey]TransactionAccessMode)
	warmRec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
		permWarm[k] = m
		return true
	})
	if permWarm[wantPermAccessKey] != TransactionAccessRead {
		t.Fatalf("warm AccountPermissionByID missing expected access key %+v: got %v", wantPermAccessKey, permWarm)
	}
	if len(permCold) != len(permWarm) {
		t.Fatalf("permission access sets diverged: cold=%v warm=%v", permCold, permWarm)
	}
	for k, m := range permCold {
		if permWarm[k] != m {
			t.Fatalf("permission access key %+v: cold=%v warm=%v", k, m, permWarm[k])
		}
	}

	// Assets: cold miss vs warm cache hit must record the exact expected static
	// + bandwidth dependency keys AND invoke recordAccountKVRead once per key.
	var wantAssetStaticKey [9]byte
	wantAssetStaticKey[0] = assetV2Tag
	binary.BigEndian.PutUint64(wantAssetStaticKey[1:], 1000001)
	var wantAssetHotKey [9]byte
	wantAssetHotKey[0] = assetV2BandwidthTag
	binary.BigEndian.PutUint64(wantAssetHotKey[1:], 1000001)
	wantAssetCountKeys := []string{
		fmt.Sprintf("%x:%d:%x", tcommon.SystemAccountAddress[:], kvdomains.SystemAsset, wantAssetStaticKey[:]),
		fmt.Sprintf("%x:%d:%x", tcommon.SystemAccountAddress[:], kvdomains.SystemAsset, wantAssetHotKey[:]),
	}
	wantAssetAccessKeys := []TransactionAccessKey{
		{
			Kind:       TransactionAccessAccountKV,
			Address:    tcommon.SystemAccountAddress,
			KVDomain:   kvdomains.SystemAsset,
			LogicalKey: string(wantAssetStaticKey[:]),
		},
		{
			Kind:       TransactionAccessAccountKV,
			Address:    tcommon.SystemAccountAddress,
			KVDomain:   kvdomains.SystemAsset,
			LogicalKey: string(wantAssetHotKey[:]),
		},
	}
	assetCold, assetColdCounts := collect(func(s *StateDB) {
		if _, ok, err := s.ReadAssetBandwidthView(1000001); err != nil || !ok {
			t.Fatalf("cold ReadAssetBandwidthView ok=%v err=%v", ok, err)
		}
	})
	if len(assetColdCounts) != len(wantAssetCountKeys) {
		t.Fatalf("cold ReadAssetBandwidthView counts = %v, want %v", assetColdCounts, wantAssetCountKeys)
	}
	for _, k := range wantAssetCountKeys {
		if assetColdCounts[k] != 1 {
			t.Fatalf("cold ReadAssetBandwidthView called recordAccountKVRead %d times for %s, want 1", assetColdCounts[k], k)
		}
	}
	for _, k := range wantAssetAccessKeys {
		if assetCold[k] != TransactionAccessRead {
			t.Fatalf("cold ReadAssetBandwidthView missing expected access key %+v: got %v", k, assetCold)
		}
	}
	sdbAsset, err := New(root, db)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = sdbAsset.ReadAssetBandwidthView(1000001)
	var assetRec TransactionAccessRecorder
	assetRec.Reset(16)
	assetWarmCounts := make(map[string]int)
	recordAccountKVReadHook = func(o tcommon.Address, d kvdomains.KVDomain, lk []byte) {
		assetWarmCounts[fmt.Sprintf("%x:%d:%x", o[:], d, lk)]++
	}
	sdbAsset.SetTransactionAccessRecorder(&assetRec)
	if _, ok, err := sdbAsset.ReadAssetBandwidthView(1000001); err != nil || !ok {
		t.Fatalf("warm ReadAssetBandwidthView ok=%v err=%v", ok, err)
	}
	sdbAsset.SetTransactionAccessRecorder(nil)
	recordAccountKVReadHook = nil
	if len(assetWarmCounts) != len(wantAssetCountKeys) {
		t.Fatalf("warm ReadAssetBandwidthView counts = %v, want %v", assetWarmCounts, wantAssetCountKeys)
	}
	for _, k := range wantAssetCountKeys {
		if assetWarmCounts[k] != 1 {
			t.Fatalf("warm ReadAssetBandwidthView called recordAccountKVRead %d times for %s, want 1", assetWarmCounts[k], k)
		}
	}
	assetWarm := make(map[TransactionAccessKey]TransactionAccessMode)
	assetRec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
		assetWarm[k] = m
		return true
	})
	for _, k := range wantAssetAccessKeys {
		if assetWarm[k] != TransactionAccessRead {
			t.Fatalf("warm ReadAssetBandwidthView missing expected access key %+v: got %v", k, assetWarm)
		}
	}
	if len(assetCold) != len(assetWarm) {
		t.Fatalf("asset access sets diverged: cold=%v warm=%v", assetCold, assetWarm)
	}
	for k, m := range assetCold {
		if assetWarm[k] != m {
			t.Fatalf("asset access key %+v: cold=%v warm=%v", k, m, assetWarm[k])
		}
	}
}

type zeroAllocPredecessorStore struct {
	accountKVPhysicalLatestStore
	key []byte
	val []byte
}

func (s *zeroAllocPredecessorStore) ReadKVLatestBefore(_ tcommon.Address, _ uint64, _ kvdomains.KVDomain, _, _ []byte) ([]byte, []byte, bool, error) {
	return s.key, s.val, true, nil
}

// STATE-28: AccountKVBefore / readLatestBefore with empty pending, unrelated
// pending (0 overlay allocs), matching pending puts, pending tombstones hiding
// physical rows, and dirty overrides/tombstones.
func TestAccountKVBeforeFastPathAndOverlaySemantics(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabase(disk)
	t.Cleanup(func() { _ = db.Close() })
	owner := tcommon.SystemAccountAddress
	other := testAddr(0x61)
	domain := kvdomains.SystemReward

	s, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.CreateAccount(owner, corepb.AccountType_Normal)
	s.CreateAccount(other, corepb.AccountType_Normal)
	for _, k := range []string{"r/01", "r/03", "r/05"} {
		if err := s.SetAccountKV(owner, domain, []byte(k), []byte("phys-"+k)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Commit(); err != nil {
		t.Fatal(err)
	}

	// Empty pending: predecessor of r/05 is r/03.
	scope := s.NewCommitScope()
	defer scope.Discard()
	k, v, ok, err := s.AccountKVBefore(owner, domain, []byte("r/"), []byte("r/05"))
	if err != nil || !ok || string(k) != "r/03" || string(v) != "phys-r/03" {
		t.Fatalf("empty pending AccountKVBefore = (%q, %q, %v, %v)", k, v, ok, err)
	}

	// Unrelated pending entries (different owner/domain): verify 0 allocs on
	// readLatestBefore fast path when latestStore provides native predecessor.
	batch := newAccountKVLatestDomainBatch(disk, func(tcommon.Address) (uint64, error) { return 0, nil }, nil, nil)
	batch.latestStore = &zeroAllocPredecessorStore{key: []byte("r/03"), val: []byte("phys-r/03")}
	for i := 0; i < 500; i++ {
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		batch.rememberPut(other, 0, kvdomains.ContractStorage, slot[:], []byte{1})
	}
	prefix := []byte("r/")
	upper := []byte("r/05")
	allocs := testing.AllocsPerRun(100, func() {
		rk, rv, rok, rerr := batch.readLatestBefore(owner, 0, domain, prefix, upper)
		if rerr != nil || !rok || len(rk) == 0 || len(rv) == 0 {
			t.Fatalf("unexpected fast-path result (%q, %q, %v, %v)", rk, rv, rok, rerr)
		}
	})
	if allocs != 0 {
		t.Fatalf("readLatestBefore with unrelated pending allocated %v allocs/op, want 0", allocs)
	}

	// Matching pending put (r/04) and pending tombstone hiding r/03 staged
	// ONLY in scope.latestWriter.pending (NOT materialized to physical layer!).
	scope.latestWriter.rememberPut(owner, 0, domain, []byte("r/04"), []byte("pend-r/04"))
	scope.latestWriter.rememberDelete(owner, 0, domain, []byte("r/03"))
	// Verify physical store STILL retains old physical r/03 and lacks r/04.
	if phys03, ok, err := rawdb.ReadStateKVLatest(s.accountKVIndex(), owner, 0, domain, []byte("r/03")); err != nil || !ok || string(phys03) != "phys-r/03" {
		t.Fatalf("physical layer leaked pending delete r/03: (%q, %v, %v)", phys03, ok, err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(s.accountKVIndex(), owner, 0, domain, []byte("r/04")); err != nil || ok {
		t.Fatalf("physical layer leaked pending put r/04: ok=%v err=%v", ok, err)
	}
	k, v, ok, err = s.AccountKVBefore(owner, domain, []byte("r/"), []byte("r/05"))
	if err != nil || !ok || string(k) != "r/04" || string(v) != "pend-r/04" {
		t.Fatalf("pending put AccountKVBefore = (%q, %q, %v, %v), want r/04", k, v, ok, err)
	}
	k, v, ok, err = s.AccountKVBefore(owner, domain, []byte("r/"), []byte("r/04"))
	if err != nil || !ok || string(k) != "r/01" || string(v) != "phys-r/01" {
		t.Fatalf("pending tombstone AccountKVBefore = (%q, %q, %v, %v), want r/01 (skipping deleted r/03)", k, v, ok, err)
	}

	// Dirty tombstone hiding pending r/04 -> falls back to r/01.
	if err := s.DeleteAccountKV(owner, domain, []byte("r/04")); err != nil {
		t.Fatal(err)
	}
	k, v, ok, err = s.AccountKVBefore(owner, domain, []byte("r/"), []byte("r/05"))
	if err != nil || !ok || string(k) != "r/01" || string(v) != "phys-r/01" {
		t.Fatalf("dirty tombstone AccountKVBefore = (%q, %q, %v, %v), want r/01", k, v, ok, err)
	}
}

func BenchmarkAccountKVBefore10kUnrelatedPending(b *testing.B) {
	disk := ethrawdb.NewMemoryDatabase()
	owner := tcommon.SystemAccountAddress
	other := testAddr(0x62)
	domain := kvdomains.SystemReward

	if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, []byte("r/01"), []byte("v1")); err != nil {
		b.Fatal(err)
	}
	if err := rawdb.WriteStateKVLatest(disk, owner, 0, domain, []byte("r/03"), []byte("v3")); err != nil {
		b.Fatal(err)
	}
	batch := newAccountKVLatestDomainBatch(disk, func(tcommon.Address) (uint64, error) { return 0, nil }, nil, nil)
	for i := 0; i < 10_000; i++ {
		var slot [32]byte
		binary.BigEndian.PutUint64(slot[24:], uint64(i))
		batch.rememberPut(other, 0, kvdomains.ContractStorage, slot[:], []byte{1, 2, 3, 4})
	}
	prefix := []byte("r/")
	upper := []byte("r/05")

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k, _, ok, err := batch.readLatestBefore(owner, 0, domain, prefix, upper)
		if err != nil || !ok || len(k) == 0 {
			b.Fatalf("readLatestBefore failed: ok=%v err=%v", ok, err)
		}
	}
}

// STATE-29: Concurrent -race stress test for two-generation RWMutex stateCodeCache
// covering get, getReadOnly, matches, admit, warm promotion, eviction, and close.
func TestStateCodeCacheTwoGenConcurrentStressAndClose(t *testing.T) {
	const numCodes = 64
	codes := make([][]byte, numCodes)
	hashes := make([]tcommon.Hash, numCodes)
	for i := 0; i < numCodes; i++ {
		codes[i], hashes[i] = cacheTestCode(byte(i+1), 128+(i%5)*32)
	}
	// Small enough to exercise frequent hot->warm rotations and evictions.
	cache := newStateCodeCache(8 * (256 + codeCacheEntryOverhead))
	defer cache.close()

	const workers = 16
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 400; i++ {
				idx := (w*7 + i) % numCodes
				switch i % 5 {
				case 0:
					cache.admit(hashes[idx], codes[idx])
				case 1:
					if got, ok := cache.get(hashes[idx]); ok {
						if !bytes.Equal(got, codes[idx]) {
							t.Errorf("get mismatch for idx=%d", idx)
							return
						}
						got[0] ^= 0xff // mutate caller-owned slice
					}
				case 2:
					if got, ok := cache.getReadOnly(hashes[idx]); ok {
						if !bytes.Equal(got, codes[idx]) || cap(got) != len(got) {
							t.Errorf("getReadOnly mismatch/cap for idx=%d", idx)
							return
						}
					}
				case 3:
					if ok := cache.matches(hashes[idx], codes[idx]); ok {
						// Verify corrupted copy never matches.
						bad := append([]byte(nil), codes[idx]...)
						bad[0] ^= 0xff
						if cache.matches(hashes[idx], bad) {
							t.Errorf("matches accepted corrupted code for idx=%d", idx)
							return
						}
					}
				case 4:
					cache.admitVerified(hashes[idx], codes[idx])
				}
			}
		}()
	}
	wg.Wait()

	cache.mu.Lock()
	if cache.bytes != cache.hotBytes+cache.warmBytes {
		cache.mu.Unlock()
		t.Fatalf("byte invariant violated: bytes=%d hot=%d warm=%d", cache.bytes, cache.hotBytes, cache.warmBytes)
	}
	if cache.bytes > cache.maxBytes {
		cache.mu.Unlock()
		t.Fatalf("bytes=%d exceeded maxBytes=%d", cache.bytes, cache.maxBytes)
	}
	cache.mu.Unlock()

	// Concurrent readers racing with close() must never race or panic.
	var closeWG sync.WaitGroup
	for w := 0; w < 8; w++ {
		w := w
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			for i := 0; i < 200; i++ {
				idx := (w + i) % numCodes
				_, _ = cache.getReadOnly(hashes[idx])
				_, _ = cache.get(hashes[idx])
				_ = cache.matches(hashes[idx], codes[idx])
				_ = cache.admit(hashes[idx], codes[idx])
			}
		}()
	}
	cache.close()
	closeWG.Wait()

	if _, ok := cache.get(hashes[0]); ok {
		t.Fatal("closed cache returned hit")
	}
}

func BenchmarkStateCodeCacheReadOnlyParallel(b *testing.B) {
	code, hash := cacheTestCode(0xa1, 16<<10)
	cache := newStateCodeCache(1 << 20)
	defer cache.close()
	cache.admit(hash, code)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var local []byte
		for pb.Next() {
			local, _ = cache.getReadOnly(hash)
		}
		runtime.KeepAlive(local)
	})
}
