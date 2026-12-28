package state

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"reflect"
	"sync"
	"testing"
	"unsafe"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func assertTypePointerFree(t *testing.T, typ reflect.Type) {
	t.Helper()
	switch typ.Kind() {
	case reflect.Ptr, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String, reflect.UnsafePointer:
		t.Fatalf("type %s contains pointer kind %s (violates noscan)", typ, typ.Kind())
	case reflect.Array:
		assertTypePointerFree(t, typ.Elem())
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			assertTypePointerFree(t, typ.Field(i).Type)
		}
	}
}

func TestLegacyPhysicalRowAndStorageSlotNoscanLayout(t *testing.T) {
	assertTypePointerFree(t, reflect.TypeOf(legacyPhysicalRow{}))
	assertTypePointerFree(t, reflect.TypeOf(storageSlot{}))
	assertTypePointerFree(t, reflect.TypeOf(demotedStorageQueueEntry{}))
	if got := unsafe.Sizeof(legacyPhysicalRow{}); got != 37 {
		t.Fatalf("sizeof(legacyPhysicalRow) = %d, want 37", got)
	}
}

func TestLegacyStorageNon32SideMapLifecycleAndNoLeak(t *testing.T) {
	sdb := newTestStateDB(t)
	addr := testAddr(0x81)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	slotShort := tcommon.Hash{31: 0x01}
	keyShort := sdb.LegacyTVMStorageRowKey(addr, slotShort)
	rawShort := []byte{0x12, 0x34, 0x56}
	if err := rawdb.WriteStateKVLatest(sdb.db.DiskDB(), addr, 0, kvdomains.ContractStorage, keyShort[:], rawShort); err != nil {
		t.Fatal(err)
	}

	reopened, err := New(tcommon.Hash{}, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	val, beforeNon32, hasBefore, before32, exists, err := reopened.ReadLegacyTVMStorageRow(addr, slotShort, keyShort)
	if err != nil || !exists || !hasBefore || before32 || !bytes.Equal(beforeNon32, rawShort) {
		t.Fatalf("cold non-32 read = (%x, %x, hasBefore=%v, before32=%v, exists=%v, err=%v)",
			val, beforeNon32, hasBefore, before32, exists, err)
	}
	// Mutate caller slice to verify cached side-map owns an isolated copy.
	beforeNon32[0] ^= 0xff
	val2, beforeNon32Cached, hasBefore2, before32Cached, exists2, err := reopened.ReadLegacyTVMStorageRow(addr, slotShort, keyShort)
	if err != nil || !exists2 || !hasBefore2 || before32Cached || val2 != val || !bytes.Equal(beforeNon32Cached, rawShort) {
		t.Fatalf("cached non-32 read corrupted: got %x want %x", beforeNon32Cached, rawShort)
	}

	obj := reopened.stateObjects[addr]
	if len(obj.legacyStorageNon32) != 1 {
		t.Fatalf("legacyStorageNon32 len = %d, want 1", len(obj.legacyStorageNon32))
	}

	// Blind write (before == nil) must consume cached non-32 pre-image and commit 32-byte value,
	// cleaning up legacyStorageNon32 back to nil.
	newVal := tcommon.Hash{31: 0x99}
	if err := reopened.WriteLegacyTVMStorageRow(addr, keyShort, newVal, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.Commit(); err != nil {
		t.Fatal(err)
	}
	if obj.legacyStorageNon32 != nil {
		t.Fatalf("expected nil legacyStorageNon32 after 32-byte overwrite commit, got %v", obj.legacyStorageNon32)
	}
	val3, beforeNon32After, hasBefore3, before32After, exists3, err := reopened.ReadLegacyTVMStorageRow(addr, slotShort, keyShort)
	if err != nil || !exists3 || !hasBefore3 || !before32After || beforeNon32After != nil || val3 != newVal {
		t.Fatalf("post-commit 32B read = (%x, %x, hasBefore=%v, before32=%v, exists=%v, err=%v)",
			val3, beforeNon32After, hasBefore3, before32After, exists3, err)
	}

	// Verify trimLegacyStorageRows also cleans up non-32 side-map entries on eviction.
	non32KeyA := tcommon.Hash{0xaa, 0x01}
	non32KeyB := tcommon.Hash{0xaa, 0x02}
	obj.cacheLegacyStorageRowNon32(non32KeyA, tcommon.Hash{31: 1}, []byte{1}, false)
	obj.cacheLegacyStorageRowNon32(non32KeyB, tcommon.Hash{31: 2}, []byte{2}, true)
	for i := 0; i <= maxStateObjectCachedStorageSlots; i++ {
		var k tcommon.Hash
		binary.BigEndian.PutUint32(k[28:], uint32(i+100))
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true, hot: false})
	}
	obj.trimLegacyStorageRows(maxStateObjectCachedStorageSlots)
	if _, ok := obj.legacyStorageNon32[non32KeyA]; ok {
		t.Fatal("cold non32KeyA survived Pass-1 trim in legacyStorageNon32")
	}
	if !bytes.Equal(obj.legacyStorageNon32[non32KeyB], []byte{2}) {
		t.Fatalf("hot non32KeyB lost its non-32 bytes during Pass-1 trim: %v", obj.legacyStorageNon32)
	}
	obj.releaseLegacyStorageRows()
	if obj.legacyStorageNon32 != nil {
		t.Fatal("releaseLegacyStorageRows failed to nil legacyStorageNon32")
	}
}

func TestUpdateCommittedLegacyStorageRowsDoesNotMarkOneShotColdWritesHot(t *testing.T) {
	sdb := newTestStateDB(t)
	usdt := testAddr(0x82)
	sdb.CreateAccount(usdt, corepb.AccountType_Contract)

	const hotHolders = 400
	hotSlots := make([]tcommon.Hash, hotHolders)
	hotKeys := make([]tcommon.Hash, hotHolders)
	for i := range hotHolders {
		binary.BigEndian.PutUint32(hotSlots[i][28:], uint32(i+1))
		hotKeys[i] = sdb.LegacyTVMStorageRowKey(usdt, hotSlots[i])
		if err := sdb.WriteLegacyTVMStorageRow(usdt, hotKeys[i], tcommon.Hash{31: 0x11}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	// Touch all 400 hot holder slots across two distinct transactions so they
	// earn genuine cross-transaction hot=true without exceeding Tier-0 hits!
	// Wait: 400 cross-tx hits would promote to Tier-1 (>=128 hits), so test 100
	// genuinely hot holders (< 128 Tier-1 threshold) with zero manual counter resets!
	reopened, err := New(tcommon.Hash{}, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	const activeHotHolders = 100
	for pass := 0; pass < 2; pass++ {
		for i := range activeHotHolders {
			if _, _, _, _, exists, err := reopened.ReadLegacyTVMStorageRow(usdt, hotSlots[i], hotKeys[i]); err != nil || !exists {
				t.Fatalf("hot slot %d read failed: exists=%v err=%v", i, exists, err)
			}
		}
		reopened.FinalizeTransaction()
	}
	hitsAfterHotWarm := reopened.stateObjects[usdt].storageCacheHits
	if hitsAfterHotWarm != activeHotHolders {
		t.Fatalf("hitsAfterHotWarm = %d, want %d", hitsAfterHotWarm, activeHotHolders)
	}

	// Simulate 4,100 realistic one-shot new-recipient transfers WITHOUT resetting
	// storageCacheHits manually:
	// 1. Explicit opSload cold miss inserts exists=false, hot=false at current txTag.
	// 2. Same-tx opSstore energy-pricing read hits legacyStorageRows at the SAME txTag
	//    (must NOT flip hot=true and must NOT increment storageCacheHits!).
	// 3. Root commit writes non-zero balance, followed by FinalizeTransaction().
	const oneShotRecipients = 4100
	for i := range oneShotRecipients {
		var slot tcommon.Hash
		slot[16] = 0xf0
		binary.BigEndian.PutUint32(slot[28:], uint32(i+1))
		key := reopened.LegacyTVMStorageRowKey(usdt, slot)
		// 1st read in tx: explicit SLOAD
		if _, _, _, _, exists, err := reopened.ReadLegacyTVMStorageRow(usdt, slot, key); err != nil || exists {
			t.Fatalf("expected cold absent recipient %d, got exists=%v err=%v", i, exists, err)
		}
		// 2nd read in SAME tx: SSTORE gas-pricing lookup
		if _, _, _, _, exists, err := reopened.ReadLegacyTVMStorageRow(usdt, slot, key); err != nil || exists {
			t.Fatalf("expected same-tx absent recipient %d, got exists=%v err=%v", i, exists, err)
		}
		if err := reopened.WriteLegacyTVMStorageRow(usdt, key, tcommon.Hash{31: 0x55}, nil); err != nil {
			t.Fatal(err)
		}
		reopened.FinalizeTransaction()
	}
	if gotHits := reopened.stateObjects[usdt].storageCacheHits; gotHits != hitsAfterHotWarm {
		t.Fatalf("same-tx SLOAD+SSTORE pricing reads inflated storageCacheHits: got %d, want %d", gotHits, hitsAfterHotWarm)
	}
	if _, err := reopened.Commit(); err != nil {
		t.Fatal(err)
	}

	obj := reopened.stateObjects[usdt]
	if obj.storageCacheTier != 0 {
		t.Fatalf("one-shot writes unexpectedly promoted tier to %d", obj.storageCacheTier)
	}
	if len(obj.legacyStorageRows) != activeHotHolders {
		t.Fatalf("post-commit legacyStorageRows len = %d, want exactly %d surviving hot holders", len(obj.legacyStorageRows), activeHotHolders)
	}
	for i := range activeHotHolders {
		row, ok := obj.legacyStorageRows[hotKeys[i]]
		if !ok || !row.exists {
			t.Fatalf("genuinely hot holder %d was evicted by one-shot cold writes", i)
		}
	}
}

func TestDemotedContractStorageSurvivesFourBlockIdleGapZeroColdReads(t *testing.T) {
	sdb := newTestStateDB(t)
	pool := testAddr(0x83)
	normalAcc := testAddr(0x84)
	filler := testAddr(0x85)

	sdb.CreateAccount(pool, corepb.AccountType_Contract)
	sdb.CreateAccount(normalAcc, corepb.AccountType_Normal)
	sdb.CreateAccount(filler, corepb.AccountType_Normal)

	const slotCount = 24
	slots := make([]tcommon.Hash, slotCount)
	keys := make([]tcommon.Hash, slotCount)
	for i := range slotCount {
		slots[i] = tcommon.Hash{31: byte(i + 1)}
		keys[i] = sdb.LegacyTVMStorageRowKey(pool, slots[i])
		if err := sdb.WriteLegacyTVMStorageRow(pool, keys[i], tcommon.Hash{30: 0xaa, 31: byte(i + 1)}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	live, err := New(tcommon.Hash{}, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	// Block 1: Single swap touches all 24 slots once (storageCacheHits == 0, slots <= 256).
	for i := range slotCount {
		val, _, _, _, exists, err := live.ReadLegacyTVMStorageRow(pool, slots[i], keys[i])
		if err != nil || !exists || val[31] != byte(i+1) {
			t.Fatalf("initial pool read %d = (%x, %v, %v)", i, val, exists, err)
		}
	}
	// Also touch normalAcc and stage a synthetic storage entry on it to verify
	// non-contract accounts still release storage on demotion.
	normObj := live.getStateObject(normalAcc)
	normObj.cacheStorageSlot(tcommon.Hash{1}, storageSlot{exists: true})
	if _, err := live.Commit(); err != nil {
		t.Fatal(err)
	}

	// Blocks 2..7: 6 blocks where pool and normalAcc are completely idle (> 4-block active window).
	for b := 0; b < 6; b++ {
		live.AddBalance(filler, 1)
		if _, err := live.Commit(); err != nil {
			t.Fatal(err)
		}
	}

	if _, active := live.stateObjects[pool]; active {
		t.Fatal("expected pool demoted out of active stateObjects after 6 idle blocks")
	}
	if live.demotedStorageContracts != 1 || live.demotedStorageSlots != slotCount {
		t.Fatalf("demoted tracking = (%d contracts, %d slots), want (1, %d)",
			live.demotedStorageContracts, live.demotedStorageSlots, slotCount)
	}
	if demotedNorm := live.cleanAccountCache[normalAcc]; demotedNorm != nil && demotedNorm.storage != nil {
		t.Fatal("Normal account unexpectedly retained storage on demotion")
	}

	// Verify promotion preserves cached rows so ReadLegacyTVMStorageRow serves
	// the cached pre-block values with 0 physical durable reads (verified via an
	// instrumented physical KV reader, plus a cold-slot control).
	countingReader := &countingAccountKVLatestReader{}
	promotedObj := live.getStateObject(pool)
	if promotedObj == nil {
		t.Fatal("failed to promote pool")
	}
	if live.demotedStorageContracts != 0 || live.demotedStorageSlots != 0 || promotedObj.demotedSlots != 0 {
		t.Fatalf("post-promotion demoted tracking = (%d contracts, %d slots, obj=%d), want all 0",
			live.demotedStorageContracts, live.demotedStorageSlots, promotedObj.demotedSlots)
	}
	if len(promotedObj.legacyStorageRows) != slotCount {
		t.Fatalf("promoted pool retained %d legacyStorageRows, want %d", len(promotedObj.legacyStorageRows), slotCount)
	}
	// Install instrumented latest reader directly without clearing caches so we
	// observe any durable KVLatest read triggered by ReadLegacyTVMStorageRow.
	prevReader := live.accountKVLatestReader
	live.accountKVLatestReader = countingReader
	live.FinalizeTransaction()
	hitsBefore := promotedObj.storageCacheHits
	readsBefore := countingReader.reads
	for i := range slotCount {
		val, _, _, _, exists, err := live.ReadLegacyTVMStorageRow(pool, slots[i], keys[i])
		if err != nil || !exists || val[31] != byte(i+1) {
			t.Fatalf("promoted pool read %d = (%x, %v, %v)", i, val, exists, err)
		}
	}
	if countingReader.reads != readsBefore {
		t.Fatalf("promoted pool incurred physical durable KV reads: %d -> %d", readsBefore, countingReader.reads)
	}
	// Control: an uncached slot MUST increment countingReader.reads by 1 on ReadLegacyTVMStorageRow.
	unseenSlot := tcommon.Hash{16: 0xee, 31: 0xfe}
	unseenKey := live.LegacyTVMStorageRowKey(pool, unseenSlot)
	readsBeforeUnseen := countingReader.reads
	if _, _, _, _, _, err := live.ReadLegacyTVMStorageRow(pool, unseenSlot, unseenKey); err != nil {
		t.Fatal(err)
	}
	if countingReader.reads != readsBeforeUnseen+1 {
		t.Fatalf("instrumented reader control failed: calls=%d, want %d", countingReader.reads, readsBeforeUnseen+1)
	}
	live.accountKVLatestReader = prevReader
	if promotedObj.storageCacheHits != hitsBefore+slotCount {
		t.Fatalf("storageCacheHits = %d, want %d", promotedObj.storageCacheHits, hitsBefore+slotCount)
	}

	// Verify SetShortLivedReadView on an already-warm StateDB immediately releases
	// retained demoted banks and tier tracking.
	for range 5 {
		live.rotateStateObjectWorkingSet()
	}
	if live.demotedStorageContracts == 0 {
		t.Fatal("expected pool re-demoted before SetShortLivedReadView check")
	}
	live.SetShortLivedReadView()
	if live.demotedStorageContracts != 0 || live.demotedStorageSlots != 0 ||
		len(live.cleanAccountCache) != 0 || len(live.cleanAccountCachePrev) != 0 ||
		len(live.promotedStorageObjects) != 0 {
		t.Fatalf("warm SetShortLivedReadView left retained caches: contracts=%d slots=%d clean=%d prev=%d promoted=%d",
			live.demotedStorageContracts, live.demotedStorageSlots,
			len(live.cleanAccountCache), len(live.cleanAccountCachePrev), len(live.promotedStorageObjects))
	}
}

func TestHotContractTier1Tier2PromotionAndDethronement(t *testing.T) {
	sdb := newTestStateDB(t)
	mega := testAddr(0x90)
	sdb.CreateAccount(mega, corepb.AccountType_Contract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}

	obj := sdb.getStateObject(mega)
	// Populate 10,000 hot rows and give mega Tier-1 eligibility (>= 128 hits).
	const tier1Load = 10_000
	for i := range tier1Load {
		var k tcommon.Hash
		binary.BigEndian.PutUint32(k[28:], uint32(i+1))
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true, hot: true})
	}
	obj.storageCacheHits = storageCacheTier1MinHits
	sdb.rotateStateObjectWorkingSet()

	if obj.storageCacheTier != 1 || sdb.promotedTier1Count != 1 {
		t.Fatalf("expected Tier-1 promotion, got tier=%d count=%d", obj.storageCacheTier, sdb.promotedTier1Count)
	}
	if len(obj.legacyStorageRows) != tier1Load {
		t.Fatalf("Tier-1 contract trimmed %d -> %d below tier1Cap=%d", tier1Load, len(obj.legacyStorageRows), storageCacheTier1Cap)
	}

	// Upgrade mega to Tier 2 (>= 1,024 hits) and load 40,000 hot rows.
	obj = sdb.getStateObject(mega)
	const tier2Load = 40_000
	for i := tier1Load; i < tier2Load; i++ {
		var k tcommon.Hash
		binary.BigEndian.PutUint32(k[28:], uint32(i+1))
		obj.cacheLegacyStorageRow(k, legacyPhysicalRow{value: k, exists: true, before32: true, hot: true})
	}
	obj.storageCacheHits = storageCacheTier2MinHits
	sdb.rotateStateObjectWorkingSet()

	if obj.storageCacheTier != 2 || sdb.promotedTier2Count != 1 || sdb.promotedTier1Count != 0 {
		t.Fatalf("expected Tier-1 -> Tier-2 upgrade, got tier=%d t1=%d t2=%d",
			obj.storageCacheTier, sdb.promotedTier1Count, sdb.promotedTier2Count)
	}
	if len(obj.legacyStorageRows) != tier2Load {
		t.Fatalf("Tier-2 contract trimmed %d -> %d below tier2Cap=%d", tier2Load, len(obj.legacyStorageRows), storageCacheTier2Cap)
	}

	// Fill remaining Tier-2 slots (total 4), then verify a 5th challenger with >2x hits dethrones the weakest incumbent.
	for idx := 1; idx < storageCacheTier2MaxContracts; idx++ {
		cAddr := testAddr(byte(0x90 + idx))
		sdb.CreateAccount(cAddr, corepb.AccountType_Contract)
		if _, err := sdb.Commit(); err != nil {
			t.Fatal(err)
		}
		cObj := sdb.getStateObject(cAddr)
		cObj.cacheLegacyStorageRow(tcommon.Hash{31: 1}, legacyPhysicalRow{exists: true, before32: true, hot: true})
		cObj.storageCacheHits = storageCacheTier2MinHits + uint32(idx*100)
		sdb.rotateStateObjectWorkingSet()
	}
	if sdb.promotedTier2Count != storageCacheTier2MaxContracts {
		t.Fatalf("promotedTier2Count = %d, want %d", sdb.promotedTier2Count, storageCacheTier2MaxContracts)
	}

	challengerAddr := testAddr(0x9f)
	sdb.CreateAccount(challengerAddr, corepb.AccountType_Contract)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	challenger := sdb.getStateObject(challengerAddr)
	challenger.cacheLegacyStorageRow(tcommon.Hash{31: 7}, legacyPhysicalRow{exists: true, before32: true, hot: true})
	challenger.storageCacheHits = storageCacheTier2MinHits * 4
	// Touch all existing Tier-2 contracts so mega (with 1,024 hits) is active and weakest.
	for idx := 0; idx < storageCacheTier2MaxContracts; idx++ {
		_ = sdb.getStateObject(testAddr(byte(0x90 + idx)))
	}
	sdb.rotateStateObjectWorkingSet()

	if challenger.storageCacheTier != 2 {
		t.Fatalf("challenger failed to dethrone weakest Tier-2 incumbent: tier=%d", challenger.storageCacheTier)
	}
	if obj.storageCacheTier != 1 {
		t.Fatalf("dethroned weakest Tier-2 incumbent tier = %d, want step-down to Tier 1", obj.storageCacheTier)
	}
	if len(obj.legacyStorageRows) > storageCacheTier1Keep {
		t.Fatalf("stepped-down Tier-1 incumbent retained %d slots > keepCap %d", len(obj.legacyStorageRows), storageCacheTier1Keep)
	}
}

func assertDemotedStorageAccountingExact(t *testing.T, sdb *StateDB) {
	t.Helper()
	wantSlots := 0
	wantContracts := 0
	seen := make(map[*stateObject]struct{})
	for addr, obj := range sdb.cleanAccountCache {
		if obj == nil {
			continue
		}
		seen[obj] = struct{}{}
		slots := len(obj.legacyStorageRows) + len(obj.storage)
		if int(obj.demotedSlots) != slots {
			t.Fatalf("cleanAccountCache[%x] demotedSlots=%d != actual=%d", addr, obj.demotedSlots, slots)
		}
		if slots > 0 {
			wantSlots += slots
			wantContracts++
		}
	}
	for addr, obj := range sdb.cleanAccountCachePrev {
		if obj == nil {
			continue
		}
		if _, dup := seen[obj]; dup {
			t.Fatalf("duplicate *stateObject %x in cleanAccountCache and cleanAccountCachePrev", addr)
		}
		slots := len(obj.legacyStorageRows) + len(obj.storage)
		if int(obj.demotedSlots) != slots {
			t.Fatalf("cleanAccountCachePrev[%x] demotedSlots=%d != actual=%d", addr, obj.demotedSlots, slots)
		}
		if slots > 0 {
			wantSlots += slots
			wantContracts++
		}
	}
	if sdb.demotedStorageSlots != wantSlots || sdb.demotedStorageContracts != wantContracts {
		t.Fatalf("demoted accounting drift: got (%d contracts, %d slots), want (%d contracts, %d slots)",
			sdb.demotedStorageContracts, sdb.demotedStorageSlots, wantContracts, wantSlots)
	}

	t1, t2, activePromotedSlots := 0, 0, 0
	for addr, obj := range sdb.promotedStorageObjects {
		if obj == nil || !sdb.isTrackedStorageObject(addr, obj) {
			t.Fatalf("stale promotedStorageObjects[%x] = %v", addr, obj)
		}
		switch obj.storageCacheTier {
		case 1:
			t1++
		case 2:
			t2++
		default:
			t.Fatalf("promotedStorageObjects[%x] has invalid tier=%d", addr, obj.storageCacheTier)
		}
		if sdb.stateObjects[addr] == obj && !obj.deleted {
			activePromotedSlots += len(obj.legacyStorageRows) + len(obj.storage)
		}
	}
	if sdb.promotedTier1Count != t1 || sdb.promotedTier2Count != t2 {
		t.Fatalf("promoted tier count drift: got (t1=%d, t2=%d), want (t1=%d, t2=%d)",
			sdb.promotedTier1Count, sdb.promotedTier2Count, t1, t2)
	}
	if activePromotedSlots+sdb.demotedStorageSlots > maxTotalCachedStorageSlots {
		t.Fatalf("global storage cache budget exceeded: activePromoted=%d + demoted=%d > %d",
			activePromotedSlots, sdb.demotedStorageSlots, maxTotalCachedStorageSlots)
	}
}

func TestCachedStorageBudgetInvariantsRandomized(t *testing.T) {
	sdb := newTestStateDB(t)
	rng := rand.New(rand.NewSource(20261228))

	const numContracts = 96
	contracts := make([]tcommon.Address, numContracts)
	for i := range contracts {
		var a tcommon.Address
		a[0] = 0x41
		binary.BigEndian.PutUint32(a[17:], uint32(0x1000+i))
		contracts[i] = a
		sdb.CreateAccount(a, corepb.AccountType_Contract)
		sdb.AddBalance(a, 1_000)
	}
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}
	assertDemotedStorageAccountingExact(t, sdb)

	for block := 0; block < 160; block++ {
		txCount := 1 + rng.Intn(8)
		for tx := 0; tx < txCount; tx++ {
			snap := sdb.Snapshot()
			c := contracts[rng.Intn(numContracts)]
			if sdb.GetAccount(c) == nil {
				sdb.CreateAccount(c, corepb.AccountType_Contract)
			}
			op := rng.Intn(100)
			switch {
			case op < 55:
				// Legacy TVM physical read + write.
				var slot, val tcommon.Hash
				slot[31] = byte(rng.Intn(64))
				key := sdb.LegacyTVMStorageRowKey(c, slot)
				_, _, _, _, _, err := sdb.ReadLegacyTVMStorageRow(c, slot, key)
				if err != nil {
					t.Fatal(err)
				}
				if rng.Intn(2) == 0 {
					binary.BigEndian.PutUint32(val[28:], rng.Uint32())
					if err := sdb.WriteLegacyTVMStorageRow(c, key, val, nil); err != nil {
						t.Fatal(err)
					}
				}
			case op < 80:
				// Logical GetStateWithExist / SetState.
				var slot, val tcommon.Hash
				slot[30] = 1
				slot[31] = byte(rng.Intn(64))
				_, _ = sdb.GetStateWithExist(c, slot)
				if rng.Intn(2) == 0 {
					binary.BigEndian.PutUint32(val[28:], rng.Uint32())
					sdb.SetState(c, slot, val)
				}
			case op < 88:
				if err := sdb.ResetAccountKV(c); err != nil {
					t.Fatal(err)
				}
			case op < 94:
				sdb.DeleteAccount(c)
			default:
				sdb.LoadAccount(types.NewAccount(c, corepb.AccountType_Contract))
			}

			if rng.Intn(5) == 0 {
				sdb.RevertToSnapshot(snap)
			}
			sdb.FinalizeTransaction()
		}

		// Periodically exercise hot->warm bank rotation and CopyBlockExecutionBase.
		if block%25 == 24 && len(sdb.cleanAccountCache) > 0 {
			evicted := sdb.cleanAccountCachePrev
			sdb.cleanAccountCachePrev = sdb.cleanAccountCache
			if evicted != nil {
				sdb.releaseStateObjectMap(evicted)
				sdb.cleanAccountCache = evicted
			} else {
				sdb.cleanAccountCache = make(map[tcommon.Address]*stateObject, 16)
			}
		}
		if block%40 == 39 {
			if cp, err := sdb.CopyBlockExecutionBase(); err != nil {
				t.Fatal(err)
			} else if cp.demotedStorageSlots != 0 || len(cp.promotedStorageObjects) != 0 {
				t.Fatal("CopyBlockExecutionBase leaked promoted/demoted cache state")
			}
		}

		root, err = sdb.Commit()
		if err != nil {
			t.Fatalf("block %d Commit: %v", block, err)
		}
		assertDemotedStorageAccountingExact(t, sdb)
	}

	// Verify 100% state parity against a fresh uncached StateDB opened from disk.
	fresh, err := New(root, sdb.db)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range contracts {
		gotExists := sdb.GetAccount(c) != nil
		wantExists := fresh.GetAccount(c) != nil
		if gotExists != wantExists {
			t.Fatalf("contract %x existence mismatch: live=%v fresh=%v", c, gotExists, wantExists)
		}
		if !gotExists {
			continue
		}
		for sIdx := 0; sIdx < 64; sIdx++ {
			slot := tcommon.Hash{31: byte(sIdx)}
			key := sdb.LegacyTVMStorageRowKey(c, slot)
			vLive, _, _, _, exLive, err1 := sdb.ReadLegacyTVMStorageRow(c, slot, key)
			vFresh, _, _, _, exFresh, err2 := fresh.ReadLegacyTVMStorageRow(c, slot, key)
			if err1 != nil || err2 != nil || exLive != exFresh || vLive != vFresh {
				t.Fatalf("contract %x legacy slot %d mismatch: live=(%x,%v,%v) fresh=(%x,%v,%v)",
					c, sIdx, vLive, exLive, err1, vFresh, exFresh, err2)
			}
			lSlot := tcommon.Hash{30: 1, 31: byte(sIdx)}
			lvLive, lexLive := sdb.GetStateWithExist(c, lSlot)
			lvFresh, lexFresh := fresh.GetStateWithExist(c, lSlot)
			if lexLive != lexFresh || lvLive != lvFresh {
				t.Fatalf("contract %x logical slot %d mismatch: live=(%x,%v) fresh=(%x,%v)",
					c, sIdx, lvLive, lexLive, lvFresh, lexFresh)
			}
		}
	}
}

func TestDemotedStorageQueueChurnPoolReuseSparseTrimAndConcurrentPool(t *testing.T) {
	sdb := newTestStateDB(t)
	addrA := testAddr(0xb1)
	addrB := testAddr(0xb2)
	addrC := testAddr(0xb3)
	sdb.CreateAccount(addrA, corepb.AccountType_Contract)
	sdb.CreateAccount(addrB, corepb.AccountType_Contract)
	sdb.CreateAccount(addrC, corepb.AccountType_Contract)
	root, err := sdb.Commit()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Demote B continuously while churning A (demote -> promote -> re-demote)
	// 2,200 times across the 2,048 compaction threshold: must never double-count
	// A or prematurely evict A's retained slots!
	objB := sdb.getStateObject(addrB)
	objB.cacheLegacyStorageRow(tcommon.Hash{31: 1}, legacyPhysicalRow{exists: true, before32: true})
	objA := sdb.getStateObject(addrA)
	objA.cacheLegacyStorageRow(tcommon.Hash{31: 2}, legacyPhysicalRow{exists: true, before32: true})
	for range 5 {
		sdb.rotateStateObjectWorkingSet()
	}
	assertDemotedStorageAccountingExact(t, sdb)
	if sdb.demotedStorageContracts != 2 || sdb.demotedStorageSlots != 2 {
		t.Fatalf("initial demoted = (%d, %d), want (2, 2)", sdb.demotedStorageContracts, sdb.demotedStorageSlots)
	}
	for cycle := 0; cycle < 2200; cycle++ {
		promotedA := sdb.getStateObject(addrA)
		if promotedA == nil || len(promotedA.legacyStorageRows) != 1 {
			t.Fatalf("cycle %d: A lost retained storage during churn", cycle)
		}
		for range 5 {
			sdb.rotateStateObjectWorkingSet()
		}
		if cycle%500 == 499 {
			assertDemotedStorageAccountingExact(t, sdb)
		}
	}
	sdb.compactCleanStorageQueue()
	assertDemotedStorageAccountingExact(t, sdb)
	if sdb.demotedStorageContracts != 2 || sdb.demotedStorageSlots != 2 || len(sdb.cleanStorageQueue) != 2 {
		t.Fatalf("post-churn queue/counters = (contracts=%d slots=%d qlen=%d), want (2, 2, 2)",
			sdb.demotedStorageContracts, sdb.demotedStorageSlots, len(sdb.cleanStorageQueue))
	}

	// 2. Evict A back to Database.stateObjectPool, allocate C (reusing pooled
	// wrappers), demote C with 27 slots + 1 non-32B row + sparse 4,097->27 trim,
	// and verify compaction neither touches C via stale A entry nor retains
	// pointer-bearing non-32B rows or oversized highWater!
	sdb.evictCleanAccount(addrA)
	objC := sdb.getStateObject(addrC)
	for i := 0; i <= maxStateObjectCachedStorageSlots; i++ {
		var k tcommon.Hash
		binary.BigEndian.PutUint32(k[28:], uint32(i+1))
		objC.cacheLegacyStorageRow(k, legacyPhysicalRow{exists: true, before32: true, hot: i < 27})
	}
	objC.cacheLegacyStorageRowNon32(tcommon.Hash{16: 0xdd, 31: 1}, tcommon.Hash{31: 9}, []byte{9}, true)
	for range 5 {
		sdb.rotateStateObjectWorkingSet()
	}
	demotedC := sdb.cleanCachedObject(addrC)
	if demotedC == nil {
		t.Fatal("expected addrC in cleanAccountCache")
	}
	if demotedC.legacyStorageNon32 != nil {
		t.Fatal("demoted contract retained pointer-bearing legacyStorageNon32")
	}
	if len(demotedC.legacyStorageRows) != 27 || demotedC.legacyStorageRowsHighWater > 28 {
		t.Fatalf("demoted sparse map not compacted: len=%d highWater=%d, want len=27 highWater<=28",
			len(demotedC.legacyStorageRows), demotedC.legacyStorageRowsHighWater)
	}
	sdb.compactCleanStorageQueue()
	assertDemotedStorageAccountingExact(t, sdb)
	if demotedC.demotedSlots != 27 {
		t.Fatalf("stale recycled queue entry corrupted C demotedSlots=%d, want 27", demotedC.demotedSlots)
	}

	// 3. Concurrent multi-StateDB shared Database.stateObjectPool stress under -race.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			view, err := New(root, sdb.db)
			if err != nil {
				t.Errorf("worker %d New: %v", worker, err)
				return
			}
			for step := 0; step < 80; step++ {
				a := addrA
				if step%2 == 1 {
					a = addrC
				}
				o := view.getStateObject(a)
				o.cacheLegacyStorageRow(tcommon.Hash{31: byte(step + 1)}, legacyPhysicalRow{exists: true, before32: true})
				for range 5 {
					view.rotateStateObjectWorkingSet()
				}
				if step%3 == 0 {
					view.evictCleanAccount(a)
				}
			}
			view.clearCleanAccountCache()
		}(g)
	}
	wg.Wait()
}

func BenchmarkReadLegacyTVMStorageRowHotHit(b *testing.B) {
	sdb, err := New(tcommon.Hash{}, NewDatabase(ethrawdb.NewMemoryDatabase()))
	if err != nil {
		b.Fatal(err)
	}
	addr := testAddr(0xa1)
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	slotPos := tcommon.Hash{31: 1}
	slotNeg := tcommon.Hash{31: 2}
	keyPos := sdb.LegacyTVMStorageRowKey(addr, slotPos)
	keyNeg := sdb.LegacyTVMStorageRowKey(addr, slotNeg)
	if err := sdb.WriteLegacyTVMStorageRow(addr, keyPos, tcommon.Hash{31: 0x42}, nil); err != nil {
		b.Fatal(err)
	}
	if _, err := sdb.Commit(); err != nil {
		b.Fatal(err)
	}
	// Prime both positive and negative rows into noscan legacyStorageRows.
	if _, _, _, _, _, err := sdb.ReadLegacyTVMStorageRow(addr, slotPos, keyPos); err != nil {
		b.Fatal(err)
	}
	if _, _, _, _, _, err := sdb.ReadLegacyTVMStorageRow(addr, slotNeg, keyNeg); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i&1 == 0 {
			val, _, _, _, exists, _ := sdb.ReadLegacyTVMStorageRow(addr, slotPos, keyPos)
			if !exists || val[31] != 0x42 {
				b.Fatal("unexpected positive miss")
			}
		} else {
			_, _, _, _, exists, _ := sdb.ReadLegacyTVMStorageRow(addr, slotNeg, keyNeg)
			if exists {
				b.Fatal("unexpected negative hit")
			}
		}
	}
}
