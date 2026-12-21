package state

import (
	"reflect"
	"runtime"
	"sync"
	"testing"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestNewStateObjectDefaultsKVFields(t *testing.T) {
	var addr tcommon.Address
	addr[0] = tcommon.AddressPrefixMainnet
	obj := newStateObject(addr, types.NewAccount(addr, corepb.AccountType_Normal))
	if obj.accountKVRoot != EmptyKVRoot {
		t.Fatalf("accountKVRoot = %x, want EmptyKVRoot", obj.accountKVRoot)
	}
	if obj.accountKVGeneration != 0 {
		t.Fatalf("accountKVGeneration = %d, want 0", obj.accountKVGeneration)
	}
	if obj.storage != nil || obj.dirtyStorage != nil || obj.kvDirty != nil {
		t.Fatal("new state object eagerly allocated storage maps")
	}
	obj.stageKV(kvdomains.ContractMetadata, []byte("key"), []byte("value"))
	if obj.kvDirty == nil || len(obj.kvDirty) != 1 {
		t.Fatal("first account KV write did not initialize the dirty map")
	}
}

func TestNewEmptyStateObjectDefaultsKVFields(t *testing.T) {
	var addr tcommon.Address
	addr[0] = tcommon.AddressPrefixMainnet
	obj := newEmptyStateObject(addr)
	if obj.accountKVRoot != EmptyKVRoot {
		t.Fatalf("accountKVRoot = %x, want EmptyKVRoot", obj.accountKVRoot)
	}
	if obj.accountKVGeneration != 0 {
		t.Fatalf("accountKVGeneration = %d, want 0", obj.accountKVGeneration)
	}
	if obj.storage != nil || obj.dirtyStorage != nil || obj.kvDirty != nil {
		t.Fatal("new empty state object eagerly allocated storage maps")
	}
}

func TestStateObjectReleaseKVDirtyClearsLifecycleState(t *testing.T) {
	obj := new(stateObject)
	obj.stageKV(kvdomains.ContractMetadata, []byte("old"), []byte("value"))
	if obj.kvDirtyHighWater != 1 {
		t.Fatalf("high water = %d, want 1", obj.kvDirtyHighWater)
	}
	obj.releaseKVDirty()
	if obj.kvDirty != nil || obj.kvDirtyHighWater != 0 {
		t.Fatalf("released dirty state = (%v,%d), want (nil,0)", obj.kvDirty, obj.kvDirtyHighWater)
	}

	obj.stageKV(kvdomains.ContractMetadata, []byte("new"), []byte("next"))
	if len(obj.kvDirty) != 1 {
		t.Fatalf("reused dirty map length = %d, want 1", len(obj.kvDirty))
	}
	if _, stale := lookupKVEntry(obj.kvDirty, kvdomains.ContractMetadata, []byte("old")); stale {
		t.Fatal("reused dirty map retained an entry from its previous lifecycle")
	}
	obj.releaseKVDirty()
}

func TestStateObjectReleaseDirtyStorageClearsLifecycleState(t *testing.T) {
	obj := new(stateObject)
	var oldKey, newKey tcommon.Hash
	oldKey[31] = 1
	newKey[31] = 2
	obj.recordDirtyStorageOrigin(oldKey, storageOrigin{exists: true, loaded: true})
	if obj.dirtyStorageHighWater != 1 {
		t.Fatalf("high water = %d, want 1", obj.dirtyStorageHighWater)
	}
	obj.releaseDirtyStorage()
	if obj.dirtyStorage != nil || obj.dirtyStorageHighWater != 0 {
		t.Fatalf("released dirty storage = (%v,%d), want (nil,0)", obj.dirtyStorage, obj.dirtyStorageHighWater)
	}

	obj.recordDirtyStorageOrigin(newKey, storageOrigin{loaded: true})
	if len(obj.dirtyStorage) != 1 {
		t.Fatalf("reused dirty storage length = %d, want 1", len(obj.dirtyStorage))
	}
	if _, stale := obj.dirtyStorage[oldKey]; stale {
		t.Fatal("reused dirty storage retained an entry from its previous lifecycle")
	}
	obj.releaseDirtyStorage()
}

func TestStateObjectReleaseStorageClearsLifecycleState(t *testing.T) {
	obj := new(stateObject)
	var oldKey, newKey tcommon.Hash
	oldKey[31] = 3
	newKey[31] = 4
	obj.cacheStorageSlot(oldKey, storageSlot{exists: true})
	if obj.storageHighWater != 1 {
		t.Fatalf("high water = %d, want 1", obj.storageHighWater)
	}
	obj.releaseStorage()
	if obj.storage != nil || obj.storageHighWater != 0 {
		t.Fatalf("released storage = (%v,%d), want (nil,0)", obj.storage, obj.storageHighWater)
	}

	obj.cacheStorageSlot(newKey, storageSlot{value: tcommon.Hash{1}, exists: true})
	if len(obj.storage) != 1 {
		t.Fatalf("reused storage length = %d, want 1", len(obj.storage))
	}
	if _, stale := obj.storage[oldKey]; stale {
		t.Fatal("reused storage retained an entry from its previous lifecycle")
	}
	obj.releaseStorage()
}

func TestStateObjectPoolClearsLifecycleState(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{0x41, 0x7a})
	obj := newStateObject(addr, types.NewAccount(addr, corepb.AccountType_Contract))
	obj.cacheTouched = true
	obj.dirty = true
	obj.accountDirty = true
	obj.created = true
	obj.code = []byte{1, 2, 3}
	obj.codeDirty = true
	obj.cacheStorageSlot(tcommon.Hash{1}, storageSlot{exists: true})
	obj.recordDirtyStorageOrigin(tcommon.Hash{2}, storageOrigin{loaded: true})
	obj.stageKV(kvdomains.ContractMetadata, []byte("key"), []byte("value"))

	releaseStateObject(obj)
	if !reflect.DeepEqual(*obj, stateObject{}) {
		t.Fatal("pooled state object retained lifecycle state")
	}

	reused := acquireStateObject()
	if !reflect.DeepEqual(*reused, stateObject{}) {
		t.Fatal("acquired state object was not zeroed")
	}
	releaseStateObject(reused)
}

func TestStateObjectPoolPreservesEscapedWrapper(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{0x41, 0x7b})
	account := types.NewAccount(addr, corepb.AccountType_Normal)
	obj := newStateObject(addr, account)
	obj.wrapperEscaped = true
	obj.cacheStorageSlot(tcommon.Hash{1}, storageSlot{exists: true})

	releaseStateObject(obj)
	if obj.address != addr || obj.account != account || !obj.wrapperEscaped {
		t.Fatal("release changed a wrapper previously returned to a caller")
	}
	if obj.storage != nil || obj.storageHighWater != 0 {
		t.Fatal("escaped wrapper retained its private storage cache")
	}
}

func TestDatabaseStateObjectPoolSpansStateDBAndGC(t *testing.T) {
	shared := new(Database)
	db := &StateDB{db: shared}
	addr := tcommon.BytesToAddress([]byte{0x41, 0x7d})
	obj := db.newStateObject(addr, types.NewAccount(addr, corepb.AccountType_Normal))
	db.releaseStateObject(obj)
	if len(shared.stateObjectPool) != 1 {
		t.Fatalf("shared pool length = %d, want 1", len(shared.stateObjectPool))
	}

	runtime.GC()
	nextDB := &StateDB{db: shared}
	reused := nextDB.newStateObject(tcommon.BytesToAddress([]byte{0x41, 0x7e}), nil)
	if reused != obj {
		t.Fatal("Database pool lost its wrapper across StateDB/GC boundary")
	}
	if reused.address == addr || reused.account != nil || reused.accountKVRoot != EmptyKVRoot {
		t.Fatal("Database pool leaked fields from the previous address")
	}
	nextDB.releaseStateObject(reused)
}

func TestDatabaseStateObjectPoolIsBounded(t *testing.T) {
	shared := new(Database)
	db := &StateDB{db: shared}
	for range maxDatabaseStateObjectPool + 1 {
		db.releaseStateObject(new(stateObject))
	}
	if len(shared.stateObjectPool) != maxDatabaseStateObjectPool {
		t.Fatalf("shared pool length = %d, want %d", len(shared.stateObjectPool), maxDatabaseStateObjectPool)
	}
}

func TestDatabaseStateObjectPoolConcurrent(t *testing.T) {
	shared := new(Database)
	const workers = 8
	const cycles = 1000
	var wg sync.WaitGroup
	wg.Add(workers)
	for worker := range workers {
		go func() {
			defer wg.Done()
			db := &StateDB{db: shared}
			addr := tcommon.BytesToAddress([]byte{0x41, byte(worker)})
			for range cycles {
				obj := db.newStateObject(addr, nil)
				if obj.address != addr {
					t.Errorf("worker %d acquired address %x, want %x", worker, obj.address, addr)
					return
				}
				db.releaseStateObject(obj)
			}
		}()
	}
	wg.Wait()
	if len(shared.stateObjectPool) > maxDatabaseStateObjectPool {
		t.Fatalf("shared pool exceeded bound: %d", len(shared.stateObjectPool))
	}
}

var stateObjectBenchmarkSink *stateObject

func BenchmarkStateObjectWrapperLifecycle(b *testing.B) {
	addr := tcommon.BytesToAddress([]byte{0x41, 0x7c})
	account := types.NewAccount(addr, corepb.AccountType_Normal)
	b.Run("fresh", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			obj := &stateObject{address: addr, account: account, accountKVRoot: EmptyKVRoot}
			stateObjectBenchmarkSink = obj
		}
	})
	b.Run("pooled", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			obj := newStateObject(addr, account)
			stateObjectBenchmarkSink = obj
			releaseStateObject(obj)
		}
	})
	b.Run("database_pool", func(b *testing.B) {
		db := &StateDB{db: new(Database)}
		b.ReportAllocs()
		for b.Loop() {
			obj := db.newStateObject(addr, account)
			stateObjectBenchmarkSink = obj
			db.releaseStateObject(obj)
		}
	})
	stateObjectBenchmarkSink = nil
}

func BenchmarkStateObjectStorageLifecycle(b *testing.B) {
	const slots = 64
	var keys [slots]tcommon.Hash
	for i := range keys {
		keys[i][30] = byte(i >> 8)
		keys[i][31] = byte(i)
	}
	b.Run("fresh", func(b *testing.B) {
		obj := new(stateObject)
		b.ReportAllocs()
		for b.Loop() {
			obj.storage = make(map[tcommon.Hash]storageSlot)
			for _, key := range keys {
				obj.storage[key] = storageSlot{exists: true}
			}
			obj.storage = nil
		}
	})
	b.Run("pooled", func(b *testing.B) {
		obj := new(stateObject)
		b.ReportAllocs()
		for b.Loop() {
			for _, key := range keys {
				obj.cacheStorageSlot(key, storageSlot{exists: true})
			}
			obj.releaseStorage()
		}
	})
}

func BenchmarkStateObjectDirtyStorageLifecycle(b *testing.B) {
	const slots = 64
	var keys [slots]tcommon.Hash
	for i := range keys {
		keys[i][30] = byte(i >> 8)
		keys[i][31] = byte(i)
	}
	b.Run("fresh", func(b *testing.B) {
		obj := new(stateObject)
		b.ReportAllocs()
		for b.Loop() {
			obj.dirtyStorage = make(map[tcommon.Hash]storageOrigin)
			for _, key := range keys {
				obj.dirtyStorage[key] = storageOrigin{loaded: true}
			}
			obj.dirtyStorage = nil
		}
	})
	b.Run("pooled", func(b *testing.B) {
		obj := new(stateObject)
		b.ReportAllocs()
		for b.Loop() {
			for _, key := range keys {
				obj.recordDirtyStorageOrigin(key, storageOrigin{loaded: true})
			}
			obj.releaseDirtyStorage()
		}
	})
}

func TestStateDBCopyPreservesLazyStateMaps(t *testing.T) {
	addr := tcommon.BytesToAddress([]byte{3})
	original := newStateObject(addr, types.NewAccount(addr, corepb.AccountType_Normal))
	sdb := &StateDB{
		stateObjects: map[tcommon.Address]*stateObject{addr: original},
	}

	copyState, err := sdb.Copy()
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	copied := copyState.stateObjects[addr]
	if copied == nil {
		t.Fatal("copied state object missing")
	}
	if copied.storage != nil || copied.dirtyStorage != nil || copied.kvDirty != nil {
		t.Fatal("Copy eagerly allocated empty state maps")
	}
}

func TestStateObjectKVDirtyPoolIsolatesSystemAndOversizedMaps(t *testing.T) {
	// Drain both pools so pointer identity checks observe only this test's maps.
	for kvDirtyMapPool.Get() != nil {
	}
	for largeKVDirtyMapPool.Get() != nil {
	}

	sysObj := &stateObject{address: tcommon.SystemAccountAddress}
	for i := range 32 {
		sysObj.stageKV(kvdomains.SystemDelegation, []byte{byte(i), byte(i >> 8)}, []byte{1})
	}
	sysPtr := reflect.ValueOf(sysObj.kvDirty).Pointer()
	sysObj.releaseKVDirty()

	normalAddr := tcommon.Address{0x41, 0x99}
	normalObj := &stateObject{address: normalAddr}
	normalObj.stageKV(kvdomains.AccountResourceAux, []byte{0}, []byte{1})
	if reflect.ValueOf(normalObj.kvDirty).Pointer() == sysPtr {
		t.Fatal("normal account inherited SystemAccountAddress's large kvDirty map")
	}
	normalObj.releaseKVDirty()

	// Oversized normal-account map (> maxPooledKVDirtyEntries) must not pollute kvDirtyMapPool.
	bigNormal := &stateObject{address: normalAddr}
	for i := range maxPooledKVDirtyEntries + 4 {
		bigNormal.stageKV(kvdomains.AccountResourceAux, []byte{byte(i)}, []byte{1})
	}
	bigNormalPtr := reflect.ValueOf(bigNormal.kvDirty).Pointer()
	bigNormal.releaseKVDirty()

	for kvDirtyMapPool.Get() != nil {
		// Check directly via ensureKVDirty below.
	}
	bigNormal.stageKV(kvdomains.AccountResourceAux, []byte{0}, []byte{1})
	for i := 1; i <= maxPooledKVDirtyEntries+4; i++ {
		bigNormal.stageKV(kvdomains.AccountResourceAux, []byte{byte(i)}, []byte{1})
	}
	bigNormalPtr = reflect.ValueOf(bigNormal.kvDirty).Pointer()
	bigNormal.releaseKVDirty()

	nextNormal := &stateObject{address: normalAddr}
	nextNormal.stageKV(kvdomains.AccountResourceAux, []byte{0}, []byte{1})
	if reflect.ValueOf(nextNormal.kvDirty).Pointer() == bigNormalPtr {
		t.Fatal("oversized normal kvDirty map polluted kvDirtyMapPool")
	}
	nextNormal.releaseKVDirty()
}
