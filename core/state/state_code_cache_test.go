package state

import (
	"bytes"
	"errors"
	"runtime"
	"sync"
	"testing"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func cacheTestCode(seed byte, size int) ([]byte, tcommon.Hash) {
	code := bytes.Repeat([]byte{seed}, size)
	return code, tcommon.Keccak256(code)
}

func TestStateCodeCacheHitReturnsOwnedBytes(t *testing.T) {
	cache := newStateCodeCache(4096)
	t.Cleanup(cache.close)
	code, hash := cacheTestCode(0x41, 256)
	if !cache.admit(hash, code) {
		t.Fatal("valid code was not admitted")
	}

	first, ok := cache.get(hash)
	if !ok || !bytes.Equal(first, code) {
		t.Fatalf("first hit = %x/%v, want %x/true", first, ok, code)
	}
	first[0] ^= 0xff
	second, ok := cache.get(hash)
	if !ok || !bytes.Equal(second, code) {
		t.Fatal("caller mutation poisoned the cached canonical bytes")
	}
	if &first[0] == &second[0] {
		t.Fatal("cache returned a mutable slice shared by callers")
	}
}

func TestStateCodeCacheBoundedLRUEviction(t *testing.T) {
	codeA, hashA := cacheTestCode(0x01, 128)
	codeB, hashB := cacheTestCode(0x02, 128)
	codeC, hashC := cacheTestCode(0x03, 128)
	entryCharge := int64(len(codeA)) + codeCacheEntryOverhead
	cache := newStateCodeCache(int(2 * entryCharge))
	t.Cleanup(cache.close)

	cache.admit(hashA, codeA)
	cache.admit(hashB, codeB)
	if _, ok := cache.get(hashA); !ok { // A becomes MRU; B is the victim.
		t.Fatal("expected A hit before eviction")
	}
	cache.admit(hashC, codeC)

	cache.mu.Lock()
	bytesUsed, entries := cache.bytes, cache.entryCountLocked()
	hasA := cache.hasEntryLocked(hashA)
	hasB := cache.hasEntryLocked(hashB)
	hasC := cache.hasEntryLocked(hashC)
	cache.mu.Unlock()
	if bytesUsed > cache.maxBytes || entries != 2 {
		t.Fatalf("cache bounds = %d bytes/%d entries, max %d", bytesUsed, entries, cache.maxBytes)
	}
	if !hasA || hasB || !hasC {
		t.Fatalf("LRU contents A/B/C = %v/%v/%v, want true/false/true", hasA, hasB, hasC)
	}
}

func TestStateCodeCacheDoesNotCacheMissOrHashMismatch(t *testing.T) {
	cache := newStateCodeCache(4096)
	t.Cleanup(cache.close)
	code, hash := cacheTestCode(0x51, 64)
	if _, ok := cache.get(hash); ok {
		t.Fatal("unexpected hit for an unadmitted hash")
	}
	if cache.admit(hash, append([]byte(nil), code[:len(code)-1]...)) {
		t.Fatal("hash-mismatched code was admitted")
	}
	if _, ok := cache.get(hash); ok {
		t.Fatal("miss or rejected value created a cache entry")
	}
}

func TestStateCodeCacheConcurrentAccess(t *testing.T) {
	cache := newStateCodeCache(1 << 20)
	t.Cleanup(cache.close)
	const workers = 24
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		worker := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 250; i++ {
				code, hash := cacheTestCode(byte(worker+i), 96+(i%31))
				cache.admit(hash, code)
				if got, ok := cache.get(hash); ok && !bytes.Equal(got, code) {
					t.Errorf("concurrent hit returned wrong code for %x", hash)
					return
				}
			}
		}()
	}
	wg.Wait()
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.bytes > cache.maxBytes {
		t.Fatalf("concurrent cache bytes=%d exceed max=%d", cache.bytes, cache.maxBytes)
	}
}

func TestStateCodeCacheIsolatedPerDatabase(t *testing.T) {
	code, hash := cacheTestCode(0x61, 128)
	diskA := ethrawdb.NewMemoryDatabase()
	diskB := ethrawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateCode(diskA, hash, code); err != nil {
		t.Fatal(err)
	}
	dbA := NewDatabaseWithConfig(diskA, DatabaseConfig{CodeCacheSizeBytes: 4096})
	dbB := NewDatabaseWithConfig(diskB, DatabaseConfig{CodeCacheSizeBytes: 4096})
	t.Cleanup(func() { _ = dbA.Close() })
	t.Cleanup(func() { _ = dbB.Close() })
	sdbA := &StateDB{db: dbA, codeStore: newRawDBStateCodeStore(diskA)}
	sdbB := &StateDB{db: dbB, codeStore: newRawDBStateCodeStore(diskB)}

	if got := sdbA.readStateCode(hash); !bytes.Equal(got, code) {
		t.Fatal("source database did not read and admit its code")
	}
	if got := sdbB.readStateCode(hash); got != nil {
		t.Fatal("code cache entry leaked into a different Database")
	}
}

func TestStateCodeCacheDatabaseCloseReleasesEntries(t *testing.T) {
	code, hash := cacheTestCode(0x62, 128)
	db := NewDatabaseWithConfig(ethrawdb.NewMemoryDatabase(), DatabaseConfig{CodeCacheSizeBytes: 4096})
	cache := db.codeCache
	cache.admit(hash, code)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	cache.mu.Lock()
	closed, bytesUsed, entries := cache.closed, cache.bytes, cache.entryCountLocked()
	cache.mu.Unlock()
	if !closed || bytesUsed != 0 || entries != 0 {
		t.Fatalf("closed cache state = closed %v, bytes %d, entries %d", closed, bytesUsed, entries)
	}
	if got, ok := cache.get(hash); ok || got != nil {
		t.Fatal("closed Database retained a readable code entry")
	}
}

type countingColdCodeHistory struct {
	code  []byte
	calls int
	err   error
}

func (h *countingColdCodeHistory) GetCodeAtOrBefore(_ tcommon.Hash, _ uint64) ([]byte, bool, error) {
	h.calls++
	if h.err != nil {
		return nil, false, h.err
	}
	return append([]byte(nil), h.code...), len(h.code) > 0, nil
}

func stateDBWithCodeHash(db *Database, addr tcommon.Address, hash tcommon.Hash) *StateDB {
	obj := newStateObject(addr, types.NewAccount(addr, corepb.AccountType_Contract))
	obj.codeHash = hash
	return &StateDB{
		db:           db,
		stateObjects: map[tcommon.Address]*stateObject{addr: obj},
		dirtyObjects: make(map[tcommon.Address]struct{}),
		codeStore:    newRawDBStateCodeStore(db.DiskDB()),
	}
}

func TestStateCodeCacheSharesColdHitAcrossStateDBLifecycle(t *testing.T) {
	code, hash := cacheTestCode(0x71, 256)
	db := NewDatabaseWithConfig(ethrawdb.NewMemoryDatabase(), DatabaseConfig{CodeCacheSizeBytes: 4096})
	t.Cleanup(func() { _ = db.Close() })
	addr := tcommon.Address{0x41, 0x01, 0x02}
	firstSource := &countingColdCodeHistory{code: code}
	first := stateDBWithCodeHash(db, addr, hash)
	first.SetCodeColdHistory(firstSource, 100)
	if got := first.GetCode(addr); !bytes.Equal(got, code) || firstSource.calls != 1 {
		t.Fatalf("first cold read = %x calls=%d", got, firstSource.calls)
	}

	secondSource := &countingColdCodeHistory{err: errors.New("cold source should not be called")}
	second := stateDBWithCodeHash(db, addr, hash)
	second.SetCodeColdHistory(secondSource, 1) // txNum differs; code remains content-addressed.
	got, err := second.GetCodeStrict(addr)
	if err != nil || !bytes.Equal(got, code) {
		t.Fatalf("cross-view cache hit = %x, err %v", got, err)
	}
	if secondSource.calls != 0 {
		t.Fatalf("cached second view called cold history %d times", secondSource.calls)
	}
}

func TestStateCodeCachePromotesStrictExecutionObjectHitForOracle(t *testing.T) {
	code, hash := cacheTestCode(0x79, 256)
	disk := ethrawdb.NewMemoryDatabase()
	db := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: 4096})
	t.Cleanup(func() { _ = db.Close() })
	addr := tcommon.Address{0x41, 0x07, 0x09}

	// Model a block-start execution copy which retained immutable code before
	// the hot row became temporarily unavailable. A successful strict worker
	// read must promote those hash-verified bytes to the Database-owned cache so
	// the independently acquired serial oracle sees the identical code.
	source := stateDBWithCodeHash(db, addr, hash)
	source.stateObjects[addr].code = append([]byte(nil), code...)
	worker, err := source.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := worker.GetCodeStrict(addr); err != nil || !bytes.Equal(got, code) {
		t.Fatalf("worker strict object hit = %x, err %v", got, err)
	}

	oracle := stateDBWithCodeHash(db, addr, hash)
	got, err := oracle.GetCodeStrict(addr)
	if err != nil || !bytes.Equal(got, code) {
		t.Fatalf("oracle shared-cache hit = %x, err %v", got, err)
	}
}

func TestStateCodeStrictRejectsCorruptExecutionObjectCode(t *testing.T) {
	code, hash := cacheTestCode(0x7a, 128)
	db := NewDatabaseWithConfig(ethrawdb.NewMemoryDatabase(), DatabaseConfig{CodeCacheSizeBytes: 4096})
	t.Cleanup(func() { _ = db.Close() })
	addr := tcommon.Address{0x41, 0x07, 0x0a}
	sdb := stateDBWithCodeHash(db, addr, hash)
	sdb.stateObjects[addr].code = append([]byte(nil), code...)
	sdb.stateObjects[addr].code[0] ^= 0xff

	if got, err := sdb.GetCodeStrict(addr); err == nil || got != nil {
		t.Fatalf("corrupt strict object hit = %x, err %v", got, err)
	}
	if _, ok := db.codeCache.get(hash); ok {
		t.Fatal("corrupt object code populated shared cache")
	}
}

type failingCodeDatabase struct {
	ethdb.Database
	err error
}

func (db failingCodeDatabase) Get([]byte) ([]byte, error) { return nil, db.err }
func (db failingCodeDatabase) Has([]byte) (bool, error)   { return true, nil }

func TestStateCodeCacheStrictMissPreservesReadError(t *testing.T) {
	wantErr := errors.New("durable read failed")
	disk := failingCodeDatabase{Database: ethrawdb.NewMemoryDatabase(), err: wantErr}
	db := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: 4096})
	t.Cleanup(func() { _ = db.Close() })
	_, hash := cacheTestCode(0x81, 64)
	sdb := &StateDB{db: db, codeStore: newRawDBStateCodeStore(disk)}
	if _, _, err := sdb.readStateCodeStrict(hash); !errors.Is(err, wantErr) {
		t.Fatalf("strict miss error = %v, want %v", err, wantErr)
	}
	if _, ok := db.codeCache.get(hash); ok {
		t.Fatal("strict read error populated the cache")
	}
}

func BenchmarkStateCodeCacheHit(b *testing.B) {
	code, hash := cacheTestCode(0x91, 32<<10)
	cache := newStateCodeCache(1 << 20)
	defer cache.close()
	cache.admit(hash, code)
	b.SetBytes(int64(len(code)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		stateCodeBenchmarkSink, _ = cache.get(hash)
	}
}

func BenchmarkStateCodeCacheHitParallel(b *testing.B) {
	code, hash := cacheTestCode(0x92, 32<<10)
	cache := newStateCodeCache(1 << 20)
	defer cache.close()
	cache.admit(hash, code)
	b.SetBytes(int64(len(code)))
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var local []byte
		for pb.Next() {
			local, _ = cache.get(hash)
		}
		runtime.KeepAlive(local)
	})
}

func TestGetCodeReadOnlyStrictAndAndHashZeroCopyAndTamperIsolation(t *testing.T) {
	code, hash := cacheTestCode(0x9a, 256)
	disk := ethrawdb.NewMemoryDatabase()
	rawdb.WriteStateCode(disk, hash, code)
	db := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: 64 << 10})
	t.Cleanup(func() { _ = db.Close() })

	addr := tcommon.Address{0x41, 0x09, 0x0a}
	sdb := stateDBWithCodeHash(db, addr, hash)

	got1, gotHash1, err := sdb.GetCodeReadOnlyStrict(addr)
	if err != nil || gotHash1 != hash || !bytes.Equal(got1, code) {
		t.Fatalf("first GetCodeReadOnlyStrict = (len=%d hash=%x err=%v), want len=%d hash=%x", len(got1), gotHash1, err, len(code), hash)
	}
	if cap(got1) != len(got1) {
		t.Fatalf("read-only cached code must cap slice at len: cap=%d len=%d", cap(got1), len(got1))
	}
	// Repeat read hits object codeReadOnly without touching shared cache or allocating.
	got2, gotHash2, err := sdb.GetCodeReadOnlyStrict(addr)
	if err != nil || gotHash2 != hash || &got2[0] != &got1[0] {
		t.Fatalf("second GetCodeReadOnlyStrict did not reuse cached immutable backing")
	}
	if gotSize := sdb.GetCodeSize(addr); gotSize != len(code) {
		t.Fatalf("GetCodeSize = %d, want %d", gotSize, len(code))
	}
	got3, gotHash3 := sdb.GetCodeAndHashReadOnly(addr)
	if gotHash3 != hash || &got3[0] != &got1[0] {
		t.Fatal("GetCodeAndHashReadOnly did not reuse cached immutable backing")
	}

	// SetCode + RevertToSnapshot must invalidate obj.codeReadOnly cleanly and
	// still return the original verified code after revert.
	sdb.journal = newJournal()
	snap := sdb.Snapshot()
	newCode := []byte{0x60, 0x01, 0x00}
	sdb.SetCode(addr, newCode)
	gotNew, gotNewHash, err := sdb.GetCodeReadOnlyStrict(addr)
	if err != nil || !bytes.Equal(gotNew, newCode) || gotNewHash != tcommon.Keccak256(newCode) {
		t.Fatalf("post-SetCode GetCodeReadOnlyStrict = (%x, %x, %v)", gotNew, gotNewHash, err)
	}
	sdb.RevertToSnapshot(snap)
	if sdb.stateObjects[addr].codeReadOnly != nil {
		t.Fatal("RevertToSnapshot left stale codeReadOnly")
	}
	gotRestored, gotRestoredHash, err := sdb.GetCodeReadOnlyStrict(addr)
	if err != nil || gotRestoredHash != hash || !bytes.Equal(gotRestored, code) {
		t.Fatalf("post-revert GetCodeReadOnlyStrict = (len=%d hash=%x err=%v), want original", len(gotRestored), gotRestoredHash, err)
	}

	// Mutating a slice returned by public GetCode(addr) corrupts obj.code (which
	// GetCodeStrict must still reject), while GetCodeReadOnlyStrict on a clean
	// unmodified object keeps serving tamper-proof canonical bytes from cache.
	clean := stateDBWithCodeHash(db, addr, hash)
	mutable := clean.GetCode(addr)
	mutable[0] ^= 0xff
	if _, err := clean.GetCodeStrict(addr); err == nil {
		t.Fatal("GetCodeStrict failed to reject corrupted obj.code")
	}
	got4, _, err := clean.GetCodeReadOnlyStrict(addr)
	if err != nil || !bytes.Equal(got4, code) {
		t.Fatalf("GetCodeReadOnlyStrict did not stay isolated from mutated obj.code: err=%v", err)
	}
}

func TestCodeReadOnlySurvivesPrunedAndEvictedCopyAndRevert(t *testing.T) {
	code, hash := cacheTestCode(0x9b, 256)
	disk := ethrawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateCode(disk, hash, code); err != nil {
		t.Fatal(err)
	}
	// Exact 1-entry cache so admitting a second same-sized contract evicts hash
	// while obj retains codeReadOnly.
	entryCharge := int(int64(len(code)) + codeCacheEntryOverhead)
	db := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: entryCharge})
	t.Cleanup(func() { _ = db.Close() })

	addr := tcommon.Address{0x41, 0x09, 0x0b}
	sdb, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	sdb.CreateAccount(addr, corepb.AccountType_Contract)
	sdb.SetCode(addr, code)
	if _, err := sdb.Commit(); err != nil {
		t.Fatal(err)
	}
	// Admit code into the shared database cache first, then open a fresh StateDB
	// view so GetCodeReadOnlyStrict populates ONLY obj.codeReadOnly (leaving
	// obj.code == nil, matching steady-state hot sync).
	sdbWarm, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := sdbWarm.GetCodeReadOnlyStrict(addr); err != nil {
		t.Fatalf("cache warm GetCodeReadOnlyStrict: %v", err)
	}
	sdb2, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	got, gotHash, err := sdb2.GetCodeReadOnlyStrict(addr)
	if err != nil || gotHash != hash || !bytes.Equal(got, code) {
		t.Fatalf("warm GetCodeReadOnlyStrict = (len=%d hash=%x err=%v)", len(got), gotHash, err)
	}
	if sdb2.stateObjects[addr].code != nil || sdb2.stateObjects[addr].codeReadOnly == nil {
		t.Fatalf("expected clean codeReadOnly-only hydration, got code=%v codeReadOnly=%v",
			sdb2.stateObjects[addr].code != nil, sdb2.stateObjects[addr].codeReadOnly != nil)
	}

	// Simulate live hot-code pruning AND LRU eviction from the shared cache.
	if err := rawdb.DeleteStateCode(disk, hash); err != nil {
		t.Fatal(err)
	}
	evictCode, evictHash := cacheTestCode(0x9c, len(code))
	if !db.codeCache.admit(evictHash, evictCode) {
		t.Fatal("expected eviction candidate to be admitted")
	}
	if _, ok := db.codeCache.getReadOnly(hash); ok {
		t.Fatal("expected target hash to be evicted from shared code cache")
	}

	// CopyBlockExecutionBase and Copy must preserve codeReadOnly across the
	// pruned+evicted window so workers/oracles match canonical StateDB.
	execCopy, err := sdb2.CopyBlockExecutionBase()
	if err != nil {
		t.Fatalf("CopyBlockExecutionBase: %v", err)
	}
	if cpCode, cpHash, err := execCopy.GetCodeReadOnlyStrict(addr); err != nil || cpHash != hash || !bytes.Equal(cpCode, code) {
		t.Fatalf("CopyBlockExecutionBase GetCodeReadOnlyStrict = (len=%d hash=%x err=%v)", len(cpCode), cpHash, err)
	}
	if cpCode, err := execCopy.GetCodeStrict(addr); err != nil || !bytes.Equal(cpCode, code) {
		t.Fatalf("CopyBlockExecutionBase GetCodeStrict = (len=%d err=%v)", len(cpCode), err)
	}

	fullCopy, err := sdb2.Copy()
	if err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if cpCode := fullCopy.GetCode(addr); !bytes.Equal(cpCode, code) {
		t.Fatalf("Copy GetCode = len %d, want %d", len(cpCode), len(code))
	}

	// Intra-StateDB SetCode + RevertToSnapshot must preserve original code from
	// obj.codeReadOnly instead of capturing prevCode=nil and wiping bytecode.
	snap := sdb2.Snapshot()
	sdb2.SetCode(addr, []byte{0x60, 0x01, 0x00})
	sdb2.RevertToSnapshot(snap)
	if restored := sdb2.GetCode(addr); !bytes.Equal(restored, code) {
		t.Fatalf("post-revert GetCode = %x, want original code", restored)
	}
	if restoredStrict, err := sdb2.GetCodeStrict(addr); err != nil || !bytes.Equal(restoredStrict, code) {
		t.Fatalf("post-revert GetCodeStrict = (len=%d err=%v), want original code", len(restoredStrict), err)
	}
}

func TestGetCodeReadOnlyStrictOCCReadSetCacheSymmetryAndEmptyHash(t *testing.T) {
	code, hash := cacheTestCode(0x9d, 192)
	disk := ethrawdb.NewMemoryDatabase()
	if err := rawdb.WriteStateCode(disk, hash, code); err != nil {
		t.Fatal(err)
	}
	db := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: 64 << 10})
	t.Cleanup(func() { _ = db.Close() })

	addr := tcommon.Address{0x41, 0x09, 0x0d}
	codeless := tcommon.Address{0x41, 0x09, 0x0e}
	setup, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	setup.CreateAccount(addr, corepb.AccountType_Contract)
	setup.SetCode(addr, code)
	setup.CreateAccount(codeless, corepb.AccountType_Normal)
	if _, err := setup.Commit(); err != nil {
		t.Fatal(err)
	}

	collectAccess := func(sdb *StateDB) map[TransactionAccessKey]TransactionAccessMode {
		var rec TransactionAccessRecorder
		rec.Reset(8)
		sdb.SetTransactionAccessRecorder(&rec)
		got, gotHash, err := sdb.GetCodeReadOnlyStrict(addr)
		sdb.SetTransactionAccessRecorder(nil)
		if err != nil || gotHash != hash || !bytes.Equal(got, code) {
			t.Fatalf("GetCodeReadOnlyStrict = (len=%d hash=%x err=%v)", len(got), gotHash, err)
		}
		out := make(map[TransactionAccessKey]TransactionAccessMode)
		rec.Visit(func(k TransactionAccessKey, m TransactionAccessMode) bool {
			out[k] = m
			return true
		})
		return out
	}

	// Cache miss (fresh db with cold cache) vs cache hit must record identical
	// narrow OCC read sets without escalating to coarse TransactionAccessAccount.
	dbCold := NewDatabaseWithConfig(disk, DatabaseConfig{CodeCacheSizeBytes: 0})
	t.Cleanup(func() { _ = dbCold.Close() })
	coldDB, err := New(tcommon.Hash{}, dbCold)
	if err != nil {
		t.Fatal(err)
	}
	missAccess := collectAccess(coldDB)
	warmDB, err := New(tcommon.Hash{}, db)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _ = warmDB.GetCodeReadOnlyStrict(addr) // warm cache
	hitAccess := collectAccess(warmDB)

	if len(missAccess) != len(hitAccess) {
		t.Fatalf("OCC access set size diverged: miss=%v hit=%v", missAccess, hitAccess)
	}
	for k, m := range missAccess {
		if k.Kind == TransactionAccessAccount {
			t.Fatalf("unexpected coarse TransactionAccessAccount read on cache miss: %+v", k)
		}
		if hitAccess[k] != m {
			t.Fatalf("OCC access mismatch for %+v: miss=%v hit=%v", k, m, hitAccess[k])
		}
	}

	// Existing codeless account returns emptyCodeHash (matching GetCodeHash).
	wantHash := warmDB.GetCodeHash(codeless)
	if wantHash != emptyCodeHash {
		t.Fatalf("GetCodeHash(codeless) = %x, want emptyCodeHash", wantHash)
	}
	if c, h, err := warmDB.GetCodeReadOnlyStrict(codeless); err != nil || len(c) != 0 || h != emptyCodeHash {
		t.Fatalf("GetCodeReadOnlyStrict(codeless) = (%x, %x, %v), want emptyCodeHash", c, h, err)
	}
	if c, h := warmDB.GetCodeAndHashReadOnly(codeless); len(c) != 0 || h != emptyCodeHash {
		t.Fatalf("GetCodeAndHashReadOnly(codeless) = (%x, %x), want emptyCodeHash", c, h)
	}
}
