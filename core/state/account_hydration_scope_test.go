package state

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func seedAccountsForHydrationTest(t testing.TB, disk ethdb.KeyValueStore, addrs ...tcommon.Address) (tcommon.Hash, *Database) {
	t.Helper()
	database := NewDatabase(rawdb.WrapKeyValueStore(disk))
	seed, err := New(tcommon.Hash{}, database)
	if err != nil {
		t.Fatal(err)
	}
	for i, addr := range addrs {
		seed.CreateAccount(addr, corepb.AccountType_Normal)
		seed.AddBalance(addr, int64(1000+i*100))
	}
	root, err := seed.Commit()
	if err != nil {
		t.Fatal(err)
	}
	if err := disk.Compact(nil, nil); err != nil {
		t.Fatal(err)
	}
	return root, database
}

func TestAccountHydrationScopePendingTombstonePrecedence(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	addrUpdated := testAddr(0x51)
	addrDeleted := testAddr(0x52)
	addrDurable := testAddr(0x53)
	addrOther := testAddr(0x54)
	root, database := seedAccountsForHydrationTest(t, disk, addrUpdated, addrDeleted, addrDurable, addrOther)

	s, err := New(root, database)
	if err != nil {
		t.Fatal(err)
	}
	buffer := blockbuffer.New(disk)
	buffer.SetBaseReadCacheSize(0) // Force durable hits to reuse the scope's scratch.
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()

	buffer.BeginBlock(tcommon.Hash{1}, 1)
	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("BeginCanonicalStorageReadScope failed: err=%v scope=%v", err, s.storageReadScope)
	}
	defer func() {
		if err := closeScope(); err != nil {
			t.Fatal(err)
		}
	}()

	durableCounter := metrics.GetOrRegisterCounter("blockbuffer/storage_read/durable_calls", nil)

	// 1. Durable miss from overlay/cache must route through StorageReadScope.
	before := durableCounter.Snapshot().Count()
	durableVal, found, err := s.readStateAccountLatestForHydration(addrDurable)
	if err != nil || !found || len(durableVal) == 0 {
		t.Fatalf("durable readStateAccountLatestForHydration = (len=%d,%v,%v)", len(durableVal), found, err)
	}
	if durableCounter.Snapshot().Count()-before == 0 {
		t.Fatal("expected uncached durable account-latest hydration to route through StorageReadScope")
	}
	wantEnvelope := bytes.Clone(durableVal)

	// 2. Pending update in accountPending takes precedence over durable Pebble row
	// without hitting the durable cursor.
	pendingPayload := []byte("pending-account-latest-override")
	if commits.latestWriter.accountPending == nil {
		commits.latestWriter.accountPending = make(map[tcommon.AccountID]accountLatestPending)
	}
	commits.latestWriter.accountPending[addrUpdated.AccountID()] = accountLatestPending{
		value:   pendingPayload,
		deleted: false,
	}
	before = durableCounter.Snapshot().Count()
	gotUpdated, found, err := s.readStateAccountLatestForHydration(addrUpdated)
	if err != nil || !found || !bytes.Equal(gotUpdated, pendingPayload) {
		t.Fatalf("pending update = (%q,%v,%v), want (%q,true,nil)", gotUpdated, found, err, pendingPayload)
	}
	if durableCounter.Snapshot().Count()-before != 0 {
		t.Fatal("pending accountPending update unexpectedly hit durable StorageReadScope")
	}

	// 3. Pending deletion tombstone MUST mask the durable Pebble row and return
	// (nil, false, nil) without falling through to StorageReadScope.
	commits.latestWriter.accountPending[addrDeleted.AccountID()] = accountLatestPending{
		deleted: true,
	}
	before = durableCounter.Snapshot().Count()
	gotDeleted, found, err := s.readStateAccountLatestForHydration(addrDeleted)
	if err != nil || found || gotDeleted != nil {
		t.Fatalf("pending tombstone = (%q,%v,%v), want (nil,false,nil)", gotDeleted, found, err)
	}
	if durableCounter.Snapshot().Count()-before != 0 {
		t.Fatal("pending accountPending tombstone unexpectedly hit durable StorageReadScope")
	}

	// 4. End-to-end StateDB hydration clones borrowed bytes so subsequent
	// StorageReadScope reads never alias or corrupt hydrated stateObjects.
	if got := s.GetBalance(addrDurable); got != 1200 {
		t.Fatalf("GetBalance(addrDurable) = %d, want 1200", got)
	}
	otherVal, found, err := s.readStateAccountLatestForHydration(addrOther)
	if err != nil || !found || len(otherVal) != len(wantEnvelope) {
		t.Fatalf("second durable read = (len=%d,%v,%v), want %d bytes", len(otherVal), found, err, len(wantEnvelope))
	}
	if &otherVal[0] != &durableVal[0] || bytes.Equal(otherVal, wantEnvelope) {
		t.Fatal("second account did not overwrite the original envelope in scope scratch")
	}
	if obj := s.stateObjects[addrDurable]; obj == nil || !bytes.Equal(obj.blockStartLatest, wantEnvelope) {
		t.Fatal("hydrated account envelope changed after scope scratch reuse")
	}
	if got := s.GetBalance(addrDurable); got != 1200 {
		t.Fatalf("GetBalance(addrDurable) after subsequent scope read = %d, want 1200", got)
	}
	// Confirm tombstone is also respected through full StateDB.Exist hydration.
	if s.Exist(addrDeleted) {
		t.Fatal("Exist(addrDeleted) = true despite pending tombstone in accountPending")
	}
}

func TestAccountHydrationScopeReaderIdentityMismatchError(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	addr := testAddr(0x61)
	root, database := seedAccountsForHydrationTest(t, disk, addr)

	s, err := New(root, database)
	if err != nil {
		t.Fatal(err)
	}
	buffer := blockbuffer.New(disk)
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()

	buffer.BeginBlock(tcommon.Hash{1}, 1)
	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open scope: %v", err)
	}
	defer closeScope()

	origFlat := s.flatLatestReader
	// 1. Replacing flatLatestReader with a distinct reader must hard-error.
	s.flatLatestReader = &commitScopeLatestReader{state: s, writer: commits.latestWriter}
	if _, _, err := s.readStateAccountLatestForHydration(addr); err == nil {
		t.Fatal("expected hard error when flatLatestReader replaced within block")
	}
	s.flatLatestReader = origFlat

	// 2. Attaching an atomicScope mid-block must hard-error.
	origReader := s.storageReadScopeReader
	origReader.atomicScope = &CommitScope{}
	if _, _, err := s.readStateAccountLatestForHydration(addr); err == nil {
		t.Fatal("expected hard error when atomicScope attached mid-block")
	}
	origReader.atomicScope = nil

	// 3. Replacing writer.index must hard-error.
	origIndex := origReader.writer.index
	origReader.writer.index = rawdb.NewMemoryDatabase()
	if _, _, err := s.readStateAccountLatestForHydration(addr); err == nil {
		t.Fatal("expected hard error when writer.index replaced within block")
	}
	origReader.writer.index = origIndex

	// Sanity: restored reader succeeds.
	if _, found, err := s.readStateAccountLatestForHydration(addr); err != nil || !found {
		t.Fatalf("restored reader failed: found=%v err=%v", found, err)
	}
}

func TestAccountHydrationScopeHitVsBaseFallbackAndCopyIsolation(t *testing.T) {
	disk, err := rawdb.NewPebbleDB(t.TempDir(), 16, 16)
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()

	addr1 := testAddr(0x71)
	addr2 := testAddr(0x72)
	addr3 := testAddr(0x73)
	root, database := seedAccountsForHydrationTest(t, disk, addr1, addr2, addr3)

	s, err := New(root, database)
	if err != nil {
		t.Fatal(err)
	}
	buffer := blockbuffer.New(disk)
	buffer.SetBaseReadCacheSize(1 << 20)
	s.SetAccountKVIndexStore(buffer)
	commits := s.NewCommitScope()
	defer commits.Discard()

	buffer.BeginBlock(tcommon.Hash{1}, 1)
	closeScope, err := s.BeginCanonicalStorageReadScope(1)
	if err != nil || s.storageReadScope == nil {
		t.Fatalf("open scope: %v", err)
	}
	defer func() {
		if err := closeScope(); err != nil {
			t.Fatal(err)
		}
	}()

	execCopy, err := s.CopyBlockExecutionBase()
	if err != nil {
		t.Fatal(err)
	}
	deepCopy, err := s.Copy()
	if err != nil {
		t.Fatal(err)
	}
	if execCopy.storageReadScope != nil || deepCopy.storageReadScope != nil {
		t.Fatal("Copy / CopyBlockExecutionBase must reset storageReadScope to nil")
	}

	durableCounter := metrics.GetOrRegisterCounter("blockbuffer/storage_read/durable_calls", nil)

	// Copies must fall back to base without touching canonical storageReadScope.
	before := durableCounter.Snapshot().Count()
	vExec, okExec, err := execCopy.readStateAccountLatestForHydration(addr1)
	if err != nil || !okExec || len(vExec) == 0 {
		t.Fatalf("execCopy read failed: len=%d ok=%v err=%v", len(vExec), okExec, err)
	}
	vDeep, okDeep, err := deepCopy.readStateAccountLatestForHydration(addr2)
	if err != nil || !okDeep || len(vDeep) == 0 {
		t.Fatalf("deepCopy read failed: len=%d ok=%v err=%v", len(vDeep), okDeep, err)
	}
	if got := durableCounter.Snapshot().Count() - before; got != 0 {
		t.Fatalf("copies used canonical storageReadScope %d times, want 0", got)
	}

	// Canonical StateDB must hit StorageReadScope for an uncached account.
	before = durableCounter.Snapshot().Count()
	vCanon, okCanon, err := s.readStateAccountLatestForHydration(addr3)
	if err != nil || !okCanon || len(vCanon) == 0 {
		t.Fatalf("canonical read failed: len=%d ok=%v err=%v", len(vCanon), okCanon, err)
	}
	if got := durableCounter.Snapshot().Count() - before; got == 0 {
		t.Fatal("canonical StateDB did not route readStateAccountLatestForHydration through storageReadScope")
	}

	// Concurrent reads on copies while canonical StateDB reads through its
	// execution-confined StorageReadScope must stay race-free.
	const workers = 4
	workerCopies := make([]*StateDB, workers)
	for i := range workerCopies {
		workerCopies[i], err = execCopy.CopyBlockExecutionBase()
		if err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	errCh := make(chan error, workers+1)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(cp *StateDB) {
			defer wg.Done()
			for i := 0; i < 32; i++ {
				if _, ok, err := cp.readStateAccountLatestForHydration(addr1); err != nil || !ok {
					errCh <- fmt.Errorf("worker copy hydration failed: ok=%v err=%v", ok, err)
					return
				}
			}
		}(workerCopies[w])
	}
	for i := 0; i < 32; i++ {
		if _, ok, err := s.readStateAccountLatestForHydration(addr3); err != nil || !ok {
			t.Fatalf("canonical concurrent hydration failed: ok=%v err=%v", ok, err)
		}
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func BenchmarkReadStateAccountLatestForHydration(b *testing.B) {
	const nAddrs = 64
	addrs := make([]tcommon.Address, nAddrs)
	for i := range addrs {
		addrs[i] = testAddr(byte(i + 1))
	}

	setup := func(b *testing.B, useScope bool, cacheSize int) (*StateDB, func()) {
		disk, err := rawdb.NewPebbleDB(b.TempDir(), 16, 16)
		if err != nil {
			b.Fatal(err)
		}
		root, database := seedAccountsForHydrationTest(b, disk, addrs...)
		s, err := New(root, database)
		if err != nil {
			b.Fatal(err)
		}
		buffer := blockbuffer.New(disk)
		buffer.SetMaxInflight(4)
		if cacheSize > 0 {
			buffer.SetBaseReadCacheSize(cacheSize)
		}
		s.SetAccountKVIndexStore(buffer)
		commits := s.NewCommitScope()

		// Populate realistic 19 committed layers + 4 inflight layers (non-account writes).
		for i := 1; i <= 19; i++ {
			buffer.BeginBlock(tcommon.Hash{31: byte(i)}, uint64(i))
			_ = buffer.Put([]byte(fmt.Sprintf("b-%06d", i)), []byte("blk"))
			buffer.CommitBlock()
		}
		for i := 1; i <= 4; i++ {
			num := uint64(19 + i)
			buffer.BeginBlock(tcommon.Hash{31: byte(num)}, num)
			_ = buffer.Put([]byte(fmt.Sprintf("b-inflight-%06d", num)), []byte("blk"))
		}

		// Warm baseReadCache twice so entries are resident (2-hit admission).
		if cacheSize > 0 {
			for pass := 0; pass < 2; pass++ {
				for _, addr := range addrs {
					if _, ok, err := s.readStateAccountLatestForHydration(addr); err != nil || !ok {
						b.Fatalf("warmup failed: ok=%v err=%v", ok, err)
					}
				}
			}
		}

		closeScope := func() error { return nil }
		if useScope {
			closeScope, err = s.BeginCanonicalStorageReadScope(23)
			if err != nil || s.storageReadScope == nil {
				b.Fatalf("BeginCanonicalStorageReadScope = %v", err)
			}
		}
		return s, func() {
			_ = closeScope()
			commits.Discard()
			_ = disk.Close()
		}
	}

	b.Run("with_scope/cache_hit", func(b *testing.B) {
		s, cleanup := setup(b, true, 4<<20)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			val, ok, err := s.readStateAccountLatestForHydration(addrs[i%nAddrs])
			if err != nil || !ok || len(val) == 0 {
				b.Fatalf("read failed: len=%d ok=%v err=%v", len(val), ok, err)
			}
		}
	})
	b.Run("without_scope/cache_hit", func(b *testing.B) {
		s, cleanup := setup(b, false, 4<<20)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			val, ok, err := s.readStateAccountLatestForHydration(addrs[i%nAddrs])
			if err != nil || !ok || len(val) == 0 {
				b.Fatalf("read failed: len=%d ok=%v err=%v", len(val), ok, err)
			}
		}
	})
	b.Run("with_scope/durable_uncached", func(b *testing.B) {
		s, cleanup := setup(b, true, 0)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			val, ok, err := s.readStateAccountLatestForHydration(addrs[i%nAddrs])
			if err != nil || !ok || len(val) == 0 {
				b.Fatalf("read failed: len=%d ok=%v err=%v", len(val), ok, err)
			}
		}
	})
	b.Run("without_scope/durable_uncached", func(b *testing.B) {
		s, cleanup := setup(b, false, 0)
		defer cleanup()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			val, ok, err := s.readStateAccountLatestForHydration(addrs[i%nAddrs])
			if err != nil || !ok || len(val) == 0 {
				b.Fatalf("read failed: len=%d ok=%v err=%v", len(val), ok, err)
			}
		}
	})
}
