package state

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/VictoriaMetrics/fastcache"
	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestTrieCacheOrderedBatchPublication(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	db := &trieNodeCacheDB{Database: disk, cache: fastcache.New(1 << 20)}
	k := bytes.Repeat([]byte{1}, 32)
	k2 := bytes.Repeat([]byte{2}, 32)
	requireStorageOK(t, db.Put(k, []byte("old")))
	b := db.NewBatch().(*trieNodeCacheBatch)
	defer b.Close()
	requireStorageOK(t, b.Put(k, []byte("new")))
	requireStorageOK(t, b.Delete(k))
	if string(db.cache.Get(nil, k)) != "old" {
		t.Fatal("uncommitted cache mutation")
	}
	backing := b.pending
	requireStorageOK(t, b.Write())
	if db.cache.Has(k) {
		t.Fatal("put/delete resurrected value")
	}
	checkCleared := func(ops []trieNodeCacheOp) {
		t.Helper()
		for _, op := range ops {
			if op.key != nil || op.value != nil {
				t.Fatal("retained operation")
			}
		}
	}
	checkCleared(backing)
	b.Reset()
	requireStorageOK(t, b.Put(k, []byte("before")))
	requireStorageOK(t, b.DeleteRange([]byte{0}, []byte{3}))
	requireStorageOK(t, b.Put(k2, []byte("after")))
	requireStorageOK(t, b.Write())
	if db.cache.Has(k) || string(db.cache.Get(nil, k2)) != "after" {
		t.Fatal("range deletion order")
	}
	for _, bad := range [][]byte{nil, make([]byte, 64<<10), make([]byte, 1+64<<10)} {
		b.Reset()
		requireStorageOK(t, db.Put(k, []byte("old")))
		requireStorageOK(t, b.Put(k, []byte("new")))
		requireStorageOK(t, b.Put(k, bad))
		requireStorageOK(t, b.Write())
		if db.cache.Has(k) {
			t.Fatalf("stale batch value after put len=%d", len(bad))
		}
		requireStorageOK(t, db.Put(k, []byte("old")))
		requireStorageOK(t, db.Put(k, bad))
		if db.cache.Has(k) {
			t.Fatalf("stale direct value after put len=%d", len(bad))
		}
	}
	b.Reset()
	requireStorageOK(t, b.Put(k, []byte("dropped")))
	backing = b.pending
	b.Reset()
	checkCleared(backing)
	requireStorageOK(t, db.Put(k, []byte("keep")))
	failed := &trieNodeCacheBatch{db: db, Batch: &muhashFailBatch{Batch: disk.NewBatch(), owner: &muhashFailStore{fail: true}}}
	defer failed.Close()
	requireStorageOK(t, failed.Delete(k))
	if failed.Write() == nil || string(db.cache.Get(nil, k)) != "keep" {
		t.Fatal("failed write changed cache")
	}
}

type pausedTrieRead struct {
	ethdb.Database
	read, resume chan struct{}
}

func (d *pausedTrieRead) Get(k []byte) ([]byte, error) {
	v, err := d.Database.Get(k)
	close(d.read)
	<-d.resume
	return v, err
}

func TestTrieCacheMissAcrossCommit(t *testing.T) {
	for _, mutation := range []string{"put", "delete", "range", "batch"} {
		t.Run(mutation, func(t *testing.T) {
			disk := &pausedTrieRead{ethrawdb.NewMemoryDatabase(), make(chan struct{}), make(chan struct{})}
			defer disk.Close()
			db := &trieNodeCacheDB{Database: disk, cache: fastcache.New(1 << 20)}
			k := bytes.Repeat([]byte{1}, 32)
			requireStorageOK(t, disk.Put(k, []byte("before")))
			done := make(chan error, 1)
			go func() { _, err := db.Get(k); done <- err }()
			<-disk.read
			var want string
			switch mutation {
			case "put":
				want = "after"
				requireStorageOK(t, db.Put(k, []byte(want)))
			case "delete":
				requireStorageOK(t, db.Delete(k))
			case "range":
				requireStorageOK(t, db.DeleteRange([]byte{0}, []byte{2}))
			case "batch":
				b := db.NewBatchWithSize(32)
				defer b.Close()
				requireStorageOK(t, b.Delete(k))
				requireStorageOK(t, b.Write())
			}
			close(disk.resume)
			requireStorageOK(t, <-done)
			if got := string(db.cache.Get(nil, k)); got != want {
				t.Fatalf("cached %q, want %q", got, want)
			}
		})
	}
}

func TestStateReadAheadConcurrentWaitAndEnqueue(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	p := NewStateReadAhead(disk, StateReadAheadConfig{Workers: 2, QueueBlocks: 4})
	defer p.Close()
	block := types.NewBlockFromPB(&corepb.Block{})
	p.Start()
	var wg sync.WaitGroup
	for range 3 {
		wg.Go(func() {
			for range 500 {
				p.Wait()
			}
		})
		wg.Go(func() {
			for range 500 {
				p.enqueueBlock(block, 1)
			}
		})
	}
	wg.Wait()
	p.Wait()
	if n := p.queuedBytes.Load(); n != 0 {
		t.Fatalf("%d bytes still queued", n)
	}
}

func TestSlotLearnerDiscardsPreResetObservation(t *testing.T) {
	l := newContractSlotLearner()
	key := slotLearnerKey{address: testAddr(11), selector: selectorERC20Transfer}
	before := l.epoch
	l.reset()
	l.publishObservation(before, key, nil, nil, 0, 1)
	if len(l.tracking) != 0 || len(l.learned) != 0 {
		t.Fatal("stale rejection crossed reset")
	}
	l.publishObservation(before, key, []singleMapSlotSpec{{}}, nil, 0, 1)
	if len(l.tracking) != 0 {
		t.Fatal("stale template crossed reset")
	}
	l.publishObservation(l.epoch, key, nil, nil, 0, 1)
	if entry := l.tracking[key]; entry == nil || entry.state != slotLearnUnlearnable {
		t.Fatal("current observation discarded")
	}
}

func TestStorageBudgetDemotesOnlyRequiredVictim(t *testing.T) {
	s := newTestStateDB(t)
	s.promotedStorageObjects = make(map[common.Address]*stateObject)
	// Fill the budget with active contracts. Share their read-only slot map
	// to avoid allocating half a million entries for an accounting test.
	slots := make(map[common.Hash]storageSlot, storageCacheTier0Cap)
	for i := range storageCacheTier0Cap {
		var k common.Hash
		binary.BigEndian.PutUint64(k[:8], uint64(i))
		slots[k] = storageSlot{}
	}
	count := maxTotalCachedStorageSlots / storageCacheTier0Cap
	for i := range count + 1 {
		a := testAddr(byte(i + 1))
		obj := &stateObject{address: a, storageCacheTier: 1, storageCacheHits: uint32(i), storage: slots}
		s.stateObjects[a] = obj
		s.promotedStorageObjects[a] = obj
		s.promotedTier1Count++
	}
	s.enforceCachedStorageBudget()
	if len(s.promotedStorageObjects) != count || s.stateObjects[testAddr(1)].storageCacheTier != 0 {
		t.Fatalf("retained %d promoted objects, want %d", len(s.promotedStorageObjects), count)
	}
}

func TestKVHotspotsSeparateAllRegisteredDomains(t *testing.T) {
	tr := newKVHotspotTracker(true)
	domains := kvdomains.All()
	for _, d := range domains {
		tr.Record(d, []byte("same"), false, 1)
	}
	top := tr.Top(0, HotspotSortByActivity, "")
	if len(top) != len(domains) {
		t.Fatalf("got %d domain rows for %d domains", len(top), len(domains))
	}
	for _, row := range top {
		if row.Puts != 1 {
			t.Fatalf("merged row %+v", row)
		}
	}
}

type preimageDiskWrapper struct{ ethdb.Database }

func (w *preimageDiskWrapper) Unwrap() ethdb.KeyValueStore { return w.Database }

func TestStoragePreimageReservationAndPeerReset(t *testing.T) {
	disk := ethrawdb.NewMemoryDatabase()
	defer disk.Close()
	cfg := DatabaseConfig{RecordStoragePreimages: true, StoragePreimageCacheSizeBytes: 4096}
	a := NewDatabaseWithConfig(disk, cfg)
	b := NewDatabaseWithConfig(&preimageDiskWrapper{&preimageDiskWrapper{disk}}, cfg)
	defer a.Close()
	defer b.Close()
	c, peer := a.storagePreimages, b.storagePreimages
	if c.coord == nil || c.coord != peer.coord {
		t.Fatal("nested wrappers have separate coordinators")
	}
	addr := testAddr(22)
	slot := common.Hash{31: 1}
	k := LegacyStorageRowKey(addr, slot, nil)
	rec, _ := makeStoragePreimageRecord(addr, 0, k[:], slot)
	other := rec
	other.PhysicalKey[31]++
	requireStorageOK(t, c.flushRecords(disk, []StoragePreimageRecord{rec}, true))
	requireStorageOK(t, c.flushRecords(disk, []StoragePreimageRecord{rec}, true))
	if c.coord.inFlightWrites != 0 {
		t.Fatal("all-hit batch leaked reservation")
	}
	rows, hits, coord, seq := c.prepareFlush([]StoragePreimageRecord{rec, other}, true)
	if len(rows) != 1 || hits != 1 || seq == 0 || coord.inFlightWrites != 1 {
		t.Fatalf("mixed flush hits=%d rows=%d seq=%d", hits, len(rows), seq)
	}
	overlap, _, otherCoord, _ := peer.prepareFlush([]StoragePreimageRecord{rec}, true)
	if len(overlap) != 1 || otherCoord != coord || coord.inFlightWrites != 2 {
		t.Fatal("overlapping reservation lost")
	}
	peer.abortWrite(otherCoord, overlap)
	c.abortWrite(coord, rows)
	requireStorageOK(t, c.flushRecords(disk, []StoragePreimageRecord{rec}, true))
	requireStorageOK(t, disk.Delete(rawdb.AppendStateStoragePreimageKey(nil, rec.Owner, rec.Generation, k[:])))
	b.ResetStoragePreimageCache()
	requireStorageOK(t, c.flushRecords(disk, []StoragePreimageRecord{rec}, true))
	if v, ok, err := rawdb.ReadStateStoragePreimage(disk, addr, 0, k[:]); err != nil || !ok || v != slot {
		t.Fatalf("preimage after reset = %x/%v/%v", v, ok, err)
	}
}

func TestTVMStorageRespectsMissingAndDeletedAccounts(t *testing.T) {
	for _, optimize := range []bool{false, true} {
		a, slot, value := testAddr(23), common.Hash{31: 4}, common.Hash{31: 5}
		s := newTestStateDB(t)
		v := &TVMStorage{Optimize: optimize, ProtectLegacyReads: true}
		requireStorageOK(t, v.Write(s, a, slot, value))
		if s.Exist(a) {
			t.Fatal("write created absent account")
		}
		s.CreateAccount(a, corepb.AccountType_Contract)
		requireStorageOK(t, v.Write(s, a, slot, value))
		if got, ok, _, err := v.Read(s, a, slot); err != nil || !ok || got != value {
			t.Fatalf("live = %x/%v/%v", got, ok, err)
		}
		snap := s.Snapshot()
		epoch := s.storageOverlayEpoch
		s.DeleteAccount(a)
		if s.storageOverlayEpoch == epoch {
			t.Fatal("delete retained overlay epoch")
		}
		if got, ok, alias, err := v.Read(s, a, slot); err != nil || ok || alias || got != (common.Hash{}) {
			t.Fatalf("deleted = %x/%v/%v/%v", got, ok, alias, err)
		}
		requireStorageOK(t, v.Write(s, a, slot, value))
		if s.Exist(a) {
			t.Fatal("write recreated deleted account")
		}
		s.RevertToSnapshot(snap)
		if got, ok, _, err := v.Read(s, a, slot); err != nil || !ok || got != value {
			t.Fatalf("reverted = %x/%v/%v", got, ok, err)
		}
		s.setError(errors.New("hydration failed"))
		if err := v.Write(s, testAddr(24), slot, value); err == nil {
			t.Fatal("missing account hid state error")
		}
	}
}

func TestProposal99MigrationPreservesRawWidth(t *testing.T) {
	f := newHistoryFixture(t)
	a, slot := testAddr(25), common.Hash{31: 2}
	k := LegacyStorageRowKey(a, slot, nil)
	raw := []byte{0, 0, 7}
	f.applyBlock(common.Hash{1}, func(s *StateDB) { requireStorageOK(t, s.SetAccountKV(a, kvdomains.ContractStorage, k[:], raw)) })
	f.applyBlock(common.Hash{2}, func(s *StateDB) {
		v := &TVMStorage{Optimize: true}
		if got, ok, _, err := v.Read(s, a, slot); err != nil || !ok || got != common.BytesToHash(raw) {
			t.Fatalf("read = %x/%v/%v", got, ok, err)
		}
	})
	got, ok, err := rawdb.ReadStateKVLatest(f.disk, a, 0, kvdomains.ContractStorage, OptimizedStorageRowKey(a, slot, nil))
	if err != nil || !ok || !bytes.Equal(got, raw) {
		t.Fatalf("migrated = %x/%v/%v", got, ok, err)
	}
	if _, ok, err := rawdb.ReadStateKVLatest(f.disk, a, 0, kvdomains.ContractStorage, k[:]); err != nil || ok {
		t.Fatalf("legacy row remains: %v/%v", ok, err)
	}
}

type stableCodeReader struct{ diagnosticCodeReader }

func (r stableCodeReader) ViewNoCopyCachedKeyParts(_, _ []byte, fn func([]byte, bool) error) (bool, error) {
	return true, fn(r.code, true)
}

func TestStateCodeMissOwnsStableBytes(t *testing.T) {
	for _, size := range []int{0, 4096} {
		code, h := cacheTestCode(0x60, 48)
		db := NewDatabaseWithConfig(ethrawdb.NewMemoryDatabase(), DatabaseConfig{CodeCacheSizeBytes: size})
		defer db.Close()
		defer db.DiskDB().Close()
		s := stateDBWithCodeHash(db, testAddr(66), h)
		s.codeStore = rawDBStateCodeStore{reader: stableCodeReader{diagnosticCodeReader{code}}}
		got := s.readStateCode(h)
		if !bytes.Equal(got, code) {
			t.Fatalf("read %x", got)
		}
		got[0]++
		if common.Keccak256(code) != h || !bytes.Equal(s.readStateCode(h), code) {
			t.Fatal("mutated stable bytes")
		}
	}
}
