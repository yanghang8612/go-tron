package rawdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sync"
	"testing"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func testPostingDigest(n uint64) [sha256.Size]byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], n)
	return sha256.Sum256(buf[:])
}

func TestStateChangeLivePostingFilterNoFalseNegativesAndSizing(t *testing.T) {
	// Nil receiver must fail closed on MayContainHash and be safe on all methods.
	var nilFilter *StateChangeLivePostingFilter
	nilFilter.AddHash(testPostingDigest(1))
	nilFilter.AddPostingKey([]byte("invalid"))
	if !nilFilter.MayContainHash(testPostingDigest(1)) {
		t.Fatal("nil filter must fail closed (return true)")
	}
	if nilFilter.Entries() != 0 || nilFilter.Bytes() != 0 {
		t.Fatalf("nil filter metrics entries=%d bytes=%d", nilFilter.Entries(), nilFilter.Bytes())
	}

	// Default sizing (32 MiB) and non-power-of-two sizing.
	def := NewStateChangeLivePostingFilter(0)
	if def.Bytes() != DefaultStateChangeLivePostingFilterBytes {
		t.Fatalf("default filter bytes = %d, want %d", def.Bytes(), DefaultStateChangeLivePostingFilterBytes)
	}
	nonPow2 := NewStateChangeLivePostingFilter(1000)
	if nonPow2.Bytes() != 1000 || nonPow2.mask != 0 {
		t.Fatalf("non-power-of-two filter bytes=%d mask=%d", nonPow2.Bytes(), nonPow2.mask)
	}
	nonPow2.AddHash(testPostingDigest(42))
	if !nonPow2.MayContainHash(testPostingDigest(42)) {
		t.Fatal("non-power-of-two filter missed inserted hash")
	}

	// 50k hashes in default 32 MiB filter: 0 false negatives, very low FPR.
	const count = 50_000
	for i := uint64(0); i < count; i++ {
		def.AddHash(testPostingDigest(i))
	}
	if def.Entries() == 0 || def.Entries() > count {
		t.Fatalf("entries = %d, want in (0, %d]", def.Entries(), count)
	}
	beforeDup := def.Entries()
	for i := uint64(0); i < 1000; i++ {
		def.AddHash(testPostingDigest(i))
	}
	if def.Entries() != beforeDup {
		t.Fatalf("duplicate inserts incremented entries from %d to %d", beforeDup, def.Entries())
	}
	for i := uint64(0); i < count; i++ {
		if !def.MayContainHash(testPostingDigest(i)) {
			t.Fatalf("false negative for hash %d", i)
		}
	}
	var falsePositives int
	for i := uint64(count); i < 2*count; i++ {
		if def.MayContainHash(testPostingDigest(i)) {
			falsePositives++
		}
	}
	// With 50k keys in 268.4M bits (k=4), theoretical FPR is ~3e-13.
	if falsePositives > 50 {
		t.Fatalf("unexpectedly high false positives = %d / %d", falsePositives, count)
	}

	// AddPostingKey validates exact physical posting key format.
	small := NewStateChangeLivePostingFilter(4096)
	small.AddPostingKey([]byte("wrong-prefix"))
	small.AddPostingKey(append(bytes.Clone(stateChangePostingPrefix), []byte("short")...))
	if small.Entries() != 0 {
		t.Fatalf("malformed posting keys incremented entries to %d", small.Entries())
	}
	wantHash := testPostingDigest(999_999)
	small.AddPostingKey(stateChangePostingKey(wantHash, 12345))
	if !small.MayContainHash(wantHash) || small.Entries() != 1 {
		t.Fatalf("valid posting key not recorded: present=%v entries=%d", small.MayContainHash(wantHash), small.Entries())
	}
}

func TestStateChangeLivePostingFilterConcurrentAddAndQuery(t *testing.T) {
	f := NewStateChangeLivePostingFilter(256 << 10)
	const (
		writers       = 8
		readers       = 8
		keysPerWriter = 2000
	)
	var wg sync.WaitGroup
	stopReaders := make(chan struct{})
	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := uint64(id)
			for {
				select {
				case <-stopReaders:
					return
				default:
					_ = f.MayContainHash(testPostingDigest(i))
					_ = f.Entries()
					i += readers
				}
			}
		}(r)
	}
	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			base := uint64(id * keysPerWriter)
			for i := uint64(0); i < keysPerWriter; i++ {
				h := testPostingDigest(base + i)
				f.AddHash(h)
				if !f.MayContainHash(h) {
					t.Errorf("concurrent false negative for hash %d", base+i)
				}
			}
		}(w)
	}
	writerWG.Wait()
	close(stopReaders)
	wg.Wait()

	for i := uint64(0); i < writers*keysPerWriter; i++ {
		if !f.MayContainHash(testPostingDigest(i)) {
			t.Fatalf("post-join false negative for hash %d", i)
		}
	}
}

func TestStateChangeLivePostingFilterRegistryAndWriteHooks(t *testing.T) {
	f1 := NewStateChangeLivePostingFilter(64 << 10)
	f2 := NewStateChangeLivePostingFilter(64 << 10)
	unreg1 := RegisterLivePostingFilter(f1)
	unreg2 := RegisterLivePostingFilter(f2)
	defer unreg1()
	defer unreg2()

	if !IsLivePostingFilterRegistered(f1) || !IsLivePostingFilterRegistered(f2) {
		t.Fatal("registered filters not reported active")
	}

	// 1. Live write path (WriteStateDomainChangePostingIndex).
	db := NewMemoryDatabase()
	defer db.Close()
	liveChange := &StateDomainChange{
		BlockNum:   10,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      common.Address{0x41, 0x11},
		Domain:     kvdomains.ContractStorage,
		Key:        []byte("live-write-hook"),
	}
	if err := WriteStateDomainChangePostingIndex(db, liveChange); err != nil {
		t.Fatal(err)
	}
	liveLatestKey, err := stateDomainChangeLatestKey(liveChange)
	if err != nil {
		t.Fatal(err)
	}
	liveHash := stateChangePostingHash(liveLatestKey)
	if !f1.MayContainHash(liveHash) || !f2.MayContainHash(liveHash) {
		t.Fatal("live posting write did not notify all registered filters")
	}

	// 2. Bulk ETL rebuild path (stateChangePostingCollector -> stateChangePostingETLWriter).
	collector, err := newStateChangePostingCollector(1, 20, etl.Options{BufferLimit: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer collector.Close()
	etlChange := &StateDomainChange{
		BlockNum:   15,
		FlatDomain: StateFlatDomainAccountLatest,
		Owner:      common.Address{0x41, 0x22},
	}
	if err := collector.Collect(etlChange); err != nil {
		t.Fatal(err)
	}
	if _, err := collector.Load(db, nil); err != nil {
		t.Fatal(err)
	}
	etlLatestKey, err := stateDomainChangeLatestKey(etlChange)
	if err != nil {
		t.Fatal(err)
	}
	etlHash := stateChangePostingHash(etlLatestKey)
	if !f1.MayContainHash(etlHash) || !f2.MayContainHash(etlHash) {
		t.Fatal("ETL posting write did not notify all registered filters")
	}

	// 3. Unregister f1 (idempotent) and verify f2 still receives new writes while f1 does not.
	unreg1()
	unreg1()
	if IsLivePostingFilterRegistered(f1) || !IsLivePostingFilterRegistered(f2) {
		t.Fatal("unregister state mismatch after removing f1")
	}
	afterChange := &StateDomainChange{
		BlockNum:   20,
		FlatDomain: StateFlatDomainKVLatest,
		Owner:      common.Address{0x41, 0x33},
		Domain:     kvdomains.ContractStorage,
		Key:        []byte("after-unreg-f1"),
	}
	if err := WriteStateDomainChangePostingIndex(db, afterChange); err != nil {
		t.Fatal(err)
	}
	afterKey, err := stateDomainChangeLatestKey(afterChange)
	if err != nil {
		t.Fatal(err)
	}
	afterHash := stateChangePostingHash(afterKey)
	if !f2.MayContainHash(afterHash) {
		t.Fatal("f2 missed write after f1 unregistered")
	}
	if f1.Entries() != 2 {
		t.Fatalf("unregistered f1 still observed writes: entries=%d want 2", f1.Entries())
	}

	unreg2()
	if IsLivePostingFilterRegistered(f2) {
		t.Fatal("f2 still registered after unregister")
	}
}

func TestStagingIndexGCDirectoryZeroSeekPrefixWithLiveFilterAndFallback(t *testing.T) {
	db := stagingGCTestPebble(t)
	stale1 := []byte("stale-dir-1")
	stale2 := []byte("stale-dir-2")
	live1 := []byte("live-dir-1")
	live2 := []byte("live-dir-2")

	for _, key := range [][]byte{stale1, stale2} {
		if err := writeStateChangePostingIndex(db, key, 10); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range [][]byte{live1, live2} {
		if err := writeStateChangePostingIndex(db, key, 50); err != nil {
			t.Fatal(err)
		}
	}

	// Step 1: Full posting sweep with LiveFilter deletes stale postings (<= 20)
	// and records every surviving posting hash into liveFilter.
	liveFilter := NewStateChangeLivePostingFilter(64 << 10)
	unreg := RegisterLivePostingFilter(liveFilter)
	defer unreg()

	limits := postingChunkTestLimits()
	limits.MaxScannedRows = 1
	limits.LiveFilter = liveFilter
	var cursor []byte
	for pass := 0; pass < 16; pass++ {
		r, err := PruneStaleStateChangePostingChunkContext(context.Background(), db, 20, cursor, limits)
		if err != nil {
			t.Fatal(err)
		}
		cursor = bytes.Clone(r.NextCursor)
		if r.Complete {
			break
		}
	}
	if liveFilter.Entries() != 2 {
		t.Fatalf("liveFilter entries = %d, want 2", liveFilter.Entries())
	}

	// Step 2: Directory sweep with LiveFilter MUST perform ZERO SeekPrefix calls.
	snapshot, err := db.(pointread.KeyValueSnapshotter).NewKeyValueSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	view := &stagingGCSeekFault{StagingIndexReadView: snapshot.(StagingIndexReadView)}
	cursor = nil
	var deleted uint64
	for pass := 0; pass < 16; pass++ {
		r, err := PruneStagingStateChangeDirectoryChunk(context.Background(), db, view, cursor, limits)
		if err != nil {
			t.Fatal(err)
		}
		deleted += r.RowsDeleted
		cursor = bytes.Clone(r.NextCursor)
		if r.Complete {
			break
		}
	}
	if view.seeks != 0 {
		t.Fatalf("directory GC with LiveFilter performed %d SeekPrefix calls, want 0", view.seeks)
	}
	if deleted != 2 {
		t.Fatalf("directory GC deleted %d rows, want 2", deleted)
	}
	assertPostingChunkExists(t, db, stateChangeKeyDirectoryKey(stale1), false)
	assertPostingChunkExists(t, db, stateChangeKeyDirectoryKey(stale2), false)
	assertPostingChunkExists(t, db, stateChangeKeyDirectoryKey(live1), true)
	assertPostingChunkExists(t, db, stateChangeKeyDirectoryKey(live2), true)

	// Step 3: Verify malformed non-empty directory value still fails even with LiveFilter.
	badDir := stateChangeKeyDirectoryKey([]byte("bad-value"))
	if err := db.Put(badDir, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneStagingStateChangeDirectoryChunk(context.Background(), db, view, nil, limits); err == nil {
		t.Fatal("malformed directory value accepted with LiveFilter")
	}
	if err := db.Delete(badDir); err != nil {
		t.Fatal(err)
	}

	// Step 4: Fallback when LiveFilter == nil MUST use view.SeekPrefix.
	fallbackLimits := postingChunkTestLimits()
	fallbackLimits.LiveFilter = nil
	if _, err := PruneStagingStateChangeDirectoryChunk(context.Background(), db, view, nil, fallbackLimits); err != nil {
		t.Fatal(err)
	}
	// Without LiveFilter, directory fallback checks legacy v3 then epoch-prefixed v4.
	if view.seeks < 2 {
		t.Fatalf("fallback directory GC seeks = %d, want >= 2", view.seeks)
	}
}

func TestStateHistoryPostingCompactSlicesPartitionAndValidation(t *testing.T) {
	slices := StateHistoryPostingCompactSlices()
	const wantCount = 256 + 1 + 256*3 + 4
	if len(slices) != wantCount {
		t.Fatalf("slice count = %d, want %d", len(slices), wantCount)
	}
	postingStart, postingLimit, dirStart, dirLimit := StateHistoryPostingKeyspaceBounds()
	v4Start, v4Limit := StateHistoryPostingV4KeyspaceBounds()

	if !bytes.Equal(slices[0].Start, postingStart) {
		t.Fatalf("first posting slice start = %q, want %q", slices[0].Start, postingStart)
	}
	if !bytes.Equal(slices[255].End, postingLimit) {
		t.Fatalf("last posting slice end = %q, want %q", slices[255].End, postingLimit)
	}
	for i := 0; i < 256; i++ {
		if bytes.Compare(slices[i].Start, slices[i].End) >= 0 {
			t.Fatalf("posting slice %d not increasing", i)
		}
		if i > 0 && !bytes.Equal(slices[i-1].End, slices[i].Start) {
			t.Fatalf("posting slice gap between %d and %d", i-1, i)
		}
		if !IsValidStateHistoryPostingCompactRange(slices[i].Start, slices[i].End) {
			t.Fatalf("posting slice %d failed range validation", i)
		}
	}

	if !bytes.Equal(slices[256].Start, v4Start) || !bytes.Equal(slices[256].End, v4Limit) {
		t.Fatalf("v4 posting slice = [%q,%q), want [%q,%q)", slices[256].Start, slices[256].End, v4Start, v4Limit)
	}
	if !IsValidStateHistoryPostingCompactRange(slices[256].Start, slices[256].End) {
		t.Fatalf("v4 posting slice failed range validation")
	}

	if !bytes.Equal(slices[257].Start, dirStart) {
		t.Fatalf("first directory slice start = %q, want %q", slices[257].Start, dirStart)
	}
	if !bytes.Equal(slices[len(slices)-1].End, dirLimit) {
		t.Fatalf("last directory slice end = %q, want %q", slices[len(slices)-1].End, dirLimit)
	}
	for i := 257; i < len(slices); i++ {
		if bytes.Compare(slices[i].Start, slices[i].End) >= 0 {
			t.Fatalf("directory slice %d not increasing: %x >= %x", i, slices[i].Start, slices[i].End)
		}
		if i > 257 && !bytes.Equal(slices[i-1].End, slices[i].Start) {
			t.Fatalf("directory slice gap between %d and %d", i-1, i)
		}
		if !IsValidStateHistoryPostingCompactRange(slices[i].Start, slices[i].End) {
			t.Fatalf("directory slice %d failed range validation", i)
		}
	}

	// Reject ranges outside posting/directory keyspace.
	changeStart, changeLimit := StateHistoryKeyspaceBounds()
	for _, bad := range [][2][]byte{
		{nil, postingLimit},
		{postingStart, nil},
		{postingLimit, postingStart},
		{postingStart, postingStart},
		{changeStart, changeLimit},
		{postingStart, dirLimit},
		{[]byte("a"), []byte("z")},
	} {
		if IsValidStateHistoryPostingCompactRange(bad[0], bad[1]) {
			t.Fatalf("accepted invalid compact range [%x, %x)", bad[0], bad[1])
		}
	}
}

func TestDirectHistoryPebbleDBOpensWithReducedMemTable(t *testing.T) {
	db, err := NewDirectHistoryPebbleDB(t.TempDir(), 64, 32, false)
	if err != nil {
		t.Fatalf("NewDirectHistoryPebbleDB: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("close direct history db: %v", err)
		}
	}()
	if err := db.Put(stateChangeKeyDirectoryKey([]byte("k")), nil); err != nil {
		t.Fatalf("put: %v", err)
	}
	ok, err := db.Has(stateChangeKeyDirectoryKey([]byte("k")))
	if err != nil || !ok {
		t.Fatalf("has=%v err=%v", ok, err)
	}
}
