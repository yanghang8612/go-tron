package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/metrics"
)

func auditTableConfigs() map[string]TableConfig {
	return map[string]TableConfig{
		"bodies":      {NoSnappy: false, Prunable: true},
		"tx_infos":    {NoSnappy: false, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
}

func auditBodyPayload(n uint64) []byte {
	// Rich repeatable structure so Zstd trained dictionary builds cleanly for bodies.
	var hdr [16]byte
	binary.BigEndian.PutUint64(hdr[:8], n)
	binary.BigEndian.PutUint64(hdr[8:], n*0x9e3779b97f4a7c15)
	buf := make([]byte, 0, 2048)
	buf = append(buf, "gtron-canonical-block-header-"...)
	buf = append(buf, hdr[:]...)
	for i := 0; i < 16; i++ {
		buf = append(buf, "tx-transfer-contract-owner-41aabbccddeeff0011223344556677889900-to-41ffeeddccbbaa-"...)
		buf = append(buf, byte(n), byte(i), byte(n>>8), byte(i^int(n)))
	}
	return buf
}

func auditSeedFreezerV1(t *testing.T, f *Freezer, count uint64) {
	t.Helper()
	_, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < count; n++ {
			if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
				return err
			}
			var info [24]byte
			binary.BigEndian.PutUint64(info[:8], n)
			copy(info[8:], "tx-info-row-data")
			if err := op.AppendRaw("tx_infos", n, info[:]); err != nil {
				return err
			}
			var root [32]byte
			binary.BigEndian.PutUint64(root[:8], n)
			if err := op.AppendRaw("state_roots", n, root[:]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed V1: %v", err)
	}
}

func auditTxEntries(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
	var h [32]byte
	binary.BigEndian.PutUint64(h[:8], number+1)
	binary.BigEndian.PutUint64(h[8:16], number*31+7)
	return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
}

// TestFreezerTruncateHeadConcurrentMigrateV2ReopenRace covers STORAGE-04:
// TruncateHead must serialize with MigrateV2 via v2Migrate -> writeLock so V1
// head never shrinks below V2Coverage and reopening NewFreezer always succeeds.
func TestFreezerTruncateHeadConcurrentMigrateV2ReopenRace(t *testing.T) {
	for round := 0; round < 3; round++ {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 64)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var migrateErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, migrateErr = f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				KeepV1:        true,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			for target := uint64(48); target >= 8; target -= 8 {
				_, _ = f.TruncateHead(target)
				time.Sleep(time.Millisecond)
			}
		}()
		close(start)
		wg.Wait()
		if migrateErr != nil {
			_ = f.Close()
			t.Fatalf("round %d MigrateV2: %v", round, migrateErr)
		}
		v2Cov := f.V2Coverage()
		head, err := f.Ancients()
		if err != nil {
			_ = f.Close()
			t.Fatalf("Ancients: %v", err)
		}
		if head < v2Cov {
			_ = f.Close()
			t.Fatalf("round %d V1 head %d fell below V2 coverage %d", round, head, v2Cov)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("round %d Close: %v", round, err)
		}

		// Reopening MUST succeed with zero coverage/head inconsistency.
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("round %d NewFreezer reopen failed: %v", round, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("round %d reopened Close: %v", round, err)
		}
	}
}

// TestFreezerExpireTransactionIndexTailBoundsAndStraddlingNoOp covers STORAGE-05:
// (a) ExpireTransactionIndexTail(coverage+1) must fail without persisting an
// out-of-bounds manifest that bricks NewFreezer reopen;
// (b) a straddling compacted .gtxi run followed by repeated ExpireV2Tail must
// not reopen or swap f.txIndex.
func TestFreezerExpireTransactionIndexTailBoundsAndStraddlingNoOp(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 64)

	// Migrate 2 segments [0,16), [16,32) with fused transaction index.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}
	cov := f.V2Coverage()
	if cov != 64 {
		_ = f.Close()
		t.Fatalf("V2Coverage = %d, want 64", cov)
	}

	// (a) Out-of-bounds targetTail > V2Coverage must error and preserve reopenability.
	if _, err := f.ExpireTransactionIndexTail(cov + 1); err == nil {
		_ = f.Close()
		t.Fatalf("ExpireTransactionIndexTail(%d) unexpectedly succeeded", cov+1)
	}

	// Compact all runs into a single run [0,64) so it definitely straddles tail=16.
	for {
		merged, err := f.CompactTransactionIndexBoundedContext(context.Background(), 10000)
		if err != nil {
			_ = f.Close()
			t.Fatalf("CompactTransactionIndexBoundedContext: %v", err)
		}
		if !merged {
			break
		}
	}

	// Expire V2 tail to 16 -> the compacted .gtxi run [0,64) straddles tail=16.
	if _, newTail, removed, err := f.ExpireV2Tail(16); err != nil || newTail != 16 || removed != 1 {
		_ = f.Close()
		t.Fatalf("first ExpireV2Tail(16) = tail=%d removed=%d err=%v", newTail, removed, err)
	}
	if txTail := f.TransactionIndexTail(); txTail != 0 {
		_ = f.Close()
		t.Fatalf("expected straddling txIndex tail=0, got %d", txTail)
	}

	// Record live f.txIndex pointer and first run pointer; repeated ExpireV2Tail
	// calls with straddling run must NOT reopen or replace f.txIndex.
	f.v2Mu.RLock()
	beforeStore := f.txIndex
	var beforeRun *TransactionIndexRun
	if beforeStore != nil && len(beforeStore.runs) > 0 {
		beforeRun = beforeStore.runs[0]
	}
	f.v2Mu.RUnlock()

	for i := 0; i < 5; i++ {
		if _, newTail, removed, err := f.ExpireV2Tail(16); err != nil || newTail != 16 || removed != 0 {
			_ = f.Close()
			t.Fatalf("repeat ExpireV2Tail[%d] = tail=%d removed=%d err=%v", i, newTail, removed, err)
		}
		f.v2Mu.RLock()
		afterStore := f.txIndex
		var afterRun *TransactionIndexRun
		if afterStore != nil && len(afterStore.runs) > 0 {
			afterRun = afterStore.runs[0]
		}
		f.v2Mu.RUnlock()
		if afterStore != beforeStore || afterRun != beforeRun {
			_ = f.Close()
			t.Fatalf("repeat ExpireV2Tail[%d] unnecessarily reopened/swapped f.txIndex", i)
		}
	}

	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer reopen failed: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("reopened Close: %v", err)
	}
}

// TestFreezerTableCloseDoesNotLeakFDsOnSyncFailure covers STORAGE-15:
// freezerTable.Close must close t.index, t.metadata.file, and all t.files even
// when doSync() fails (including t.head == nil as in newTable repair errors).
func TestFreezerTableCloseDoesNotLeakFDsOnSyncFailure(t *testing.T) {
	t.Run("nilHeadSimulatingRepairFailure", func(t *testing.T) {
		dir := t.TempDir()
		tab, err := newTable(dir, "test", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024, freezerTableConfig{prunable: true}, false)
		if err != nil {
			t.Fatalf("newTable: %v", err)
		}
		idxFile := tab.index
		metaFile := tab.metadata.file
		dataFile := tab.head
		// Simulate t.head == nil so doSync() immediately fails with errClosed.
		tab.head = nil

		err = tab.Close()
		if !errors.Is(err, errClosed) {
			t.Fatalf("Close with nil head err = %v, want errClosed", err)
		}
		for name, f := range map[string]*os.File{"index": idxFile, "meta": metaFile, "data": dataFile} {
			if _, statErr := f.Stat(); !errors.Is(statErr, os.ErrClosed) {
				t.Fatalf("%s file still open after Close: statErr=%v", name, statErr)
			}
		}
		if len(tab.files) != 0 || tab.index != nil || tab.head != nil || tab.metadata.file != nil {
			t.Fatalf("table handles not cleared after Close: files=%d", len(tab.files))
		}
	})

	t.Run("syncErrorOnClosedHead", func(t *testing.T) {
		dir := t.TempDir()
		tab, err := newTable(dir, "test2", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024, freezerTableConfig{prunable: true}, false)
		if err != nil {
			t.Fatalf("newTable: %v", err)
		}
		idxFile := tab.index
		metaFile := tab.metadata.file
		headFile := tab.head
		// Close head early so t.head.Sync() fails inside doSync().
		if err := headFile.Close(); err != nil {
			t.Fatalf("pre-close head: %v", err)
		}

		err = tab.Close()
		if err == nil {
			t.Fatal("expected sync error from Close on pre-closed head")
		}
		for name, f := range map[string]*os.File{"index": idxFile, "meta": metaFile} {
			if _, statErr := f.Stat(); !errors.Is(statErr, os.ErrClosed) {
				t.Fatalf("%s file leaked after doSync error: statErr=%v", name, statErr)
			}
		}
	})
}

// TestFreezerV2DictDecoderLRUAndIncrementalTxIndexAppend covers STORAGE-09:
// (a) dictionary-compressed bodies segments share a bounded LRU of lazy
// per-segment decoders without rebuilding store.decoder on install/expiry;
// (b) online MigrateV2 incrementally appends each newly published .gtxi run
// onto the existing f.txIndex store without reopening prior runs.
func TestFreezerV2DictDecoderLRUAndIncrementalTxIndexAppend(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer f.Close()

	// Constrain dictionary decoder LRU to 3 so reading 8 segments exercises eviction.
	f.v2Mu.Lock()
	f.v2.dictLimit = 3
	origBaseDecoder := f.v2.decoder
	origTxStore := f.txIndex
	f.v2Mu.Unlock()

	const segBlocks = 16
	const numSegs = 8
	auditSeedFreezerV1(t, f, segBlocks*numSegs)

	var firstRun *TransactionIndexRun
	for seg := uint64(0); seg < numSegs; seg++ {
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           segBlocks,
			FrameBlocks:             8,
			MaxSegments:             1,
			Online:                  true,
			TransactionIndexEntries: auditTxEntries,
		})
		if err != nil {
			t.Fatalf("MigrateV2 seg %d: %v", seg, err)
		}
		if res.Segments != 1 || res.TransactionIndexRuns != 1 {
			t.Fatalf("seg %d unexpected result: %+v", seg, res)
		}
		f.v2Mu.RLock()
		if f.v2.decoder != origBaseDecoder {
			f.v2Mu.RUnlock()
			t.Fatalf("seg %d rebuilt shared base decoder unexpectedly", seg)
		}
		if f.txIndex != origTxStore {
			f.v2Mu.RUnlock()
			t.Fatalf("seg %d replaced f.txIndex instead of incremental append", seg)
		}
		if len(f.txIndex.runs) != int(seg+1) {
			f.v2Mu.RUnlock()
			t.Fatalf("seg %d len(txIndex.runs) = %d, want %d", seg, len(f.txIndex.runs), seg+1)
		}
		if seg == 0 {
			firstRun = f.txIndex.runs[0]
		} else if f.txIndex.runs[0] != firstRun {
			f.v2Mu.RUnlock()
			t.Fatalf("seg %d reopened prior .gtxi run 0", seg)
		}
		f.v2Mu.RUnlock()
	}

	// Verify every segment's bodies (dictionary-compressed!) decode byte-identically
	// and cached dictionary decoders stay strictly <= dictLimit (3).
	for seg := uint64(0); seg < numSegs; seg++ {
		num := seg*segBlocks + 5
		got, err := f.Ancient("bodies", num)
		if err != nil {
			t.Fatalf("Ancient(bodies, %d): %v", num, err)
		}
		if !bytes.Equal(got, auditBodyPayload(num)) {
			t.Fatalf("Ancient(bodies, %d) payload mismatch", num)
		}
		if cacheLen := f.v2.dictDecoderCacheLen(); cacheLen > 3 {
			t.Fatalf("dict decoder cache len = %d, exceeds limit 3", cacheLen)
		}
		// Also verify transaction index candidates resolve every segment's tx.
		entries, _ := auditTxEntries(num, nil)
		cands, err := f.TransactionIndexCandidates(entries[0].Hash)
		if err != nil || len(cands) == 0 || cands[0] != num {
			t.Fatalf("TransactionIndexCandidates(%d) = %v err=%v", num, cands, err)
		}
	}

	// Expire leading 4 segments; shared base decoder must remain untouched and
	// remaining segments must still decode cleanly.
	if _, newTail, removed, err := f.ExpireV2Tail(4 * segBlocks); err != nil || newTail != 4*segBlocks || removed != 4 {
		t.Fatalf("ExpireV2Tail = tail=%d removed=%d err=%v", newTail, removed, err)
	}
	f.v2Mu.RLock()
	if f.v2.decoder != origBaseDecoder {
		f.v2Mu.RUnlock()
		t.Fatal("ExpireV2Tail rebuilt shared base decoder unexpectedly")
	}
	f.v2Mu.RUnlock()
	for seg := uint64(4); seg < numSegs; seg++ {
		num := seg*segBlocks + 3
		got, err := f.Ancient("bodies", num)
		if err != nil || !bytes.Equal(got, auditBodyPayload(num)) {
			t.Fatalf("post-expiry Ancient(bodies, %d) mismatch: err=%v", num, err)
		}
	}
}

// TestFreezerV2OffLockReadsDoNotBlockV2MuLock covers STORAGE-10:
// (a) an in-flight V2 frame decode does NOT hold f.v2Mu.RLock(), so a writer
// calling f.v2Mu.Lock() acquires the lock immediately;
// (b) concurrent Ancient/AncientRange/MigrateV2/ExpireV2Tail/Close stress runs
// race-free under -race with zero use-after-close errors.
func TestFreezerV2OffLockReadsDoNotBlockV2MuLock(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 64)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}

	// (a) Simulate a slow in-flight frame decode by installing an active
	// singleflight v2FrameLoad entry for (seg0, frame0). An Ancient("bodies", 0)
	// reader will wait on <-load.done inside readFrame; if f.v2Mu.RLock() were
	// still held, f.v2Mu.Lock() below would deadlock.
	f.v2Mu.RLock()
	store := f.v2
	seg0 := store.segments["bodies"][0]
	f.v2Mu.RUnlock()

	key := v2FrameKey{segment: seg0, frame: 0}
	blocker := &v2FrameLoad{done: make(chan struct{})}
	store.cacheMu.Lock()
	store.cacheLoads[key] = blocker
	store.cacheMu.Unlock()

	readDone := make(chan error, 1)
	go func() {
		data, err := f.Ancient("bodies", 0)
		if err == nil && !bytes.Equal(data, auditBodyPayload(0)) {
			err = errors.New("unexpected payload")
		}
		readDone <- err
	}()

	// Deterministically wait until the reader goroutine has pinned store+seg0
	// and released f.v2Mu.RLock(), entering readFrame (waiting on <-blocker.done).
	deadline := time.Now().Add(2 * time.Second)
	for store.refs.Load() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for reader to pin v2Store")
		}
		runtime.Gosched()
	}

	lockAcquired := make(chan struct{})
	go func() {
		f.v2Mu.Lock()
		f.v2Mu.Unlock()
		close(lockAcquired)
	}()

	select {
	case <-lockAcquired:
		// Success: f.v2Mu.Lock() was NOT blocked by the stalled V2 frame read!
	case <-time.After(2 * time.Second):
		// Unblock before failing so goroutines exit cleanly.
		store.cacheMu.Lock()
		delete(store.cacheLoads, key)
		blocker.err = errors.New("timeout")
		close(blocker.done)
		store.cacheMu.Unlock()
		_ = f.Close()
		t.Fatal("f.v2Mu.Lock() was blocked by an in-flight V2 read")
	}

	// Complete the simulated frame load and let the reader finish cleanly.
	frame, err := store.loadFrame(seg0, 0)
	store.cacheMu.Lock()
	blocker.frame, blocker.err = frame, err
	delete(store.cacheLoads, key)
	close(blocker.done)
	store.cacheMu.Unlock()
	if err := <-readDone; err != nil {
		_ = f.Close()
		t.Fatalf("blocked reader failed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// (b) Concurrent Ancient / AncientNoCopy / AncientRange / MigrateV2 /
	// ExpireV2Tail / Close stress test under -race.
	dir2 := t.TempDir()
	f2, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer2: %v", err)
	}
	auditSeedFreezerV1(t, f2, 160)
	f2.v2Mu.Lock()
	f2.v2.dictLimit = 2
	f2.v2Mu.Unlock()

	var stop atomic.Bool
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workerID := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				n := uint64((workerID*17 + int(time.Now().UnixNano())) % 160)
				data, err := f2.Ancient("bodies", n)
				if err == nil && !bytes.Equal(data, auditBodyPayload(n)) {
					t.Errorf("worker %d Ancient(%d) corrupted payload", workerID, n)
					return
				}
				if err != nil && !errors.Is(err, errOutOfBounds) && !errors.Is(err, errClosed) && !errors.Is(err, os.ErrClosed) {
					t.Errorf("worker %d Ancient(%d) unexpected err: %v", workerID, n, err)
					return
				}
				if workerID%2 == 0 {
					_, rErr := f2.AncientRange("bodies", n, 6, 1<<20)
					if rErr != nil && !errors.Is(rErr, errOutOfBounds) && !errors.Is(rErr, errClosed) && !errors.Is(rErr, os.ErrClosed) {
						t.Errorf("worker %d AncientRange(%d) unexpected err: %v", workerID, n, rErr)
						return
					}
				}
			}
		}()
	}

	// Concurrently migrate segments online and expire leading segments while
	// readers hammer Ancient & AncientRange, then Close() while readers race.
	for seg := uint64(0); seg < 8; seg++ {
		if _, err := f2.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
		}); err != nil {
			stop.Store(true)
			wg.Wait()
			_ = f2.Close()
			t.Fatalf("stress MigrateV2 seg %d: %v", seg, err)
		}
		if seg >= 2 {
			if _, _, _, err := f2.ExpireV2Tail((seg - 1) * 16); err != nil {
				stop.Store(true)
				wg.Wait()
				_ = f2.Close()
				t.Fatalf("stress ExpireV2Tail seg %d: %v", seg, err)
			}
		}
	}

	// Close while readers are still active, then stop and join.
	closeErr := f2.Close()
	stop.Store(true)
	wg.Wait()
	if closeErr != nil {
		t.Fatalf("stress Close: %v", closeErr)
	}
}

func BenchmarkV2SegmentInstallAndExpire(b *testing.B) {
	// Prepare 104 dictionary-compressed bodies segments on disk once, then
	// measure installing segments 100..103 and expiring leading segments.
	const (
		baseSegments = 100
		segBlocks    = 16
	)
	dir := b.TempDir()
	base := filepath.Join(dir, "v2")
	readBody := func(n uint64) ([]byte, error) { return auditBodyPayload(n), nil }
	readRoot := func(n uint64) ([]byte, error) {
		var r [32]byte
		binary.BigEndian.PutUint64(r[:8], n)
		return r[:], nil
	}
	manifests := make([]v2Manifest, baseSegments+4)
	for i := 0; i < len(manifests); i++ {
		start := uint64(i) * segBlocks
		bodyName := v2SegmentName(start, segBlocks)
		rootName := v2SegmentName(start, segBlocks)
		if err := writeV2TableSegment(filepath.Join(base, "bodies", bodyName), "bodies", start, segBlocks, 8, readBody, readBody); err != nil {
			b.Fatal(err)
		}
		if err := writeV2Segment(filepath.Join(base, "state_roots", rootName), start, segBlocks, 8, readRoot); err != nil {
			b.Fatal(err)
		}
		manifests[i] = v2Manifest{
			Version:     v2Version,
			Start:       start,
			Count:       segBlocks,
			FrameBlocks: 8,
			Tables: map[string]string{
				"bodies":      bodyName,
				"state_roots": rootName,
			},
		}
		if i < baseSegments {
			if err := publishV2Manifest(base, manifests[i]); err != nil {
				b.Fatal(err)
			}
		}
	}

	store, err := openV2Store(dir)
	if err != nil {
		b.Fatal(err)
	}
	defer store.Close()
	extra := make([]map[string]*v2SegmentReader, 4)
	for j := 0; j < 4; j++ {
		extra[j], err = openV2ManifestReaders(base, manifests[baseSegments+j])
		if err != nil {
			b.Fatal(err)
		}
		defer closeV2SegmentReaders(extra[j])
	}
	baseSegmentsSnapshot := make(map[string][]*v2SegmentReader, len(store.segments))
	for kind, segs := range store.segments {
		baseSegmentsSnapshot[kind] = append([]*v2SegmentReader(nil), segs...)
	}
	baseDictSnapshot := make(map[uint32]v2RegisteredDictionary, len(store.dictRegistry))
	for id, entry := range store.dictRegistry {
		baseDictSnapshot[id] = entry
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		store.tail = 0
		store.coverage = baseSegments * segBlocks
		for kind, segs := range baseSegmentsSnapshot {
			store.segments[kind] = append([]*v2SegmentReader(nil), segs...)
		}
		clear(store.dictRegistry)
		for id, entry := range baseDictSnapshot {
			store.dictRegistry[id] = entry
		}
		b.StartTimer()
		for j := 0; j < 4; j++ {
			if err := store.installManifestReaders(manifests[baseSegments+j], extra[j]); err != nil {
				b.Fatal(err)
			}
		}
		if _, _, err := store.dropExpiredSegmentsLocked(4 * segBlocks); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	// Restore base snapshot so defer store.Close() closes base segments cleanly.
	for kind, segs := range baseSegmentsSnapshot {
		store.segments[kind] = segs
	}
}

func BenchmarkV2ConcurrentReadUnderMutations(b *testing.B) {
	dir := b.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()

	const (
		segBlocks = 16
		total     = 16 * segBlocks
	)
	auditSeedFreezerV1(&testing.T{}, f, total)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: segBlocks,
		FrameBlocks:   8,
		Online:        true,
	}); err != nil {
		b.Fatal(err)
	}

	// Background goroutine periodically takes f.v2Mu.Lock() simulating segment
	// install / expiry publication while parallel readers read across segments.
	stop := make(chan struct{})
	var bg sync.WaitGroup
	bg.Add(1)
	go func() {
		defer bg.Done()
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				f.v2Mu.Lock()
				f.v2Mu.Unlock()
			}
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	var counter atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := counter.Add(1) % total
			if _, err := f.Ancient("bodies", n); err != nil {
				b.Error(fmt.Errorf("Ancient(%d): %w", n, err))
				return
			}
		}
	})
	b.StopTimer()
	close(stop)
	bg.Wait()
}
