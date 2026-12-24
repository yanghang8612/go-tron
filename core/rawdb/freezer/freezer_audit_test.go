package freezer

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func auditTableConfigs() map[string]TableConfig {
	return map[string]TableConfig{
		"bodies":      {NoSnappy: false, Prunable: true},
		"tx_infos":    {NoSnappy: false, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
}

func auditBodyPayload(n uint64) []byte {
	// Rich repeatable structure (>4 KiB/row so 16-block segments exceed 64 KiB
	// and train a real Zstd bodies dictionary via v2CodecBodiesTrainedDict).
	var hdr [16]byte
	binary.BigEndian.PutUint64(hdr[:8], n)
	binary.BigEndian.PutUint64(hdr[8:], n*0x9e3779b97f4a7c15)
	buf := make([]byte, 0, 6144)
	buf = append(buf, "gtron-canonical-block-header-"...)
	buf = append(buf, hdr[:]...)
	for i := 0; i < 64; i++ {
		buf = append(buf, "tx-transfer-contract-owner-41aabbccddeeff0011223344556677889900-to-41ffeeddccbbaa-"...)
		buf = append(buf, byte(n), byte(i), byte(n>>8), byte(i^int(n)))
	}
	return buf
}

func auditDirectSource(kind string, n uint64) ([]byte, error) {
	switch kind {
	case "bodies":
		return auditBodyPayload(n), nil
	case "tx_infos":
		var info [24]byte
		binary.BigEndian.PutUint64(info[:8], n)
		copy(info[8:], "tx-info-row-data")
		return info[:], nil
	case "state_roots":
		var root [32]byte
		binary.BigEndian.PutUint64(root[:8], n)
		return root[:], nil
	default:
		return nil, fmt.Errorf("unknown audit table %q", kind)
	}
}

func auditTxEntries(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
	var h [32]byte
	binary.BigEndian.PutUint64(h[:8], (number+1)<<16)
	binary.BigEndian.PutUint64(h[8:16], number*31+7)
	return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
}

// TestFreezerTruncateHeadRejectsBelowDurablePublishedV2AfterIndexFailure covers
// STORAGE-04's failed-publication window: when MigrateV2 durably publishes a V2
// manifest [0,64) and then fails BeforeTransactionIndexPublish (leaving live
// V2Coverage() == 0), TruncateHead(32) must still reject truncation below
// durable coverage 64 so reopening NewFreezer never bricks on coverage mismatch.
func TestFreezerTruncateHeadRejectsBelowDurablePublishedV2AfterIndexFailure(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	injected := errors.New("injected tx-index publish failure")
	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:                        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:                 64,
		FrameBlocks:                   8,
		Online:                        true,
		SourceHead:                    64,
		Source:                        auditDirectSource,
		TransactionIndexPrefixBits:    8,
		TransactionIndexEntries:       auditTxEntries,
		BeforeTransactionIndexPublish: func() error { return injected },
	})
	if !errors.Is(err, injected) {
		_ = f.Close()
		t.Fatalf("MigrateV2 err = %v, want %v", err, injected)
	}
	if liveCov := f.V2Coverage(); liveCov != 0 {
		_ = f.Close()
		t.Fatalf("expected live V2Coverage == 0 after failed tx-index publish, got %d", liveCov)
	}

	// Truncating below the durably published V2 manifest coverage (64) MUST fail.
	if _, err := f.TruncateHead(32); err == nil || !strings.Contains(err.Error(), "below immutable V2 coverage 64") {
		_ = f.Close()
		t.Fatalf("TruncateHead(32) = %v, want below immutable V2 coverage 64 error", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer reopen failed after rejected TruncateHead: %v", err)
	}
	defer reopened.Close()
	if reopened.V2Coverage() != 64 {
		t.Fatalf("reopened V2Coverage = %d, want 64", reopened.V2Coverage())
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
	// Publish 4 segments [0,16)..[48,64) with fused transaction index.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              64,
		Source:                  auditDirectSource,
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

// TestFreezerExpireTransactionIndexTailRetriesFailedCleanupWithoutReopen covers
// STORAGE-05's retry edge case: if unlinking obsolete .gtxi files fails after
// replacing the live store, retrying ExpireTransactionIndexTail or ExpireV2Tail
// with the same target retries orphan cleanup without reopening f.txIndex.
func TestFreezerExpireTransactionIndexTailRetriesFailedCleanupWithoutReopen(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink when running as root")
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer f.Close()

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              64,
		Source:                  auditDirectSource,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		t.Fatalf("MigrateV2: %v", err)
	}

	runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	defer os.Chmod(runsDir, 0755)
	countGTXI := func() int {
		t.Helper()
		entries, err := os.ReadDir(runsDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", runsDir, err)
		}
		n := 0
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".gtxi") {
				n++
			}
		}
		return n
	}
	if before := countGTXI(); before != 4 {
		t.Fatalf("initial .gtxi count = %d, want 4", before)
	}

	// Block unlink in txindex/runs so ExpireTransactionIndexTail(16) updates the
	// manifest and live store to tail=16, then fails orphan run cleanup.
	if err := os.Chmod(runsDir, 0500); err != nil {
		t.Fatalf("chmod 0500: %v", err)
	}
	if _, err := f.ExpireTransactionIndexTail(16); err == nil {
		t.Fatal("expected ExpireTransactionIndexTail(16) cleanup error on read-only runs dir")
	}
	if f.TransactionIndexTail() != 16 {
		t.Fatalf("TransactionIndexTail = %d, want 16", f.TransactionIndexTail())
	}
	if !f.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=true after failed cleanup")
	}
	if still := countGTXI(); still != 4 {
		t.Fatalf("expected obsolete .gtxi file to still exist on disk, got %d files", still)
	}

	f.v2Mu.RLock()
	storeBeforeRetry := f.txIndex
	run0BeforeRetry := storeBeforeRetry.runs[0]
	f.v2Mu.RUnlock()

	// Restore permissions and retry ExpireTransactionIndexTail(16): must clean
	// the obsolete run WITHOUT reopening or swapping f.txIndex.
	if err := os.Chmod(runsDir, 0755); err != nil {
		t.Fatalf("chmod 0755: %v", err)
	}
	if gotTail, err := f.ExpireTransactionIndexTail(16); err != nil || gotTail != 16 {
		t.Fatalf("retry ExpireTransactionIndexTail(16) = (%d, %v), want (16, nil)", gotTail, err)
	}
	if after := countGTXI(); after != 3 {
		t.Fatalf(".gtxi count after retry = %d, want 3", after)
	}
	if f.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=false after successful cleanup retry")
	}
	f.v2Mu.RLock()
	storeAfterRetry := f.txIndex
	run0AfterRetry := storeAfterRetry.runs[0]
	f.v2Mu.RUnlock()
	if storeAfterRetry != storeBeforeRetry || run0AfterRetry != run0BeforeRetry {
		t.Fatal("retry ExpireTransactionIndexTail(16) unnecessarily reopened f.txIndex")
	}

	// Repeat the same cleanup-failure retry via ExpireV2Tail(32).
	if err := os.Chmod(runsDir, 0500); err != nil {
		t.Fatalf("chmod 0500 for ExpireV2Tail: %v", err)
	}
	if _, newTail, _, err := f.ExpireV2Tail(32); err == nil || newTail != 32 {
		t.Fatalf("ExpireV2Tail(32) with read-only runs dir = tail=%d err=%v, want tail=32 non-nil err", newTail, err)
	}
	if !f.txIndexCleanupPending.Load() || countGTXI() != 3 {
		t.Fatalf("expected pending cleanup and 3 .gtxi files, pending=%v count=%d", f.txIndexCleanupPending.Load(), countGTXI())
	}
	f.v2Mu.RLock()
	v2StoreBeforeRetry := f.txIndex
	f.v2Mu.RUnlock()

	if err := os.Chmod(runsDir, 0755); err != nil {
		t.Fatalf("chmod 0755 after ExpireV2Tail: %v", err)
	}
	if _, newTail, removed, err := f.ExpireV2Tail(32); err != nil || newTail != 32 || removed != 0 {
		t.Fatalf("retry ExpireV2Tail(32) = tail=%d removed=%d err=%v, want 32/0/nil", newTail, removed, err)
	}
	if after := countGTXI(); after != 2 {
		t.Fatalf(".gtxi count after ExpireV2Tail retry = %d, want 2", after)
	}
	if f.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=false after ExpireV2Tail retry")
	}
	f.v2Mu.RLock()
	if f.txIndex != v2StoreBeforeRetry {
		f.v2Mu.RUnlock()
		t.Fatal("retry ExpireV2Tail(32) unnecessarily reopened f.txIndex")
	}
	f.v2Mu.RUnlock()
}

// TestFreezerExpireTransactionIndexTailRetriesFailedSyncDirWithoutReopen covers
// STORAGE-05's directory-sync retry edge case: if orphan .gtxi unlinks succeed
// and syncDir(runsDir) fails, retrying ExpireTransactionIndexTail with the same
// target (where 0 orphan files remain) MUST still force syncDir(runsDir) before
// clearing txIndexCleanupPending, without reopening f.txIndex.
func TestFreezerExpireTransactionIndexTailRetriesFailedSyncDirWithoutReopen(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer f.Close()

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              64,
		Source:                  auditDirectSource,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		t.Fatalf("MigrateV2: %v", err)
	}

	origSyncDir := transactionIndexCleanupSyncDir
	defer func() { transactionIndexCleanupSyncDir = origSyncDir }()

	injectedSyncErr := errors.New("injected runs dir fsync failure")
	var syncCalls atomic.Int32
	transactionIndexCleanupSyncDir = func(path string) error {
		syncCalls.Add(1)
		return injectedSyncErr
	}

	// First expire unlinks the obsolete [0,16) .gtxi file, then fails syncDir(runsDir).
	if _, err := f.ExpireTransactionIndexTail(16); !errors.Is(err, injectedSyncErr) {
		t.Fatalf("first ExpireTransactionIndexTail(16) err = %v, want %v", err, injectedSyncErr)
	}
	if syncCalls.Load() != 1 {
		t.Fatalf("expected 1 syncDir attempt on first expire, got %d", syncCalls.Load())
	}
	if !f.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=true after syncDir failure")
	}

	f.v2Mu.RLock()
	storeBefore := f.txIndex
	run0Before := storeBefore.runs[0]
	f.v2Mu.RUnlock()

	// Restore working syncDir with call tracking and retry the SAME target (16):
	// 0 orphan files remain on disk, yet syncDir(runsDir) MUST still execute.
	var retrySyncCalls atomic.Int32
	transactionIndexCleanupSyncDir = func(path string) error {
		retrySyncCalls.Add(1)
		return origSyncDir(path)
	}
	if tail, err := f.ExpireTransactionIndexTail(16); err != nil || tail != 16 {
		t.Fatalf("retry ExpireTransactionIndexTail(16) = (%d, %v), want (16, nil)", tail, err)
	}
	if retrySyncCalls.Load() != 1 {
		t.Fatalf("expected forced syncDir retry when 0 files remained, got %d calls", retrySyncCalls.Load())
	}
	if f.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=false after forced syncDir retry succeeded")
	}
	f.v2Mu.RLock()
	if f.txIndex != storeBefore || f.txIndex.runs[0] != run0Before {
		f.v2Mu.RUnlock()
		t.Fatal("retry ExpireTransactionIndexTail(16) unexpectedly reopened f.txIndex")
	}
	f.v2Mu.RUnlock()

	// Also verify compaction retry after a post-compaction syncDir failure when
	// only a single run remains: pre-compaction cleanup MUST force syncDir(runsDir)
	// and clear txIndexCleanupPending before returning merged=false, err=nil.
	dir2 := t.TempDir()
	f2, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer2: %v", err)
	}
	defer f2.Close()
	if _, err := f2.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              32,
		Source:                  auditDirectSource,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		t.Fatalf("MigrateV2 freezer2: %v", err)
	}
	var compactSyncCalls atomic.Int32
	transactionIndexCleanupSyncDir = func(path string) error {
		compactSyncCalls.Add(1)
		return injectedSyncErr
	}
	if _, err := f2.CompactTransactionIndexBoundedContext(context.Background(), 10000); !errors.Is(err, injectedSyncErr) {
		t.Fatalf("first compaction err = %v, want %v", err, injectedSyncErr)
	}
	if compactSyncCalls.Load() != 1 || !f2.txIndexCleanupPending.Load() {
		t.Fatalf("expected 1 failed syncDir and pending=true, got calls=%d pending=%v", compactSyncCalls.Load(), f2.txIndexCleanupPending.Load())
	}
	if !f2.HasBoundedTransactionIndexCompaction(10000) {
		t.Fatal("expected HasBoundedTransactionIndexCompaction=true while txIndexCleanupPending=true even with 1 remaining run")
	}

	var compactRetrySyncCalls atomic.Int32
	transactionIndexCleanupSyncDir = func(path string) error {
		compactRetrySyncCalls.Add(1)
		return origSyncDir(path)
	}
	merged, err := f2.CompactTransactionIndexBoundedContext(context.Background(), 10000)
	if err != nil || merged {
		t.Fatalf("retry compaction with 1 remaining run = (merged=%v, err=%v), want (false, nil)", merged, err)
	}
	if compactRetrySyncCalls.Load() != 1 {
		t.Fatalf("expected pre-compaction cleanup to force syncDir retry (1 call), got %d", compactRetrySyncCalls.Load())
	}
	if f2.txIndexCleanupPending.Load() {
		t.Fatal("expected txIndexCleanupPending=false after compaction retry synced runs dir")
	}
	if f2.HasBoundedTransactionIndexCompaction(10000) {
		t.Fatal("expected HasBoundedTransactionIndexCompaction=false after cleanup retry succeeded with 1 remaining run")
	}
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

	var firstRun *TransactionIndexRun
	for seg := uint64(0); seg < numSegs; seg++ {
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           segBlocks,
			FrameBlocks:             8,
			MaxSegments:             1,
			Online:                  true,
			SourceHead:              segBlocks * numSegs,
			Source:                  auditDirectSource,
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
		if cacheLen := f.v2.dictDecoderCacheLen(); cacheLen == 0 || cacheLen > 3 {
			t.Fatalf("dict decoder cache len = %d, want in [1, 3]", cacheLen)
		}
		// Also verify transaction index candidates resolve every segment's tx.
		entries, _ := auditTxEntries(num, nil)
		cands, err := f.TransactionIndexCandidates(entries[0].Hash)
		if err != nil || len(cands) == 0 || cands[0] != num {
			t.Fatalf("TransactionIndexCandidates(%d) = %v err=%v", num, cands, err)
		}
	}
	if builds := f.v2.dictBuilds.Load(); builds < numSegs {
		t.Fatalf("expected >= %d dictionary decoder builds across %d segments, got %d", numSegs, numSegs, builds)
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

// TestFreezerV2ExpiredPinnedReaderDoesNotRepopulateCaches covers STORAGE-09's
// late-entering pinned reader race: a reader that already pinned a segment
// before dropExpiredSegmentsLocked may still read it after expiry, but must NOT
// repopulate either store.cacheItems or store.dictItems with the retired segment.
func TestFreezerV2ExpiredPinnedReaderDoesNotRepopulateCaches(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer f.Close()
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    32,
		Source:        auditDirectSource,
	}); err != nil {
		t.Fatalf("MigrateV2: %v", err)
	}

	f.v2Mu.Lock()
	store := f.v2
	seg0 := store.segments["bodies"][0]
	if seg0.dictionaryID == 0 {
		f.v2Mu.Unlock()
		t.Fatal("expected dictionary-compressed bodies segment")
	}
	seg0.pin()
	removed, _, err := store.dropExpiredSegmentsLocked(16)
	f.v2Mu.Unlock()
	if err != nil {
		seg0.unpin()
		t.Fatalf("dropExpiredSegmentsLocked: %v", err)
	}
	if !seg0.expired.Load() {
		seg0.unpin()
		t.Fatal("expected expired flag set on removed segment")
	}

	// Simulate an already-pinned reader entering readFrame / acquireDictDecoder
	// AFTER dropExpiredSegmentsLocked has already incremented eviction gens.
	frame, err := store.readFrame(seg0, 0)
	if err != nil || frame == nil || len(frame.records) == 0 {
		seg0.unpin()
		t.Fatalf("pinned readFrame on expired segment failed: frame=%v err=%v", frame, err)
	}
	bounds := frame.records[0]
	if !bytes.Equal(frame.data[bounds.start:bounds.end], auditBodyPayload(0)) {
		seg0.unpin()
		t.Fatal("pinned readFrame payload mismatch")
	}

	store.cacheMu.Lock()
	_, frameCached := store.cacheItems[v2FrameKey{segment: seg0, frame: 0}]
	store.cacheMu.Unlock()
	if frameCached {
		seg0.unpin()
		t.Fatal("expired segment frame repopulated store.cacheItems")
	}

	store.dictMu.Lock()
	_, dictCached := store.dictItems[seg0]
	store.dictMu.Unlock()
	if dictCached {
		seg0.unpin()
		t.Fatal("expired segment dictionary repopulated store.dictItems")
	}

	seg0.unpin()
	for _, r := range removed {
		_ = r.Close()
	}
}

// TestFreezerClosedGuardsRejectAllV2MutationsAndDirectRecovery covers STORAGE-10:
// after Close(), every V2/tx-index mutation entry point (including direct
// MigrateV2 recovery of a published manifest) returns errClosed and leaves
// f.v2 and f.txIndex nil.
func TestFreezerClosedGuardsRejectAllV2MutationsAndDirectRecovery(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	directSrc := func(kind string, number uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(number), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", number)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], number)
			return r[:], nil
		}
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
		SourceHead:              16,
		Source:                  directSrc,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    32,
		Source:        directSrc,
	}); !errors.Is(err, errClosed) {
		t.Fatalf("closed direct MigrateV2 = %v, want errClosed", err)
	}
	if err := f.PublishTransactionIndexRun(TransactionIndexBuildResult{}); !errors.Is(err, errClosed) {
		t.Fatalf("closed PublishTransactionIndexRun = %v, want errClosed", err)
	}
	if _, err := f.CompactTransactionIndexBoundedContext(context.Background(), 1000); !errors.Is(err, errClosed) {
		t.Fatalf("closed CompactTransactionIndexBoundedContext = %v, want errClosed", err)
	}
	if _, err := f.TruncateHead(16); !errors.Is(err, errClosed) {
		t.Fatalf("closed TruncateHead = %v, want errClosed", err)
	}
	if _, _, _, err := f.ExpireV2Tail(16); !errors.Is(err, errClosed) {
		t.Fatalf("closed ExpireV2Tail = %v, want errClosed", err)
	}
	if err := f.AdvanceExpiredV2Range(16, 32); !errors.Is(err, errClosed) {
		t.Fatalf("closed AdvanceExpiredV2Range = %v, want errClosed", err)
	}
	if _, err := f.ExpireTransactionIndexTail(16); !errors.Is(err, errClosed) {
		t.Fatalf("closed ExpireTransactionIndexTail = %v, want errClosed", err)
	}

	f.v2Mu.RLock()
	v2After, txAfter := f.v2, f.txIndex
	f.v2Mu.RUnlock()
	if v2After != nil || txAfter != nil {
		t.Fatalf("closed freezer attached leaked stores: v2=%v txIndex=%v", v2After, txAfter)
	}
}

// TestFreezerAncientRangeUnpinsOnPanic covers STORAGE-10: a recovered panic
// inside readPinnedRange must still unpin leasedStore and every pinned segment.
func TestFreezerAncientRangeUnpinsOnPanic(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer: %v", err)
	}
	defer f.Close()
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    32,
		Source:        auditDirectSource,
	}); err != nil {
		t.Fatalf("MigrateV2: %v", err)
	}

	f.v2Mu.RLock()
	store := f.v2
	seg0 := store.segments["bodies"][0]
	f.v2Mu.RUnlock()

	storeRefsBefore := store.refs.Load()
	segRefsBefore := seg0.refs.Load()
	origFrameBlocks := seg0.frameBlocks
	seg0.frameBlocks = 0 // triggers divide-by-zero panic inside readPinnedRange

	var panicked any
	func() {
		defer func() {
			panicked = recover()
			seg0.frameBlocks = origFrameBlocks
		}()
		_, _ = f.AncientRange("bodies", 0, 4, 0)
	}()
	if panicked == nil {
		t.Fatal("expected panic inside readPinnedRange")
	}
	if got := store.refs.Load(); got != storeRefsBefore {
		t.Fatalf("store.refs leaked on AncientRange panic: got %d, want %d", got, storeRefsBefore)
	}
	if got := seg0.refs.Load(); got != segRefsBefore {
		t.Fatalf("seg0.refs leaked on AncientRange panic: got %d, want %d", got, segRefsBefore)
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
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    64,
		Source:        auditDirectSource,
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

	// (b) Concurrent Ancient / AncientRange / MigrateV2 / ExpireV2Tail / Close
	// stress test under -race. Only errOutOfBounds and errClosed are accepted
	// (never os.ErrClosed), range lengths and payloads are verified strictly
	// against the known head before Close, and Close() deterministically
	// overlaps actively executing migrations and expiries.
	dir2 := t.TempDir()
	f2, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("open freezer2: %v", err)
	}
	const stressBlocks = uint64(256)
	f2.v2Mu.Lock()
	f2.v2.dictLimit = 2
	f2.v2Mu.Unlock()

	closeEntering := make(chan struct{})
	var closeHookOnce sync.Once
	f2.testBeforeCloseLock = func() {
		closeHookOnce.Do(func() { close(closeEntering) })
	}

	var stop atomic.Bool
	var closing atomic.Bool
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		workerID := worker
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				n := uint64((workerID*17 + int(time.Now().UnixNano())) % int(stressBlocks))
				data, err := f2.Ancient("bodies", n)
				if err == nil && !bytes.Equal(data, auditBodyPayload(n)) {
					t.Errorf("worker %d Ancient(%d) corrupted payload", workerID, n)
					return
				}
				if err != nil && !errors.Is(err, errOutOfBounds) && !errors.Is(err, errClosed) {
					t.Errorf("worker %d Ancient(%d) unexpected err: %v", workerID, n, err)
					return
				}
				if workerID%2 == 0 {
					items, rErr := f2.AncientRange("bodies", n, 6, 1<<20)
					if rErr == nil {
						wantLen := 6
						if rem := int(stressBlocks - n); rem < wantLen {
							wantLen = rem
						}
						if len(items) == 0 || len(items) > wantLen {
							t.Errorf("worker %d AncientRange(%d) invalid len=%d (want in [1,%d])", workerID, n, len(items), wantLen)
							return
						}
						for idx, item := range items {
							if !bytes.Equal(item, auditBodyPayload(n+uint64(idx))) {
								t.Errorf("worker %d AncientRange(%d)[%d] corrupted payload", workerID, n, idx)
								return
							}
						}
					} else if !errors.Is(rErr, errOutOfBounds) && !errors.Is(rErr, errClosed) {
						t.Errorf("worker %d AncientRange(%d) unexpected err: %v", workerID, n, rErr)
						return
					}
				}
			}
		}()
	}

	// Concurrently migrate segments online and expire leading segments while
	// readers hammer Ancient & AncientRange. Signal from inside seg 3's active
	// Progress("complete") callback (while MigrateV2 still holds v2BuildMu) so
	// Close() overlaps seg 3's active MigrateV2, and synchronize seg 3's
	// subsequent ExpireV2Tail/seg 4 MigrateV2 strictly after Close() completes
	// so errClosed is observed deterministically without timing guesses.
	inSeg3Callback := make(chan struct{})
	resumeSeg3Callback := make(chan struct{})
	closeCompleted := make(chan struct{})
	var sawClosedMutation atomic.Bool
	mutDone := make(chan error, 1)
	go func() {
		for seg := uint64(0); seg < 16; seg++ {
			var progressFn func(V2MigrationProgress)
			if seg == 3 {
				progressFn = func(p V2MigrationProgress) {
					if p.Stage == "complete" {
						close(inSeg3Callback)
						<-resumeSeg3Callback
					}
				}
			}
			if _, err := f2.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				MaxSegments:   1,
				Online:        true,
				SourceHead:    stressBlocks,
				Source:        auditDirectSource,
				Progress:      progressFn,
			}); err != nil {
				if errors.Is(err, errClosed) {
					sawClosedMutation.Store(true)
					mutDone <- nil
					return
				}
				mutDone <- fmt.Errorf("stress MigrateV2 seg %d: %w", seg, err)
				return
			}
			if seg == 3 {
				<-closeCompleted
			}
			if seg >= 2 {
				if _, _, _, err := f2.ExpireV2Tail((seg - 1) * 16); err != nil {
					if errors.Is(err, errClosed) {
						sawClosedMutation.Store(true)
						mutDone <- nil
						return
					}
					mutDone <- fmt.Errorf("stress ExpireV2Tail seg %d: %w", seg, err)
					return
				}
			}
		}
		mutDone <- nil
	}()

	// Wait until seg 2 has migrated + expired and seg 3 is actively inside
	// MigrateV2 holding v2BuildMu; launch Close() while seg 3 is paused in its
	// callback, resume seg 3 so Close() completes, then unblock post-close
	// mutation attempts so errClosed is deterministically verified.
	var (
		mutatorJoined bool
		mErr          error
		closeErr      error
	)
	select {
	case <-inSeg3Callback:
		closing.Store(true)
		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- f2.Close()
		}()
		// Wait until Close() has deterministically entered its v2BuildMu.Lock()
		// acquisition path, then verify it stays blocked while seg 3 holds it.
		select {
		case <-closeEntering:
		case err := <-closeErrCh:
			close(resumeSeg3Callback)
			close(closeCompleted)
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Close() returned before lock-entry hook while seg 3 MigrateV2 held v2BuildMu: %v", err)
		case <-time.After(5 * time.Second):
			close(resumeSeg3Callback)
			close(closeCompleted)
			stop.Store(true)
			wg.Wait()
			t.Fatal("timed out waiting for Close() to enter v2BuildMu.Lock")
		}
		if f2.v2BuildMu.TryLock() {
			f2.v2BuildMu.Unlock()
			close(resumeSeg3Callback)
			close(closeCompleted)
			stop.Store(true)
			wg.Wait()
			t.Fatal("expected v2BuildMu to remain held by seg 3 MigrateV2 during Progress(complete)")
		}
		runtime.Gosched()
		select {
		case err := <-closeErrCh:
			close(resumeSeg3Callback)
			close(closeCompleted)
			stop.Store(true)
			wg.Wait()
			t.Fatalf("Close() returned prematurely while seg 3 MigrateV2 held v2BuildMu: %v", err)
		case <-time.After(25 * time.Millisecond):
		}
		close(resumeSeg3Callback)
		closeErr = <-closeErrCh
		close(closeCompleted)
	case mErr = <-mutDone:
		mutatorJoined = true
		closing.Store(true)
		close(resumeSeg3Callback)
		close(closeCompleted)
		closeErr = f2.Close()
		if mErr != nil {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("mutator failed before Close race: %v", mErr)
		}
	}
	if !mutatorJoined {
		mErr = <-mutDone
	}
	stop.Store(true)
	wg.Wait()
	if closeErr != nil {
		t.Fatalf("stress Close: %v", closeErr)
	}
	if mErr != nil {
		t.Fatalf("stress mutator error: %v", mErr)
	}
	if !sawClosedMutation.Load() {
		t.Fatal("expected Close() to overlap active mutations and cause a subsequent MigrateV2/ExpireV2Tail to observe errClosed")
	}
	f2.v2Mu.RLock()
	leakedV2, leakedTx := f2.v2, f2.txIndex
	f2.v2Mu.RUnlock()
	if leakedV2 != nil || leakedTx != nil {
		t.Fatalf("closed freezer retains stores after Close race: v2=%v tx=%v", leakedV2, leakedTx)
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
			for _, seg := range segs {
				seg.expired.Store(false)
			}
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
		initSegs  = 16
		extraSegs = 8
		initTotal = initSegs * segBlocks
	)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: segBlocks,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    initTotal,
		Source:        auditDirectSource,
	}); err != nil {
		b.Fatal(err)
	}

	// Pre-build extra dictionary-compressed segments on disk so the background
	// mutator performs real V2 segment installs and leading-segment expiries
	// under f.v2Mu.Lock() while parallel readers hammer retained middle segments.
	base := filepath.Join(dir, "v2")
	readBody := func(n uint64) ([]byte, error) { return auditBodyPayload(n), nil }
	readInfo := func(n uint64) ([]byte, error) {
		var info [24]byte
		binary.BigEndian.PutUint64(info[:8], n)
		copy(info[8:], "tx-info-row-data")
		return info[:], nil
	}
	readRoot := func(n uint64) ([]byte, error) {
		var r [32]byte
		binary.BigEndian.PutUint64(r[:8], n)
		return r[:], nil
	}
	extraManifests := make([]v2Manifest, extraSegs)
	for j := 0; j < extraSegs; j++ {
		start := initTotal + uint64(j)*segBlocks
		name := v2SegmentName(start, segBlocks)
		if err := writeV2TableSegment(filepath.Join(base, "bodies", name), "bodies", start, segBlocks, 8, readBody, readBody); err != nil {
			b.Fatal(err)
		}
		if err := writeV2Segment(filepath.Join(base, "tx_infos", name), start, segBlocks, 8, readInfo); err != nil {
			b.Fatal(err)
		}
		if err := writeV2Segment(filepath.Join(base, "state_roots", name), start, segBlocks, 8, readRoot); err != nil {
			b.Fatal(err)
		}
		extraManifests[j] = v2Manifest{
			Version:     v2Version,
			Start:       start,
			Count:       segBlocks,
			FrameBlocks: 8,
			Tables: map[string]string{
				"bodies":      name,
				"tx_infos":    name,
				"state_roots": name,
			},
		}
	}

	// Retained read window [readStart, initTotal) is never expired by the
	// background mutator, which cycles real install + expiry on [0, readStart)
	// and [initTotal, initTotal+extraSegs*segBlocks).
	const readStart = extraSegs * segBlocks
	const readSpan = initTotal - readStart

	stop := make(chan struct{})
	var mutations atomic.Uint64
	var mutErr atomic.Value
	var bg sync.WaitGroup
	bg.Add(1)
	go func() {
		defer bg.Done()
		f.v2Mu.RLock()
		store := f.v2
		f.v2Mu.RUnlock()
		var baseLeadManifests []v2Manifest
		for j := 0; j < extraSegs; j++ {
			start := uint64(j) * segBlocks
			name := v2SegmentName(start, segBlocks)
			baseLeadManifests = append(baseLeadManifests, v2Manifest{
				Version:     v2Version,
				Start:       start,
				Count:       segBlocks,
				FrameBlocks: 8,
				Tables: map[string]string{
					"bodies":      name,
					"tx_infos":    name,
					"state_roots": name,
				},
			})
		}

		ticker := time.NewTicker(500 * time.Microsecond)
		defer ticker.Stop()
		installed := 0
		expired := 0
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				if installed < extraSegs {
					m := extraManifests[installed]
					readers, err := openV2ManifestReaders(base, m)
					if err != nil {
						mutErr.Store(err)
						return
					}
					f.v2Mu.Lock()
					err = store.installManifestReaders(m, readers)
					f.v2Mu.Unlock()
					if err != nil {
						closeV2SegmentReaders(readers)
						mutErr.Store(err)
						return
					}
					installed++
					mutations.Add(1)
				} else if expired < extraSegs {
					targetTail := uint64(expired+1) * segBlocks
					f.v2Mu.Lock()
					removed, _, err := store.dropExpiredSegmentsLocked(targetTail)
					if err == nil {
						f.v2Tail.Store(store.tail)
					}
					f.v2Mu.Unlock()
					if err != nil {
						mutErr.Store(err)
						return
					}
					for _, r := range removed {
						_ = r.Close()
					}
					expired++
					mutations.Add(1)
				} else {
					// Reset trailing and leading cycles with freshly opened readers
					// so sustained benchmark runs continuously execute real mutations.
					leadReaders := make([]map[string]*v2SegmentReader, extraSegs)
					for j, m := range baseLeadManifests {
						r, err := openV2ManifestReaders(base, m)
						if err != nil {
							for k := 0; k < j; k++ {
								closeV2SegmentReaders(leadReaders[k])
							}
							mutErr.Store(err)
							return
						}
						leadReaders[j] = r
					}
					f.v2Mu.Lock()
					for j := 0; j < extraSegs; j++ {
						if err := store.validateAndRegisterDictionariesLocked(leadReaders[j]); err != nil {
							f.v2Mu.Unlock()
							for k := 0; k < extraSegs; k++ {
								closeV2SegmentReaders(leadReaders[k])
							}
							mutErr.Store(err)
							return
						}
					}
					var dropped []*v2SegmentReader
					for kind, segs := range store.segments {
						keep := make([]*v2SegmentReader, 0, initSegs)
						for j := 0; j < extraSegs; j++ {
							keep = append(keep, leadReaders[j][kind])
						}
						for _, seg := range segs {
							if seg.start >= initTotal {
								seg.expired.Store(true)
								dropped = append(dropped, seg)
							} else {
								keep = append(keep, seg)
							}
						}
						store.segments[kind] = keep
					}
					store.tail = 0
					f.v2Tail.Store(0)
					store.coverage = initTotal
					store.unregisterDictionariesLocked(dropped)
					droppedSet := make(map[*v2SegmentReader]struct{}, len(dropped))
					for _, seg := range dropped {
						droppedSet[seg] = struct{}{}
					}
					store.evictSegmentCache(droppedSet)
					f.v2Mu.Unlock()
					for _, r := range dropped {
						_ = r.Close()
					}
					installed = 0
					expired = 0
					mutations.Add(1)
				}
			}
		}
	}()

	b.ReportAllocs()
	b.ResetTimer()
	var counter atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := readStart + counter.Add(1)%readSpan
			if _, err := f.Ancient("bodies", n); err != nil {
				b.Error(fmt.Errorf("Ancient(%d): %w", n, err))
				return
			}
		}
	})
	b.StopTimer()
	close(stop)
	bg.Wait()
	if errVal := mutErr.Load(); errVal != nil {
		b.Fatalf("background V2 mutation failed: %v", errVal)
	}
	b.ReportMetric(float64(mutations.Load()), "v2-mutations")
}

func TestPublishTransactionIndexRunRequiresRunsSyncDir(t *testing.T) {
	dir := t.TempDir()
	runPath := TransactionIndexRunPath(dir, 0, 16)
	res, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
		PrefixBits: AdaptiveTransactionIndexPrefixBits(16, 8),
		StartBlock: 0,
		EndBlock:   16,
		Iterate: func(yield func(TransactionIndexEntry) error) error {
			for n := uint64(0); n < 16; n++ {
				var hash [32]byte
				binary.BigEndian.PutUint64(hash[24:], n+1)
				if err := yield(TransactionIndexEntry{
					Hash:     hash,
					Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
				}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatalf("BuildTransactionIndexRun: %v", err)
	}

	origSync := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origSync }()

	runsDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory))
	syncFail := errors.New("injected PublishTransactionIndexRun runs syncDir failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == runsDir {
			return syncFail
		}
		return origSync(name)
	}

	if err := PublishTransactionIndexRun(dir, res); !errors.Is(err, syncFail) {
		t.Fatalf("PublishTransactionIndexRun err=%v, want %v", err, syncFail)
	}
	manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	if _, statErr := os.Stat(manifestPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("tx-index manifest must not exist when runs syncDir fails, stat err=%v", statErr)
	}

	synced := make(map[string]int)
	v2ReconcileSyncDir = func(name string) error {
		synced[filepath.Clean(name)]++
		return origSync(name)
	}
	if err := PublishTransactionIndexRun(dir, res); err != nil {
		t.Fatalf("PublishTransactionIndexRun retry: %v", err)
	}
	if synced[runsDir] == 0 {
		t.Fatalf("expected PublishTransactionIndexRun to sync %s, synced=%v", runsDir, synced)
	}
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatalf("OpenTransactionIndexStore: %v", err)
	}
	defer store.Close()
	if store.Coverage() != 16 {
		t.Fatalf("store.Coverage()=%d, want 16", store.Coverage())
	}
}

func TestStandaloneCompactTransactionIndexRebuildsStaleUncommittedMergeRun(t *testing.T) {
	dir := t.TempDir()
	makeHash := func(tag byte, n uint64) [32]byte {
		var h [32]byte
		h[0] = tag
		h[1] = byte(n)
		binary.BigEndian.PutUint64(h[24:], n+1)
		return h
	}
	buildRun := func(path string, tag byte, start, end uint64, prefixBits uint32) TransactionIndexBuildResult {
		t.Helper()
		res, err := BuildTransactionIndexRun(path, TransactionIndexBuildOptions{
			PrefixBits: prefixBits,
			StartBlock: start,
			EndBlock:   end,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for n := start; n < end; n++ {
					if err := yield(TransactionIndexEntry{
						Hash:     makeHash(tag, n),
						Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
					}); err != nil {
						return err
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("BuildTransactionIndexRun(%s): %v", path, err)
		}
		return res
	}

	left := buildRun(TransactionIndexRunPath(dir, 0, 8), 0xBB, 0, 8, AdaptiveTransactionIndexPrefixBits(8, 8))
	right := buildRun(TransactionIndexRunPath(dir, 8, 16), 0xBB, 8, 16, AdaptiveTransactionIndexPrefixBits(8, 8))
	if err := PublishTransactionIndexRun(dir, left); err != nil {
		t.Fatalf("publish left: %v", err)
	}
	if err := PublishTransactionIndexRun(dir, right); err != nil {
		t.Fatalf("publish right: %v", err)
	}

	// Pre-plant a valid uncommitted merged run for [0,16) with IDENTICAL
	// metadata (StartBlock=0, EndBlock=16, PrefixBits, Rows=16) and valid CRC,
	// but containing STALE hashes (tag 0xAA).
	leftRun, err := OpenTransactionIndexRun(left.Path)
	if err != nil {
		t.Fatalf("open left: %v", err)
	}
	rightRun, err := OpenTransactionIndexRun(right.Path)
	if err != nil {
		_ = leftRun.Close()
		t.Fatalf("open right: %v", err)
	}
	mergedBits := mergedTransactionIndexPrefixBits(leftRun, rightRun)
	_ = leftRun.Close()
	_ = rightRun.Close()
	buildRun(TransactionIndexRunPath(dir, 0, 16), 0xAA, 0, 16, mergedBits)

	res, obsolete, merged, err := CompactTransactionIndexTail(dir)
	if err != nil || !merged || res.StartBlock != 0 || res.EndBlock != 16 || res.Rows != 16 || len(obsolete) != 2 {
		t.Fatalf("CompactTransactionIndexTail = res=%+v obsolete=%v merged=%v err=%v", res, obsolete, merged, err)
	}

	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatalf("OpenTransactionIndexStore: %v", err)
	}
	defer store.Close()
	if len(store.runs) != 1 || store.Coverage() != 16 {
		t.Fatalf("store runs=%d coverage=%d, want 1/16", len(store.runs), store.Coverage())
	}
	for n := uint64(0); n < 16; n++ {
		wantLoc := transactionLocationMarker | n<<transactionLocationOrdinalBits
		gotNew, err := store.Candidates(makeHash(0xBB, n))
		if err != nil || len(gotNew) != 1 || gotNew[0] != wantLoc {
			t.Fatalf("new hash[%d] candidates=%v err=%v, want [%d]", n, gotNew, err, wantLoc)
		}
		gotStale, err := store.Candidates(makeHash(0xAA, n))
		if err != nil || len(gotStale) != 0 {
			t.Fatalf("stale uncommitted merged run hash[%d] leaked: candidates=%v err=%v", n, gotStale, err)
		}
	}
}

func TestTxIndexOrphanCleanupSyncsManifestDirBeforeUnlink(t *testing.T) {
	dir := t.TempDir()
	buildRun := func(start, end uint64) TransactionIndexBuildResult {
		t.Helper()
		res, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: AdaptiveTransactionIndexPrefixBits(end-start, 8),
			StartBlock: start,
			EndBlock:   end,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for n := start; n < end; n++ {
					var h [32]byte
					binary.BigEndian.PutUint64(h[24:], n+1)
					if err := yield(TransactionIndexEntry{
						Hash:     h,
						Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
					}); err != nil {
						return err
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("BuildTransactionIndexRun [%d,%d): %v", start, end, err)
		}
		return res
	}

	if err := PublishTransactionIndexRun(dir, buildRun(0, 16)); err != nil {
		t.Fatalf("publish [0,16): %v", err)
	}
	if err := PublishTransactionIndexRun(dir, buildRun(16, 32)); err != nil {
		t.Fatalf("publish [16,32): %v", err)
	}
	if _, _, merged, err := CompactTransactionIndexTail(dir); err != nil || !merged {
		t.Fatalf("CompactTransactionIndexTail merged=%v err=%v", merged, err)
	}
	// CompactTransactionIndexTail leaves obsolete runs [0,16) and [16,32) on disk.
	orphanPath := TransactionIndexRunPath(dir, 0, 16)
	if _, err := os.Stat(orphanPath); err != nil {
		t.Fatalf("expected orphan run %s to exist before cleanup: %v", orphanPath, err)
	}

	// Open a store that ALREADY matches the durable manifest so cleanup tests
	// the isolated pre-unlink barrier rather than stale-store reconciliation.
	store, err := OpenTransactionIndexStore(dir)
	if err != nil {
		t.Fatalf("OpenTransactionIndexStore: %v", err)
	}
	defer store.Close()

	origReconcile := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origReconcile }()

	txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
	syncFail := errors.New("injected isolated orphan cleanup tx-index sync failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == txDir {
			return syncFail
		}
		return origReconcile(name)
	}
	if _, err := cleanupUnreferencedTransactionIndexRuns(dir, store); !errors.Is(err, syncFail) {
		t.Fatalf("cleanupUnreferencedTransactionIndexRuns with failing tx-index sync err=%v, want %v", err, syncFail)
	}
	if _, statErr := os.Stat(orphanPath); statErr != nil {
		t.Fatalf("orphan %s unlinked despite failing pre-unlink manifest dir sync: %v", orphanPath, statErr)
	}

	syncedBeforeUnlink := false
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == txDir {
			if _, statErr := os.Stat(orphanPath); statErr == nil {
				syncedBeforeUnlink = true
			}
		}
		return origReconcile(name)
	}
	res, err := cleanupUnreferencedTransactionIndexRuns(dir, store)
	if err != nil || res.Files != 2 {
		t.Fatalf("cleanupUnreferencedTransactionIndexRuns after sync cleared = %+v err=%v, want 2 files", res, err)
	}
	if !syncedBeforeUnlink {
		t.Fatal("expected tx-index/ manifest dir sync to execute BEFORE unlinking orphan run")
	}
	if _, statErr := os.Stat(orphanPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("orphan %s remained after clean orphan cleanup: stat err=%v", orphanPath, statErr)
	}
}

func TestNewFreezerRejectsRetainedV2MissingConfiguredTable(t *testing.T) {
	dir := t.TempDir()
	twoTables := map[string]TableConfig{
		"bodies":      {NoSnappy: false, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	f2, err := NewFreezer(dir, "", false, 2049, twoTables)
	if err != nil {
		t.Fatalf("NewFreezer(2 tables): %v", err)
	}
	if _, err := f2.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    16,
		Source: func(kind string, number uint64) ([]byte, error) {
			if kind == "bodies" {
				return auditBodyPayload(number), nil
			}
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], number)
			return r[:], nil
		},
	}); err != nil {
		_ = f2.Close()
		t.Fatalf("direct MigrateV2(2 tables): %v", err)
	}
	if err := f2.Close(); err != nil {
		t.Fatalf("Close(2 tables): %v", err)
	}

	// Reopening with 3 configured tables (+tx_infos) MUST fail closed instead
	// of advancing tx_infos's AncientCount to 16 via global V2 coverage.
	if f3, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); err == nil || !strings.Contains(err.Error(), "missing configured table tx_infos") {
		if f3 != nil {
			_ = f3.Close()
		}
		t.Fatalf("NewFreezer(3 tables over 2-table V2) err=%v, want missing configured table tx_infos", err)
	}

	// Verify FLOCK was released on failure by reopening cleanly with the 2-table set.
	reopened, err := NewFreezer(dir, "", false, 2049, twoTables)
	if err != nil {
		t.Fatalf("reopen NewFreezer(2 tables): %v", err)
	}
	defer reopened.Close()
	if reopened.V2Coverage() != 16 {
		t.Fatalf("reopened V2Coverage=%d, want 16", reopened.V2Coverage())
	}

	// Also verify a fully expired 3-table store (tail == coverage == 16) opens cleanly.
	dirExp := t.TempDir()
	fExp, err := NewFreezer(dirExp, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer(expired): %v", err)
	}
	if err := fExp.AdvanceExpiredV2Range(0, 16); err != nil {
		_ = fExp.Close()
		t.Fatalf("AdvanceExpiredV2Range(0,16): %v", err)
	}
	if err := fExp.Close(); err != nil {
		t.Fatalf("Close(expired): %v", err)
	}
	reopenedExp, err := NewFreezer(dirExp, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen fully expired 3-table freezer: %v", err)
	}
	defer reopenedExp.Close()
	for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
		cnt, err := reopenedExp.AncientCount(kind)
		if err != nil || cnt != 16 {
			t.Fatalf("fully expired AncientCount(%s)=%d err=%v, want 16/nil", kind, cnt, err)
		}
	}
}

func TestNewFreezerSyncsParentDirsForNewlyCreatedAncientRootAndAncestors(t *testing.T) {
	t.Run("nestedNewAncestorsFailCleanupAndRetryInOrder", func(t *testing.T) {
		root := t.TempDir()
		level1 := filepath.Join(root, "level1")
		level2 := filepath.Join(level1, "level2")
		ancient := filepath.Join(level2, "ancient")

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		// 1. Failing parent sync on the pre-existing ancestor root must abort
		// NewFreezer and clean up the newly created empty ancestor tree.
		rootFail := errors.New("injected root parent dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(root) {
				return rootFail
			}
			return origSync(name)
		}
		if f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs()); !errors.Is(err, rootFail) {
			if f != nil {
				_ = f.Close()
			}
			t.Fatalf("NewFreezer with root parent sync failure err=%v, want %v", err, rootFail)
		}
		if _, statErr := os.Stat(level1); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected failed nested NewFreezer to clean up %s: stat err=%v", level1, statErr)
		}

		// 2. Failing parent sync on intermediate newly created directory level1
		// must also abort and clean up so retry establishes the full chain.
		l1Fail := errors.New("injected level1 parent dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(level1) {
				return l1Fail
			}
			return origSync(name)
		}
		if f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs()); !errors.Is(err, l1Fail) {
			if f != nil {
				_ = f.Close()
			}
			t.Fatalf("NewFreezer with level1 sync failure err=%v, want %v", err, l1Fail)
		}
		if _, statErr := os.Stat(level1); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected failed level1 sync to clean up %s: stat err=%v", level1, statErr)
		}

		// 3. Clear fault: retry must sync root -> level1 -> level2 -> ancient in order
		// strictly BEFORE FLOCK or any table file is created.
		var syncedBeforeFlock []string
		flockPath := filepath.Join(ancient, "FLOCK")
		atomicRenameSyncDir = func(name string) error {
			if _, statErr := os.Stat(flockPath); errors.Is(statErr, os.ErrNotExist) {
				syncedBeforeFlock = append(syncedBeforeFlock, filepath.Clean(name))
			}
			return origSync(name)
		}
		f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("retry NewFreezer after clearing sync fault: %v", err)
		}
		defer f.Close()

		wantOrder := []string{
			filepath.Clean(root),
			filepath.Clean(level1),
			filepath.Clean(level2),
			filepath.Clean(ancient),
		}
		pos := 0
		for _, dir := range syncedBeforeFlock {
			if pos < len(wantOrder) && dir == wantOrder[pos] {
				pos++
			}
		}
		if pos != len(wantOrder) {
			t.Fatalf("expected parent-before-child sync order %v strictly before FLOCK, got syncedBeforeFlock=%v", wantOrder, syncedBeforeFlock)
		}
	})

	t.Run("preExistingFreshRootWithoutFlockSyncsParent", func(t *testing.T) {
		parent := t.TempDir()
		ancient := filepath.Join(parent, "ancient")
		if err := os.MkdirAll(ancient, 0755); err != nil {
			t.Fatal(err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		parentFail := errors.New("injected pre-existing root parent sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(parent) {
				return parentFail
			}
			return origSync(name)
		}
		if f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs()); !errors.Is(err, parentFail) {
			if f != nil {
				_ = f.Close()
			}
			t.Fatalf("NewFreezer on fresh pre-existing dir err=%v, want %v", err, parentFail)
		}
		if _, statErr := os.Stat(filepath.Join(ancient, "FLOCK")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("FLOCK created despite parent dir sync failure: err=%v", statErr)
		}

		parentSynced := false
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(parent) {
				parentSynced = true
			}
			return origSync(name)
		}
		f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("retry NewFreezer on fresh pre-existing dir: %v", err)
		}
		defer f.Close()
		if !parentSynced {
			t.Fatal("expected retry NewFreezer on fresh pre-existing dir to sync parent directory")
		}
	})
}

func TestTailOnlyTxIndexManifestPostRenameDirSyncFailureBlocksAdoptionOnRetry(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	// Advance V2 tail to 4 directly while failing tx-index manifest rename dir sync
	// AFTER tx-index/manifest.json has been renamed on disk (no runs exist).
	txIndexDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
	manifestPath := filepath.Join(txIndexDir, transactionIndexManifestName)
	origAtomic := atomicRenameSyncDir
	origReconcile := v2ReconcileSyncDir
	defer func() {
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = origReconcile
	}()

	dirSyncFail := errors.New("injected tail-only tx-index post-rename dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == txIndexDir {
			if _, statErr := os.Stat(manifestPath); statErr == nil {
				return dirSyncFail
			}
		}
		return origAtomic(name)
	}
	if err := f.AdvanceExpiredV2Range(0, 4); !errors.Is(err, dirSyncFail) {
		t.Fatalf("AdvanceExpiredV2Range(0, 4) err=%v, want %v", err, dirSyncFail)
	}
	if f.V2Tail() != 4 || f.TransactionIndexTail() != 0 {
		t.Fatalf("post-failure state: v2Tail=%d txTail=%d, want 4/0", f.V2Tail(), f.TransactionIndexTail())
	}
	// Verify tail-only manifest is now disk-visible at tail=4 with zero runs.
	m, err := readTransactionIndexManifest(txIndexDir)
	if err != nil || m.TailBlock != 4 || len(m.Runs) != 0 {
		t.Fatalf("disk manifest = %+v err=%v, want tail=4 runs=0", m, err)
	}

	// Retry ExpireTransactionIndexTail(4) while tx-index dir sync STILL fails:
	// expireTransactionIndexTail sees changed=false, but adopting the disk-ahead
	// store MUST sync tx-index/ and fail closed without advancing live txTail!
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == txIndexDir {
			return dirSyncFail
		}
		return origReconcile(name)
	}
	if _, err := f.ExpireTransactionIndexTail(4); !errors.Is(err, dirSyncFail) {
		t.Fatalf("retry ExpireTransactionIndexTail(4) while dir sync failing err=%v, want %v", err, dirSyncFail)
	}
	if f.TransactionIndexTail() != 0 || f.TransactionIndexCoverage() != 0 {
		t.Fatalf("adopted un-synced tail-only manifest: txTail=%d txCov=%d, want 0/0",
			f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}

	// Clear fault: retry syncs tx-index/ and ancient root, then installs tail=4!
	txDirSyncs := 0
	rootDirSyncs := 0
	v2ReconcileSyncDir = func(name string) error {
		switch filepath.Clean(name) {
		case txIndexDir:
			txDirSyncs++
		case filepath.Clean(dir):
			rootDirSyncs++
		}
		return origReconcile(name)
	}
	atomicRenameSyncDir = origAtomic
	if newTail, err := f.ExpireTransactionIndexTail(4); err != nil || newTail != 4 {
		t.Fatalf("clean retry ExpireTransactionIndexTail(4) = %d err=%v, want 4/nil", newTail, err)
	}
	if txDirSyncs == 0 || rootDirSyncs == 0 {
		t.Fatalf("expected tx-index and root dir syncs on adoption, got tx=%d root=%d", txDirSyncs, rootDirSyncs)
	}
	if f.TransactionIndexTail() != 4 || f.TransactionIndexCoverage() != 4 {
		t.Fatalf("post-adoption state: txTail=%d txCov=%d, want 4/4",
			f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
}

func TestDirectV2RecoveryRejectsChangedGeometryAndCopiesTablesSlice(t *testing.T) {
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	txEntries := func(n uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		h[0] = 0x77
		binary.BigEndian.PutUint64(h[24:], n)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
		}}, nil
	}

	t.Run("changedGeometryRetryFailsClosedWithoutOverlappingManifest", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		txFail := errors.New("injected fail after direct [0,16) manifest publish")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
			SourceHead:              16,
			Source:                  directSrc,
			TransactionIndexEntries: txEntries,
			BeforeTransactionIndexPublish: func() error {
				return txFail
			},
		}); !errors.Is(err, txFail) {
			_ = f.Close()
			t.Fatalf("initial direct MigrateV2 [0,16) err=%v, want %v", err, txFail)
		}
		// Manifest [0,16) is durable on disk while live f.v2 is still nil.
		// Retrying with changed SegmentBlocks=8 MUST fail closed and MUST NOT
		// publish an overlapping [0,8) manifest!
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			Online:                  true,
			SourceHead:              8,
			Source:                  directSrc,
			TransactionIndexEntries: txEntries,
		}); err == nil || !strings.Contains(err.Error(), "conflicts") {
			_ = f.Close()
			t.Fatalf("changed-geometry retry err=%v, want conflict error", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))); !errors.Is(statErr, os.ErrNotExist) {
			_ = f.Close()
			t.Fatalf("changed-geometry retry published overlapping [0,8) manifest: %v", statErr)
		}

		// Retrying with matching SegmentBlocks=16 recovers cleanly: verify LIVE
		// installed coverage, head, direct readiness, and payloads BEFORE Close()!
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
			SourceHead:              16,
			Source:                  directSrc,
			TransactionIndexEntries: txEntries,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("matching-geometry retry [0,16): %v", err)
		}
		if f.V2Coverage() != 16 || !f.CanAppendV2Direct(16) {
			_ = f.Close()
			t.Fatalf("live post-recovery state: V2Coverage=%d CanAppendV2Direct(16)=%v, want 16/true", f.V2Coverage(), f.CanAppendV2Direct(16))
		}
		if liveHead, err := f.Ancients(); err != nil || liveHead != 16 {
			_ = f.Close()
			t.Fatalf("live post-recovery Ancients()=%d err=%v, want 16/nil", liveHead, err)
		}
		for n := uint64(0); n < 16; n++ {
			got, err := f.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				_ = f.Close()
				t.Fatalf("live post-recovery bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen after matching-geometry recovery: %v", err)
		}
		defer re.Close()
		if re.V2Coverage() != 16 || re.TransactionIndexCoverage() != 0 {
			t.Fatalf("reopened cov=%d txCov=%d, want 16/0", re.V2Coverage(), re.TransactionIndexCoverage())
		}
		for n := uint64(0); n < 16; n++ {
			got, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				t.Fatalf("reopened bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
			}
		}
	})

	t.Run("callerTablesSliceMutationDuringProgressIgnored", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		tablesArg := []string{"bodies", "tx_infos", "state_roots"}
		mutated := false
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        tablesArg,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			SourceHead:    32,
			Source:        directSrc,
			Progress: func(p V2MigrationProgress) {
				if !mutated && p.Stage == "complete" {
					mutated = true
					tablesArg[0] = "corrupted_table_name"
				}
			},
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 with caller slice mutation: %v", err)
		}
		if !mutated {
			_ = f.Close()
			t.Fatal("expected Progress callback to mutate caller slice after segment 1")
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen after caller slice mutation: %v", err)
		}
		defer re.Close()
		if re.V2Coverage() != 32 {
			t.Fatalf("reopened V2Coverage=%d, want 32", re.V2Coverage())
		}
	})
}

func TestEnsureFreezerDirInterruptedAncestrySymlinkAndReadonly(t *testing.T) {
	t.Run("interruptedAncestryWithoutCleanupSyncsExistingParentsBeforeFlock", func(t *testing.T) {
		root := t.TempDir()
		preA := filepath.Join(root, "a")
		if err := os.Mkdir(preA, 0755); err != nil {
			t.Fatal(err)
		}
		ancient := filepath.Join(preA, "ancient")
		flockPath := filepath.Join(ancient, "FLOCK")

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()
		var syncedBeforeFlock []string
		atomicRenameSyncDir = func(name string) error {
			if _, statErr := os.Stat(flockPath); errors.Is(statErr, os.ErrNotExist) {
				syncedBeforeFlock = append(syncedBeforeFlock, filepath.Clean(name))
			}
			return origSync(name)
		}
		f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer(interrupted ancestry): %v", err)
		}
		defer f.Close()

		wantOrder := []string{filepath.Clean(root), filepath.Clean(preA), filepath.Clean(ancient)}
		pos := 0
		for _, dir := range syncedBeforeFlock {
			if pos < len(wantOrder) && dir == wantOrder[pos] {
				pos++
			}
		}
		if pos != len(wantOrder) {
			t.Fatalf("expected existing ancestry + ancient sync order %v before FLOCK, got %v", wantOrder, syncedBeforeFlock)
		}
	})

	t.Run("trailingSlashAndDotSymlinkRejected", func(t *testing.T) {
		parent := t.TempDir()
		target := filepath.Join(parent, "real_ancient")
		if err := os.MkdirAll(target, 0755); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(parent, "symlink_ancient")
		if err := os.Symlink(target, link); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		for _, candidate := range []string{
			link,
			link + string(os.PathSeparator),
			link + string(os.PathSeparator) + ".",
		} {
			for _, ro := range []bool{false, true} {
				if f, err := NewFreezer(candidate, "", ro, 2049, auditTableConfigs()); !errors.Is(err, errSymlinkDatadir) {
					if f != nil {
						_ = f.Close()
					}
					t.Fatalf("NewFreezer(%q, readonly=%v) err=%v, want errSymlinkDatadir", candidate, ro, err)
				}
			}
		}
	})

	t.Run("readonlyNonexistentCreatesNoDirectoryAndWritableFollowUpSucceeds", func(t *testing.T) {
		root := t.TempDir()
		missingParent := filepath.Join(root, "ro_missing")
		ancient := filepath.Join(missingParent, "ancient")
		if f, err := NewFreezer(ancient, "", true, 2049, auditTableConfigs()); err == nil {
			_ = f.Close()
			t.Fatal("expected readonly NewFreezer on nonexistent path to fail")
		}
		if _, statErr := os.Stat(missingParent); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("readonly NewFreezer created directory %s: err=%v", missingParent, statErr)
		}
		f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable NewFreezer after readonly miss: %v", err)
		}
		defer f.Close()
	})
}

func TestStandaloneExpireTransactionIndexTailCompletesDirSyncOnRetry(t *testing.T) {
	dir := t.TempDir()
	txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
	manifestPath := filepath.Join(txDir, transactionIndexManifestName)

	origAtomic := atomicRenameSyncDir
	origReconcile := v2ReconcileSyncDir
	defer func() {
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = origReconcile
	}()

	syncFail := errors.New("injected standalone tx-index post-rename dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == txDir {
			if _, statErr := os.Stat(manifestPath); statErr == nil {
				return syncFail
			}
		}
		return origAtomic(name)
	}
	if _, _, err := ExpireTransactionIndexTail(dir, 4); !errors.Is(err, syncFail) {
		t.Fatalf("initial ExpireTransactionIndexTail(4) err=%v, want %v", err, syncFail)
	}
	// Manifest is now on disk at TailBlock=4, so retry enters changed==false branch
	// and MUST STILL fail closed while tx-index dir sync fails!
	if _, _, err := ExpireTransactionIndexTail(dir, 4); !errors.Is(err, syncFail) {
		t.Fatalf("retry ExpireTransactionIndexTail(4) while fault active err=%v, want %v", err, syncFail)
	}

	// Clear fault: retry MUST sync tx-index/ and ancient root before returning nil!
	txSynced, rootSynced := false, false
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == txDir {
			txSynced = true
		}
		return origAtomic(name)
	}
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == filepath.Clean(dir) {
			rootSynced = true
		}
		return origReconcile(name)
	}
	if newTail, removed, err := ExpireTransactionIndexTail(dir, 4); err != nil || newTail != 4 || removed != 0 {
		t.Fatalf("clean retry ExpireTransactionIndexTail(4) = (%d, %d, %v), want (4, 0, nil)", newTail, removed, err)
	}
	if !txSynced || !rootSynced {
		t.Fatalf("expected clean retry to sync both tx-index and root dirs, got tx=%v root=%v", txSynced, rootSynced)
	}
}

func TestRound17_UnresolvedDirectV2FencesMutationsAndSupportsMultiSegmentRetry(t *testing.T) {
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	txEntries := func(n uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		h[0] = 0x44
		binary.BigEndian.PutUint64(h[24:], n)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
		}}, nil
	}

	for _, mode := range []string{"beforeTxIndexPublish", "postManifestRenameDirSync"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			defer f.Close()

			origAtomic := atomicRenameSyncDir
			defer func() { atomicRenameSyncDir = origAtomic }()

			manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
			manifestPath := filepath.Join(manifestsDir, v2ManifestName(0, 16))
			failErr := errors.New("injected unresolved direct V2 failure: " + mode)
			opts := V2MigrationOptions{
				Tables:                  []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks:           16,
				FrameBlocks:             8,
				Online:                  true,
				SourceHead:              32, // multi-segment direct source head!
				Source:                  directSrc,
				TransactionIndexEntries: txEntries,
			}
			if mode == "beforeTxIndexPublish" {
				opts.BeforeTransactionIndexPublish = func() error { return failErr }
			} else {
				atomicRenameSyncDir = func(name string) error {
					if filepath.Clean(name) == manifestsDir {
						if _, statErr := os.Stat(manifestPath); statErr == nil {
							return failErr
						}
					}
					return origAtomic(name)
				}
			}
			if _, err := f.MigrateV2(opts); !errors.Is(err, failErr) {
				t.Fatalf("initial MigrateV2(%s) err=%v, want %v", mode, err, failErr)
			}
			atomicRenameSyncDir = origAtomic

			// Incompatible public mutators MUST be fenced while [0,16) is unresolved!
			if err := f.AdvanceExpiredV2Range(0, 8); err == nil || !strings.Contains(err.Error(), "unresolved V2 publication") {
				t.Fatalf("AdvanceExpiredV2Range(0,8) during unresolved direct publish err=%v, want unresolved V2 publication", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				if err := op.AppendRaw("bodies", 0, auditBodyPayload(0)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", 0, []byte("tx-0")); err != nil {
					return err
				}
				var r [32]byte
				return op.AppendRaw("state_roots", 0, r[:])
			}); err == nil || !strings.Contains(err.Error(), "unresolved ancient V2 publication") {
				t.Fatalf("ModifyAncients during unresolved direct publish err=%v, want unresolved ancient V2 publication", err)
			}
			if _, _, _, err := f.ExpireV2Tail(16); err == nil || !strings.Contains(err.Error(), "unresolved V2 publication") {
				t.Fatalf("ExpireV2Tail during unresolved direct publish err=%v, want unresolved V2 publication", err)
			}

			// Multi-segment direct retry (SourceHead=32, SegmentBlocks=16) MUST
			// recover [0,16) AND continue publishing [16,32) cleanly!
			opts.BeforeTransactionIndexPublish = nil
			res, err := f.MigrateV2(opts)
			if err != nil {
				t.Fatalf("multi-segment direct retry [0,32): %v", err)
			}
			if res.Start != 0 || res.End != 32 || res.Segments != 2 || f.V2Coverage() != 32 {
				t.Fatalf("post-retry result=%+v cov=%d, want [0,32) 2 segments cov=32", res, f.V2Coverage())
			}
			// Reopen and verify durable logical head, coverage, and every payload in [0,32).
			if err := f.Close(); err != nil {
				t.Fatalf("Close after multi-segment direct retry: %v", err)
			}
			re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen after multi-segment direct retry: %v", err)
			}
			defer re.Close()
			if head, err := re.Ancients(); err != nil || head != 32 || re.V2Coverage() != 32 {
				t.Fatalf("reopened head=%d cov=%d err=%v, want 32/32/nil", head, re.V2Coverage(), err)
			}
			for n := uint64(0); n < 32; n++ {
				for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
					want, _ := directSrc(kind, n)
					got, err := re.Ancient(kind, n)
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("reopened %s[%d]: err=%v match=%v", kind, n, err, bytes.Equal(got, want))
					}
				}
			}
		})
	}
}

func TestRound18_CooperativeYieldInvalidatedByFailedAdvanceExpiredV2Range(t *testing.T) {
	// Exact P1-4 interleaving:
	//   1. Cooperative direct MigrateV2 starts building [0,16) and yields.
	//   2. During yield, AdvanceExpiredV2Range(0,8) renames v2/tail.json
	//      (Tail=8, Head=8) and fails v2/ directory sync!
	//   3. MigrateV2 resumes -> MUST return errV2LayoutChanged and MUST NOT
	//      publish manifest [0,16) (which would otherwise make tail=8 + manifest
	//      start=0 durable and render the V2 store unreopenable!).
	//   4. Retrying AdvanceExpiredV2Range(0,8) completes cleanly and reopens at tail=8!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}

	origAtomic := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomic }()
	v2Base := filepath.Clean(filepath.Join(dir, "v2"))
	tailPath := filepath.Join(v2Base, v2TailFilename)
	tailDirFail := errors.New("injected v2/ dir sync failure after tail.json rename")

	yieldFired := false
	var advErr error
	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    16,
		Source:        directSrc,
		CooperativeYield: &V2CooperativeYield{
			Due: func() bool { return !yieldFired },
			Yield: func(ctx context.Context) error {
				yieldFired = true
				atomicRenameSyncDir = func(name string) error {
					if filepath.Clean(name) == v2Base {
						if _, statErr := os.Stat(tailPath); statErr == nil {
							return tailDirFail
						}
					}
					return origAtomic(name)
				}
				advErr = f.AdvanceExpiredV2Range(0, 8)
				atomicRenameSyncDir = origAtomic
				return nil
			},
		},
	})
	atomicRenameSyncDir = origAtomic
	if !yieldFired {
		_ = f.Close()
		t.Fatal("expected cooperative yield to fire")
	}
	if !errors.Is(advErr, tailDirFail) {
		_ = f.Close()
		t.Fatalf("AdvanceExpiredV2Range(0,8) during yield err=%v, want %v", advErr, tailDirFail)
	}
	if !errors.Is(err, errV2LayoutChanged) {
		_ = f.Close()
		t.Fatalf("cooperative MigrateV2 after failed AdvanceExpiredV2Range err=%v, want errV2LayoutChanged", err)
	}
	// Manifest [0,16) MUST NOT have been published on disk!
	if _, statErr := os.Stat(filepath.Join(v2Base, "manifests", v2ManifestName(0, 16))); !errors.Is(statErr, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("conflicting [0,16) manifest was published alongside tail=8: stat err=%v", statErr)
	}
	// Exact retry of AdvanceExpiredV2Range(0,8) now succeeds cleanly and reopens!
	if err := f.AdvanceExpiredV2Range(0, 8); err != nil {
		_ = f.Close()
		t.Fatalf("retry AdvanceExpiredV2Range(0,8): %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen after clean tail=8 retry: %v", err)
	}
	defer re.Close()
	if re.V2Tail() != 8 || re.V2Coverage() != 8 {
		t.Fatalf("reopened V2 state tail=%d cov=%d, want 8/8", re.V2Tail(), re.V2Coverage())
	}
}

func TestRound18_AdvanceExpiredV2RangePostRenameDirSyncRetry(t *testing.T) {
	// Exact P2-1 scenario: AdvanceExpiredV2Range(0,8) renames v2/tail.json onto
	// disk and fails v2/ dir sync. Mismatched (0,16) MUST reject; exact retry
	// (0,8) MUST complete directory barriers and install tail=8, cov=8, head=8.
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}

	origAtomic := atomicRenameSyncDir
	origReconcile := v2ReconcileSyncDir
	defer func() {
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = origReconcile
	}()

	v2Base := filepath.Clean(filepath.Join(dir, "v2"))
	tailPath := filepath.Join(v2Base, v2TailFilename)
	dirFail := errors.New("injected tail.json post-rename dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == v2Base {
			if _, statErr := os.Stat(tailPath); statErr == nil {
				return dirFail
			}
		}
		return origAtomic(name)
	}

	if err := f.AdvanceExpiredV2Range(0, 8); !errors.Is(err, dirFail) {
		_ = f.Close()
		t.Fatalf("initial AdvanceExpiredV2Range(0,8) err=%v, want %v", err, dirFail)
	}
	atomicRenameSyncDir = origAtomic

	if f.V2Tail() != 0 || f.V2Coverage() != 0 || !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatalf("post-fail state tail=%d cov=%d unresolved=%v, want 0/0/true",
			f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}
	// Eligibility checks: mismatched (0,16) MUST fail, exact (0,8) MUST pass.
	if err := f.CanAdvanceExpiredV2Range(0, 16); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("CanAdvanceExpiredV2Range(0,16) err=%v, want ErrUnresolvedV2Publication", err)
	}
	if err := f.CanAdvanceExpiredV2Range(0, 8); err != nil {
		_ = f.Close()
		t.Fatalf("CanAdvanceExpiredV2Range(0,8) err=%v, want nil", err)
	}
	// Mismatched AdvanceExpiredV2Range(0,16) MUST reject cleanly without clearing pending state.
	if err := f.AdvanceExpiredV2Range(0, 16); err == nil || !strings.Contains(err.Error(), "unresolved V2 publication") {
		_ = f.Close()
		t.Fatalf("mismatched AdvanceExpiredV2Range(0,16) err=%v, want unresolved V2 publication", err)
	}
	// Retry once more with a transient v2/ reconcile sync failure to ensure pending state survives.
	retryV2Fail := errors.New("injected retry v2/ dir sync failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == v2Base {
			return retryV2Fail
		}
		return origReconcile(name)
	}
	if err := f.AdvanceExpiredV2Range(0, 8); !errors.Is(err, retryV2Fail) {
		_ = f.Close()
		t.Fatalf("retry with failing v2ReconcileSyncDir(v2) err=%v, want %v", err, retryV2Fail)
	}
	if head, err := f.Ancients(); err != nil || head != 0 || f.V2Tail() != 0 || f.V2Coverage() != 0 || !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatalf("post-v2-retry-fail state head=%d err=%v tail=%d cov=%d unresolved=%v, want 0/nil/0/0/true",
			head, err, f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}

	// Now fail specifically on the ancient root directory BEFORE live installation,
	// proving root-dir sync runs strictly before installing tail/cov/head!
	retryRootFail := errors.New("injected retry ancient root dir sync failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == filepath.Clean(dir) {
			return retryRootFail
		}
		return origReconcile(name)
	}
	if err := f.AdvanceExpiredV2Range(0, 8); !errors.Is(err, retryRootFail) {
		_ = f.Close()
		t.Fatalf("retry with failing v2ReconcileSyncDir(root) err=%v, want %v", err, retryRootFail)
	}
	if head, err := f.Ancients(); err != nil || head != 0 || f.V2Tail() != 0 || f.V2Coverage() != 0 || !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatalf("post-root-retry-fail state head=%d err=%v tail=%d cov=%d unresolved=%v, want 0/nil/0/0/true",
			head, err, f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}
	v2ReconcileSyncDir = origReconcile

	// Clean exact retry MUST sync BOTH v2/ and ancientDir strictly BEFORE live
	// installation (f.V2Tail() still 0), NOT merely from later tx-index publication!
	var syncedV2BeforeInstall, syncedRootBeforeInstall bool
	v2ReconcileSyncDir = func(name string) error {
		if f.V2Tail() == 0 {
			switch filepath.Clean(name) {
			case v2Base:
				syncedV2BeforeInstall = true
			case filepath.Clean(dir):
				syncedRootBeforeInstall = true
			}
		}
		return origReconcile(name)
	}
	if err := f.AdvanceExpiredV2Range(0, 8); err != nil {
		_ = f.Close()
		t.Fatalf("clean exact retry AdvanceExpiredV2Range(0,8): %v", err)
	}
	v2ReconcileSyncDir = origReconcile
	if !syncedV2BeforeInstall || !syncedRootBeforeInstall {
		_ = f.Close()
		t.Fatalf("expected pre-install retry directory barriers syncedV2=%v syncedRoot=%v, want true/true", syncedV2BeforeInstall, syncedRootBeforeInstall)
	}
	if head, err := f.Ancients(); err != nil || head != 8 || f.V2Tail() != 8 || f.V2Coverage() != 8 || f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatalf("post-retry state head=%d err=%v tail=%d cov=%d unresolved=%v, want 8/nil/8/8/false",
			head, err, f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}
	if f.TransactionIndexTail() != 8 || f.TransactionIndexCoverage() != 8 {
		_ = f.Close()
		t.Fatalf("post-retry tx-index tail=%d cov=%d, want 8/8", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer re.Close()
	if head, err := re.Ancients(); err != nil || head != 8 || re.V2Tail() != 8 || re.V2Coverage() != 8 {
		t.Fatalf("reopened state head=%d err=%v tail=%d cov=%d, want 8/nil/8/8", head, err, re.V2Tail(), re.V2Coverage())
	}
	if re.TransactionIndexTail() != 8 || re.TransactionIndexCoverage() != 8 {
		t.Fatalf("reopened tx-index tail=%d cov=%d, want 8/8", re.TransactionIndexTail(), re.TransactionIndexCoverage())
	}
}

func TestRound20_OversizedFirstRawRowFollowedByEmptyRowReopensCleanly(t *testing.T) {
	// Exact R19-P1-4 counterexample: raw prunable table with maxTableSize=16,
	// append 32B row 0, 0B row 1, 5B row 2, 0B row 3, 7B row 4 -> Sync, Close,
	// reopen writable AND read-only -> head MUST stay 5 with exact payloads!
	cfgs := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}
	rows := [][]byte{
		bytes.Repeat([]byte{0xAA}, 32),
		{},
		[]byte("hello"),
		{},
		[]byte("world!!"),
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 16, cfgs)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for i, r := range rows {
			if err := op.AppendRaw("bodies", uint64(i), r); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatalf("ModifyAncients: %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	for _, ro := range []bool{false, true} {
		re, err := NewFreezer(dir, "", ro, 16, cfgs)
		if err != nil {
			t.Fatalf("reopen(ro=%v): %v", ro, err)
		}
		head, err := re.Ancients()
		if err != nil || head != uint64(len(rows)) {
			_ = re.Close()
			t.Fatalf("reopen(ro=%v) head=%d err=%v, want %d/nil", ro, head, err, len(rows))
		}
		for i, want := range rows {
			got, err := re.Ancient("bodies", uint64(i))
			if err != nil || !bytes.Equal(got, want) {
				_ = re.Close()
				t.Fatalf("reopen(ro=%v) row %d = %x err=%v, want %x", ro, i, got, err, want)
			}
		}
		if err := re.Close(); err != nil {
			t.Fatalf("Close(ro=%v): %v", ro, err)
		}
	}
}

func snapshotFreezerDirForCrash(t *testing.T, src string) string {
	t.Helper()
	dst := t.TempDir()
	entries, err := os.ReadDir(src)
	if err != nil {
		t.Fatalf("readdir %s: %v", src, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || entry.Name() == "FLOCK" {
			continue
		}
		data, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), data, 0644); err != nil {
			t.Fatalf("write %s: %v", entry.Name(), err)
		}
	}
	return dst
}

func TestRound22_OverflowingManifestCountRejectedBeforeUnlink(t *testing.T) {
	// Exact R21-P1-4 counterexample:
	//   - Direct expire [0,8), publish retained direct V2 segment [8,16).
	//   - Corrupt [8,16) manifest count to math.MaxUint64 (8 + MaxUint64 wraps to 7 < 8).
	//   - ExpireV2Tail(8), cleanupExpiredV2Files, AND writable NewFreezer MUST all
	//     reject the overflow BEFORE unlinking the active [8,16) manifest or segments!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.AdvanceExpiredV2Range(0, 8); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    16,
		Source:        directSrc,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	var m v2Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	m.Count = math.MaxUint64
	corruptBytes, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, corruptBytes, 0644); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	mustExist := []string{
		manifestPath,
		filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8)),
		filepath.Join(dir, "v2", "tx_infos", v2SegmentName(8, 8)),
		filepath.Join(dir, "v2", "state_roots", v2SegmentName(8, 8)),
	}
	assertAllExist := func(step string) {
		t.Helper()
		for _, p := range mustExist {
			if _, stErr := os.Stat(p); stErr != nil {
				t.Fatalf("%s: active retained file %s was unlinked: %v", step, p, stErr)
			}
		}
	}

	if _, _, _, err := f.ExpireV2Tail(8); err == nil {
		_ = f.Close()
		t.Fatal("ExpireV2Tail(8) unexpectedly succeeded over overflowing manifest count!")
	}
	assertAllExist("after ExpireV2Tail(8)")

	if _, err := cleanupExpiredV2Files(filepath.Join(dir, "v2"), 8); err == nil {
		_ = f.Close()
		t.Fatal("cleanupExpiredV2Files unexpectedly succeeded over overflowing manifest count!")
	}
	assertAllExist("after cleanupExpiredV2Files")

	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
		_ = bad.Close()
		t.Fatal("writable NewFreezer unexpectedly succeeded over overflowing manifest count!")
	}
	assertAllExist("after rejected NewFreezer")
}

// patchV2SegmentFrameTableAndRecomputeCRCs decodes a real .gtv2 segment header
// and frame table, applies mutate to its frame entries, recomputes both the
// frame-table CRC32C and the 64-byte header CRC32C, and rewrites the file.
func patchV2SegmentFrameTableAndRecomputeCRCs(t *testing.T, segPath string, mutate func(frames []v2FrameEntry)) {
	t.Helper()
	raw, err := os.ReadFile(segPath)
	if err != nil {
		t.Fatalf("read %s: %v", segPath, err)
	}
	if len(raw) < v2HeaderSize {
		t.Fatalf("segment %s too short: %d", segPath, len(raw))
	}
	frameCount := binary.BigEndian.Uint64(raw[32:40])
	tableEnd := v2HeaderSize + int(frameCount)*v2FrameEntrySize
	if len(raw) < tableEnd {
		t.Fatalf("segment %s shorter than frame table end %d: %d", segPath, tableEnd, len(raw))
	}
	frames := make([]v2FrameEntry, frameCount)
	for i := range frames {
		off := v2HeaderSize + i*v2FrameEntrySize
		e := raw[off : off+v2FrameEntrySize]
		frames[i] = v2FrameEntry{
			firstRecord:     binary.BigEndian.Uint64(e[0:8]),
			records:         binary.BigEndian.Uint32(e[8:12]),
			compressedStart: binary.BigEndian.Uint64(e[16:24]),
			compressedLen:   binary.BigEndian.Uint64(e[24:32]),
			uncompressedLen: binary.BigEndian.Uint64(e[32:40]),
			checksum:        binary.BigEndian.Uint32(e[40:44]),
		}
	}
	mutate(frames)
	for i, f := range frames {
		off := v2HeaderSize + i*v2FrameEntrySize
		e := raw[off : off+v2FrameEntrySize]
		binary.BigEndian.PutUint64(e[0:8], f.firstRecord)
		binary.BigEndian.PutUint32(e[8:12], f.records)
		binary.BigEndian.PutUint64(e[16:24], f.compressedStart)
		binary.BigEndian.PutUint64(e[24:32], f.compressedLen)
		binary.BigEndian.PutUint64(e[32:40], f.uncompressedLen)
		binary.BigEndian.PutUint32(e[40:44], f.checksum)
	}
	tableCRC := crc32.Checksum(raw[v2HeaderSize:tableEnd], v2CRC)
	binary.BigEndian.PutUint32(raw[48:52], tableCRC)
	hdrCRC := crc32.Checksum(raw[:56], v2CRC)
	binary.BigEndian.PutUint32(raw[56:60], hdrCRC)
	if err := os.WriteFile(segPath, raw, 0644); err != nil {
		t.Fatalf("rewrite %s: %v", segPath, err)
	}
}

func TestRound23_ManifestIdentityMismatchAndPhase0OrderBeforeUnlink(t *testing.T) {
	// Exact R22-P1-1 counterexamples + §5.1 Phase 0 ordering proof:
	//   (a) Non-overflowing Start edit (8 -> 0, Count=8, filename & segment names
	//       still [8,16)) alongside an EARLIER valid expired [0,8) manifest on disk:
	//       ExpireV2Tail(8), cleanupExpiredV2Files, AND writable NewFreezer MUST all
	//       reject in Phase 0 BEFORE unlinking EITHER [8,16) OR [0,8)!
	//   (b) Manifest renamed to 0000...0000-0000...0008.json with Start=0, Count=8
	//       still referencing [8,16) segment filenames -> rejected before any unlink!
	//   (c) Expired manifest referencing an unconfigured table -> rejected by
	//       cleanupExpiredV2FilesWithPendingForTables!
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}

	setupTwoSegsWithLeftoverExpiredZero := func(t *testing.T) (string, *Freezer, []string, []string) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    16,
			Source:        directSrc,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Copy [0,8) files aside so we can re-plant them as crash-leftover expired files after ExpireV2Tail(8).
		seg0Files := []string{
			filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8)),
			filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 8)),
			filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8)),
			filepath.Join(dir, "v2", "state_roots", v2SegmentName(0, 8)),
		}
		saved0 := make(map[string][]byte, len(seg0Files))
		for _, p := range seg0Files {
			b, rErr := os.ReadFile(p)
			if rErr != nil {
				_ = f.Close()
				t.Fatal(rErr)
			}
			saved0[p] = b
		}
		if _, newTail, _, err := f.ExpireV2Tail(8); err != nil || newTail != 8 {
			_ = f.Close()
			t.Fatalf("ExpireV2Tail(8)=%d err=%v", newTail, err)
		}
		// Re-plant valid expired [0,8) files (simulating crash between tail.json durability and expired unlink).
		for p, b := range saved0 {
			if err := os.WriteFile(p, b, 0644); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
		}
		seg8Files := []string{
			filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8)),
			filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8)),
			filepath.Join(dir, "v2", "tx_infos", v2SegmentName(8, 8)),
			filepath.Join(dir, "v2", "state_roots", v2SegmentName(8, 8)),
		}
		return dir, f, seg0Files, seg8Files
	}

	t.Run("nonOverflowingStartEditRejectedInPhase0BeforeAnyUnlink", func(t *testing.T) {
		dir, f, seg0Files, seg8Files := setupTwoSegsWithLeftoverExpiredZero(t)
		m8Path := seg8Files[0]
		raw, err := os.ReadFile(m8Path)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Non-overflowing edit: Start 8 -> 0, Count stays 8 (0+8 = 8 <= tail 8!),
		// filename & Tables still point to [8,16)!
		m.Start = 0
		mutated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := os.WriteFile(m8Path, mutated, 0644); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		assertAllSurvive := func(step string) {
			t.Helper()
			for _, p := range append(append([]string(nil), seg0Files...), seg8Files...) {
				if _, stErr := os.Stat(p); stErr != nil {
					t.Fatalf("%s: file %s was unlinked (Phase 0 violated!): %v", step, p, stErr)
				}
			}
		}
		if _, _, _, err := f.ExpireV2Tail(8); err == nil {
			_ = f.Close()
			t.Fatal("ExpireV2Tail(8) succeeded despite non-overflowing manifest Start mismatch!")
		}
		assertAllSurvive("after ExpireV2Tail(8)")
		if _, err := cleanupExpiredV2Files(filepath.Join(dir, "v2"), 8); err == nil {
			_ = f.Close()
			t.Fatal("cleanupExpiredV2Files succeeded despite non-overflowing manifest Start mismatch!")
		}
		assertAllSurvive("after cleanupExpiredV2Files")
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable NewFreezer succeeded despite non-overflowing manifest Start mismatch!")
		}
		assertAllSurvive("after rejected writable NewFreezer")
	})

	t.Run("renamedManifestReferencingActiveSegmentRejectedBeforeUnlink", func(t *testing.T) {
		dir, f, _, seg8Files := setupTwoSegsWithLeftoverExpiredZero(t)
		// Replace [0,8) manifest with Start=0, Count=8, but Tables pointing to [8,16) segments!
		m0Path := filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))
		forged := v2Manifest{
			Version:     v2Version,
			Start:       0,
			Count:       8,
			FrameBlocks: 4,
			Tables: map[string]string{
				"bodies":      v2SegmentName(8, 8),
				"tx_infos":    v2SegmentName(8, 8),
				"state_roots": v2SegmentName(8, 8),
			},
		}
		forgedBytes, err := json.MarshalIndent(forged, "", "  ")
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := os.WriteFile(m0Path, forgedBytes, 0644); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, _, _, err := f.ExpireV2Tail(8); err == nil {
			_ = f.Close()
			t.Fatal("ExpireV2Tail(8) accepted forged [0,8) manifest pointing to [8,16) segments!")
		}
		if _, err := cleanupExpiredV2Files(filepath.Join(dir, "v2"), 8); err == nil {
			_ = f.Close()
			t.Fatal("cleanupExpiredV2Files accepted forged [0,8) manifest pointing to [8,16) segments!")
		}
		for _, p := range seg8Files {
			if _, stErr := os.Stat(p); stErr != nil {
				_ = f.Close()
				t.Fatalf("active [8,16) file %s unlinked via forged [0,8) manifest: %v", p, stErr)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable NewFreezer accepted forged [0,8) manifest pointing to [8,16) segments!")
		}
		for _, p := range seg8Files {
			if _, stErr := os.Stat(p); stErr != nil {
				t.Fatalf("active [8,16) file %s unlinked during rejected open: %v", p, stErr)
			}
		}
	})

	t.Run("unconfiguredTableInExpiredManifestRejected", func(t *testing.T) {
		dir, f, seg0Files, seg8Files := setupTwoSegsWithLeftoverExpiredZero(t)
		m0Path := seg0Files[0]
		raw, err := os.ReadFile(m0Path)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		m.Tables["rogue"] = v2SegmentName(0, 8)
		mutated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := os.WriteFile(m0Path, mutated, 0644); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := cleanupExpiredV2FilesWithPendingForTables(filepath.Join(dir, "v2"), 8, nil, f.configuredTableSet()); err == nil {
			_ = f.Close()
			t.Fatal("cleanupExpiredV2FilesWithPendingForTables accepted unconfigured table 'rogue'!")
		}
		for _, p := range append(append([]string(nil), seg0Files...), seg8Files...) {
			if _, stErr := os.Stat(p); stErr != nil {
				_ = f.Close()
				t.Fatalf("file %s unlinked despite unconfigured table rejection: %v", p, stErr)
			}
		}
		_ = f.Close()
	})
}

func TestRound23_WriterRejectsExcessiveFrameCountAndOverflowBeforeTempCreate(t *testing.T) {
	// Exact R22-P2-6 counterexamples:
	//   (a) SegmentBlocks=math.MaxUint64, SourceHead=math.MaxUint64, FrameBlocks=1 ->
	//       rejected cleanly BEFORE creating any temp files or allocating!
	//   (b) SegmentBlocks=(1<<24)+1, FrameBlocks=1 -> rejected BEFORE creating temp files!
	//   (c) openV2Segment rejects uint64-overflowing compressedStart+compressedLen via
	//       subtraction-based bounds check!
	for _, tc := range []struct {
		name      string
		segBlocks uint64
		srcHead   uint64
	}{
		{name: "maxUint64Overflow", segBlocks: math.MaxUint64, srcHead: math.MaxUint64},
		{name: "exceedsMaxFrameCount", segBlocks: v2MaxFrameCount + 1, srcHead: v2MaxFrameCount + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			sourceCalled := false
			beforeTemps := v2SegmentTempCreateCount.Load()
			if _, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: tc.segBlocks,
				FrameBlocks:   1,
				Online:        true,
				SourceHead:    tc.srcHead,
				Source: func(kind string, n uint64) ([]byte, error) {
					sourceCalled = true
					return []byte("x"), nil
				},
			}); err == nil {
				t.Fatalf("%s: MigrateV2 unexpectedly succeeded", tc.name)
			}
			if sourceCalled {
				t.Fatalf("%s: MigrateV2 invoked Source before rejecting excessive frame count", tc.name)
			}
			if created := v2SegmentTempCreateCount.Load() - beforeTemps; created != 0 {
				t.Fatalf("%s: writer invoked os.CreateTemp %d times before rejecting dimensions, want 0", tc.name, created)
			}
			if entries, err := os.ReadDir(filepath.Join(dir, "v2", "bodies")); err == nil && len(entries) > 0 {
				t.Fatalf("%s: writer created temp/output files before rejecting dimensions: %d entries", tc.name, len(entries))
			}
		})
	}

	t.Run("directWriteV2SegmentRejectsExcessiveFramesBeforeTempCreate", func(t *testing.T) {
		outDir := t.TempDir()
		outPath := filepath.Join(outDir, v2SegmentName(0, v2MaxFrameCount+1))
		beforeTemps := v2SegmentTempCreateCount.Load()
		if err := writeV2Segment(outPath, 0, v2MaxFrameCount+1, 1, func(uint64) ([]byte, error) {
			t.Fatal("read callback should not be invoked when frame count exceeds cap")
			return nil, nil
		}); err == nil {
			t.Fatal("writeV2Segment unexpectedly accepted frame count > 1<<24")
		}
		if created := v2SegmentTempCreateCount.Load() - beforeTemps; created != 0 {
			t.Fatalf("writeV2Segment called os.CreateTemp %d times before rejecting dimensions, want 0", created)
		}
		if entries, err := os.ReadDir(outDir); err != nil || len(entries) != 0 {
			t.Fatalf("writeV2Segment created temp files before rejecting dimensions: entries=%d err=%v", len(entries), err)
		}
	})

	t.Run("openV2SegmentAndSubtractionGuardRejectCompressedSpanUint64Overflow", func(t *testing.T) {
		// §5.1 tightening: directly exercise v2CheckCompressedSpan independently of
		// openV2Segment's expectedData check so removal of subtraction-based overflow
		// protection is discriminated!
		if err := v2CheckCompressedSpan(math.MaxUint64-4, 10, 1024); err == nil {
			t.Fatal("v2CheckCompressedSpan accepted compressedStart+compressedLen wraparound!")
		}
		if err := v2CheckCompressedSpan(100, math.MaxUint64-50, 1024); err == nil {
			t.Fatal("v2CheckCompressedSpan accepted compressedLen uint64 wraparound!")
		}
		if err := v2CheckCompressedSpan(100, 924, 1024); err != nil {
			t.Fatalf("v2CheckCompressedSpan rejected exact-fit span: %v", err)
		}
		dir := t.TempDir()
		segPath := filepath.Join(dir, v2SegmentName(0, 4))
		if err := writeV2Segment(segPath, 0, 4, 4, func(n uint64) ([]byte, error) {
			return []byte(fmt.Sprintf("row-%d", n)), nil
		}); err != nil {
			t.Fatal(err)
		}
		patchV2SegmentFrameTableAndRecomputeCRCs(t, segPath, func(frames []v2FrameEntry) {
			frames[0].compressedStart = math.MaxUint64 - 4
			frames[0].compressedLen = 10 // uint64 wrap: compressedStart+compressedLen == 5 < fileSize!
		})
		if rdr, err := openV2Segment(segPath, "tx_infos"); err == nil {
			_ = rdr.Close()
			t.Fatal("openV2Segment accepted uint64-overflowing compressedStart+compressedLen!")
		}
	})
}

func TestRound24_RecoverPublishedDirectV2RejectsCorruptPayload(t *testing.T) {
	// Exact R23-P1-4 counterexample:
	//   - Direct V2 [0,8) interrupted at BeforeTransactionIndexPublish.
	//   - Corrupt 1 compressed byte of v2/tx_infos/[0,8).
	//   - Retry direct MigrateV2 without TransactionIndexEntries ->
	//     recoverPublishedDirectV2 MUST fail with checksum mismatch, MUST NOT
	//     install newStore, and MUST keep Ancients()==0 & V2Coverage()==0!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("direct-tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	txEntries := func(blockNum uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		binary.BigEndian.PutUint64(h[:8], blockNum+1)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | blockNum<<transactionLocationOrdinalBits,
		}}, nil
	}
	pubFail := errors.New("injected direct publish interruption")
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:                 8,
		FrameBlocks:                   4,
		Online:                        true,
		SourceHead:                    8,
		Source:                        directSrc,
		TransactionIndexEntries:       txEntries,
		BeforeTransactionIndexPublish: func() error { return pubFail },
	}); !errors.Is(err, pubFail) {
		t.Fatalf("initial direct MigrateV2 err=%v, want %v", err, pubFail)
	}
	txSegPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
	raw, err := os.ReadFile(txSegPath)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-1] ^= 0xff
	if err := os.WriteFile(txSegPath, raw, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source:        directSrc,
	}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Fatalf("direct recovery over corrupt tx_infos err=%v, want checksum mismatch", err)
	}
	if head, err := f.Ancients(); err != nil || head != 0 || f.V2Coverage() != 0 {
		t.Fatalf("corrupt direct recovery mutated live state: head=%d err=%v v2Cov=%d, want 0/nil/0", head, err, f.V2Coverage())
	}
}

func TestRound25_DirectNormalPublishVerifiesAfterBeforeTxIndexPublish(t *testing.T) {
	// Exact R24-P1-5 counterexamples:
	//   (a) Corrupt tx_infos compressed payload inside BeforeTransactionIndexPublish
	//       (returning nil) -> normal direct MigrateV2 MUST FAIL CLOSED without
	//       installing f.v2 or advancing f.head!
	//   (b) Delete [0,8) manifest inside BeforeTransactionIndexPublish (returning nil)
	//       -> normal direct MigrateV2 MUST FAIL CLOSED!
	directSrc := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(num), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-info-%d", num)), nil
		default:
			var sr [32]byte
			binary.BigEndian.PutUint64(sr[:8], num+1)
			return sr[:], nil
		}
	}

	for _, mode := range []string{"corruptTxInfosPayload", "deleteManifest"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			_, err = f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 8,
				FrameBlocks:   4,
				Online:        true,
				SourceHead:    8,
				Source:        directSrc,
				TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
					var h [32]byte
					binary.BigEndian.PutUint64(h[:8], number+1)
					return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
				},
				BeforeTransactionIndexPublish: func() error {
					if mode == "corruptTxInfosPayload" {
						segPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
						raw, rErr := os.ReadFile(segPath)
						if rErr != nil {
							return rErr
						}
						raw[len(raw)-1] ^= 0xff
						return os.WriteFile(segPath, raw, 0644)
					}
					return os.Remove(filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8)))
				},
			})
			if err == nil {
				t.Fatalf("%s: normal direct MigrateV2 unexpectedly succeeded!", mode)
			}
			if mode == "corruptTxInfosPayload" && !strings.Contains(err.Error(), "checksum mismatch") {
				t.Fatalf("%s: expected checksum mismatch, got: %v", mode, err)
			}
			if mode == "deleteManifest" && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s: expected os.ErrNotExist, got: %v", mode, err)
			}
			if head, _ := f.Ancients(); head != 0 || f.V2Coverage() != 0 {
				t.Fatalf("%s: live head=%d cov=%d advanced despite post-prerequisite damage!", mode, head, f.V2Coverage())
			}
		})
	}
}

func TestRound25_DirectExactRetryRejectsMismatchedDiskTailEvenWhenDurableCovZero(t *testing.T) {
	// Exact R24-P2-3 counterexample:
	//   - Failed post-rename direct expiry (0,8) while v2DurableCoverage remains 0.
	//   - Disk tail.json is replaced with {Tail:16, Head:16}.
	//   - CheckDirectV2ExpiryOnDiskState(..., 0, 0, 0, 16) MUST FAIL CLOSED!
	//   - Exact matching (0,8) with {Tail:8, Head:8} succeeds!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	origAtomic := atomicRenameSyncDir
	v2Dir := filepath.Clean(filepath.Join(dir, "v2"))
	syncFail := errors.New("injected post-rename tail sync failure")
	atomicRenameSyncDir = func(path string) error {
		if filepath.Clean(path) == v2Dir {
			return syncFail
		}
		return origAtomic(path)
	}
	err = f.AdvanceExpiredV2Range(0, 8)
	atomicRenameSyncDir = origAtomic
	if !errors.Is(err, syncFail) {
		t.Fatalf("AdvanceExpiredV2Range(0,8) err=%v, want %v", err, syncFail)
	}
	if f.v2DurableCoverage.Load() != 0 {
		t.Fatalf("precondition: expected v2DurableCoverage==0 before recordDurableV2Coverage, got %d", f.v2DurableCoverage.Load())
	}
	// Replace disk tail.json with {Tail:16, Head:16}.
	if err := writeV2TailState(v2Dir, v2TailState{Version: v2TailVersion, Tail: 16, Head: 16}); err != nil {
		t.Fatal(err)
	}
	if ahead, err := CheckDirectV2ExpiryOnDiskState(dir, 0, 0, 0, 16); !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("CheckDirectV2ExpiryOnDiskState(0,16) over pending (0,8) = (%v, %v), want ErrUnresolvedV2Publication", ahead, err)
	}
	// Restore matching {Tail:8, Head:8}: exact retry (0,8) MUST be accepted!
	if err := writeV2TailState(v2Dir, v2TailState{Version: v2TailVersion, Tail: 8, Head: 8}); err != nil {
		t.Fatal(err)
	}
	if ahead, err := CheckDirectV2ExpiryOnDiskState(dir, 0, 0, 0, 8); err != nil || !ahead {
		t.Fatalf("exact matching CheckDirectV2ExpiryOnDiskState(0,8) = (%v, %v), want (true, nil)", ahead, err)
	}
}

func TestRound25_OpenV2SegmentRejectsTruncatedHeaderBeforeTableAlloc(t *testing.T) {
	// Exact R24-P2-8(3) counterexample:
	//   - Valid 64-byte CRC-checked header declaring 1<<24 frames (tableLen = 768 MiB)
	//     and dataOffset = 64 + 768 MiB in a 64-byte truncated file.
	//   - openV2Segment MUST reject immediately ("truncated before data offset")
	//     BEFORE allocating the 768 MiB frame table!
	dir := t.TempDir()
	segPath := filepath.Join(dir, v2SegmentName(0, v2MaxFrameCount))
	var hdr [v2HeaderSize]byte
	copy(hdr[:8], v2Magic)
	binary.BigEndian.PutUint32(hdr[8:12], v2Version)
	binary.BigEndian.PutUint32(hdr[12:16], 1)
	binary.BigEndian.PutUint64(hdr[16:24], 0)
	binary.BigEndian.PutUint64(hdr[24:32], v2MaxFrameCount)
	binary.BigEndian.PutUint64(hdr[32:40], v2MaxFrameCount)
	dataOffset := uint64(v2HeaderSize) + v2MaxFrameCount*v2FrameEntrySize
	binary.BigEndian.PutUint64(hdr[40:48], dataOffset)
	binary.BigEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[:56], v2CRC))
	if err := os.WriteFile(segPath, hdr[:], 0644); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	if rdr, err := openV2Segment(segPath, "tx_infos"); err == nil {
		_ = rdr.Close()
		t.Fatal("openV2Segment accepted 64-byte truncated file declaring 768 MiB frame table!")
	} else if !strings.Contains(err.Error(), "truncated before data offset") {
		t.Fatalf("expected truncated before data offset error, got: %v", err)
	}
	runtime.ReadMemStats(&after)
	if after.TotalAlloc-before.TotalAlloc > 16<<20 {
		t.Fatalf("openV2Segment allocated %d bytes on 64-byte truncated header (768 MiB table alloc not avoided!)", after.TotalAlloc-before.TotalAlloc)
	}
}

func TestRound26_R25_P1_2_DeletedTailJSONBelowV2TailRejected(t *testing.T) {
	// Gemini catch on R25-P1-2: even when requested [from, to) lies wholly below
	// v2Tail (effTo <= effFrom), deleting v2/tail.json MUST fail VerifyPersistentRange!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    16,
		Source:        auditDirectSource,
	}); err != nil {
		t.Fatal(err)
	}
	if _, newTail, _, err := f.ExpireV2Tail(8); err != nil || newTail != 8 {
		t.Fatalf("ExpireV2Tail(8) = (%d, %v), want (8, nil)", newTail, err)
	}
	if err := os.Remove(filepath.Join(dir, "v2", v2TailFilename)); err != nil {
		t.Fatal(err)
	}
	if err := f.VerifyPersistentRange(0, 8, "bodies"); err == nil || !strings.Contains(err.Error(), "missing persisted tail record") {
		t.Fatalf("VerifyPersistentRange([0,8)) with deleted tail.json err=%v, want missing persisted tail record", err)
	}
}

func TestRound26_R25_P1_7_DirectPublishRejectsConflictingTailJSONAndVerifiesOnlinePaths(t *testing.T) {
	directSrc := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(num), nil
		case "tx_infos":
			var info [24]byte
			binary.BigEndian.PutUint64(info[:8], num)
			return info[:], nil
		default:
			var sr [32]byte
			binary.BigEndian.PutUint64(sr[:8], num+1)
			return sr[:], nil
		}
	}
	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		binary.BigEndian.PutUint64(h[:8], number+1)
		return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
	}

	t.Run("onlineDirectRejectsConflictingTailJSON", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             1,
			Online:                  true,
			SourceHead:              8,
			Source:                  directSrc,
			TransactionIndexEntries: txEntries,
			BeforeTransactionIndexPublish: func() error {
				// Write conflicting v2/tail.json {Tail:8, Head:8} during [0,8) publish!
				_, wErr := writeV2TailStateWithRenamed(filepath.Join(dir, "v2"), v2TailState{
					Version: v2TailVersion,
					Tail:    8,
					Head:    8,
				})
				return wErr
			},
		})
		if !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("online direct MigrateV2 with conflicting tail.json {8,8} err=%v, want ErrUnresolvedV2Publication", err)
		}
		if head, _ := f.Ancients(); head != 0 {
			t.Fatalf("online direct MigrateV2 exposed head=%d despite conflicting tail.json, want 0", head)
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("online direct MigrateV2 cleared pending publication despite conflicting tail.json")
		}
	})
}

func TestRound26_R25_P2_5_MissingTxIndexManifestNeverRecreatesBelowAuthorizedTail(t *testing.T) {
	// Exact R25-P2-5 counterexample:
	// Installed empty tx-index at tail=cov=16 -> remove tx-index/manifest.json ->
	// ExpireTransactionIndexTail(8) MUST reject missing authoritative manifest
	// and MUST NOT write a lower manifest at TailBlock=8!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.AdvanceExpiredV2Range(0, 16); err != nil {
		t.Fatalf("AdvanceExpiredV2Range(0, 16): %v", err)
	}
	if f.TransactionIndexTail() != 16 || f.TransactionIndexCoverage() != 16 {
		t.Fatalf("precondition txIndex [%d,%d), want [16,16)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	if err := os.Remove(manifestPath); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ExpireTransactionIndexTail(8); err == nil || !strings.Contains(err.Error(), "persisted manifest missing") {
		t.Fatalf("ExpireTransactionIndexTail(8) over missing empty TailBlock=16 manifest err=%v, want persisted manifest missing", err)
	}
	if _, stErr := os.Stat(manifestPath); !errors.Is(stErr, os.ErrNotExist) {
		data, _ := os.ReadFile(manifestPath)
		t.Fatalf("ExpireTransactionIndexTail(8) recreated manifest below authorized tail 16! statErr=%v content=%s", stErr, string(data))
	}
}

func TestRound26_R25_P2_6_AuthenticatedV2ReaderReuseZeroHeaderTableReadsAndModTimeInvalidation(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	directSrc := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(num), nil
		case "tx_infos":
			var info [24]byte
			binary.BigEndian.PutUint64(info[:8], num)
			return info[:], nil
		default:
			var sr [32]byte
			binary.BigEndian.PutUint64(sr[:8], num+1)
			return sr[:], nil
		}
	}
	// Publish 4 segments * 64 blocks (4 blocks/frame = 16 frames/segment).
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 64,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    256,
		Source:        directSrc,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// BatchBlocks=1 traversal over all 64 blocks of segment 0:
	// MUST read 0 header/frame-table bytes (authenticated live reader reused!)
	// and decode exactly 1 intersecting frame per call (64 total).
	beforeStruct := v2PersistentVerifyHeaderTableBytes.Load()
	beforeFrames := v2PersistentVerifyFrameCount.Load()
	for n := uint64(0); n < 64; n++ {
		if err := f.VerifyPersistentRangeContext(context.Background(), n, n+1, "state_roots"); err != nil {
			_ = f.Close()
			t.Fatalf("VerifyPersistentRangeContext([%d,%d)): %v", n, n+1, err)
		}
	}
	if gotStruct := v2PersistentVerifyHeaderTableBytes.Load() - beforeStruct; gotStruct != 0 {
		_ = f.Close()
		t.Fatalf("64x BatchBlocks=1 V2 state_roots verify read %d header/table bytes, want 0 (live reader not reused!)", gotStruct)
	}
	if gotFrames := v2PersistentVerifyFrameCount.Load() - beforeFrames; gotFrames != 64 {
		_ = f.Close()
		t.Fatalf("64x BatchBlocks=1 V2 verify decoded %d frames, want 64", gotFrames)
	}

	// ModTime invalidation check: bump mtime on segment 0 state_roots without
	// changing inode or size -> verifier MUST re-authenticate header/frame table!
	sr0Path := filepath.Join(dir, "v2", "state_roots", v2SegmentName(0, 64))
	future := time.Now().Add(10 * time.Second)
	if err := os.Chtimes(sr0Path, future, future); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	beforeStruct = v2PersistentVerifyHeaderTableBytes.Load()
	if err := f.VerifyPersistentRangeContext(context.Background(), 0, 1, "state_roots"); err != nil {
		_ = f.Close()
		t.Fatalf("VerifyPersistentRangeContext after mtime change: %v", err)
	}
	wantOneSegStruct := uint64(v2HeaderSize + 16*v2FrameEntrySize)
	if gotStruct := v2PersistentVerifyHeaderTableBytes.Load() - beforeStruct; gotStruct != wantOneSegStruct {
		_ = f.Close()
		t.Fatalf("mtime-invalidated verify read %d header/table bytes, want %d", gotStruct, wantOneSegStruct)
	}

	// Directory-only fallback (after closing live *Freezer): verifying [0,1) on
	// a 4-segment store MUST open ONLY the 1 intersecting segment ONCE!
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	beforeStruct = v2PersistentVerifyHeaderTableBytes.Load()
	beforeFrames = v2PersistentVerifyFrameCount.Load()
	verified, err := VerifyPersistentRangeOnDiskContext(context.Background(), dir, 0, 1, "state_roots")
	if err != nil || !verified {
		t.Fatalf("VerifyPersistentRangeOnDiskContext([0,1)) = (%v, %v), want (true, nil)", verified, err)
	}
	if gotStruct := v2PersistentVerifyHeaderTableBytes.Load() - beforeStruct; gotStruct != wantOneSegStruct {
		t.Fatalf("directory-only fallback read %d header/table bytes for 1 segment, want %d (opened unrelated segments or double-opened!)", gotStruct, wantOneSegStruct)
	}
	if gotFrames := v2PersistentVerifyFrameCount.Load() - beforeFrames; gotFrames != 1 {
		t.Fatalf("directory-only fallback decoded %d frames, want 1", gotFrames)
	}
}

func TestRound27_R26_P2_1_InterruptedAuthorizedTxIndexExpiryReopensAndCleansUp(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink when running as root")
	}

	seedFourRuns := func(t *testing.T) (string, *Freezer, string) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
			SourceHead:              64,
			Source:                  auditDirectSource,
			TransactionIndexEntries: auditTxEntries,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}
		runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
		return dir, f, runsDir
	}

	countGTXI := func(t *testing.T, runsDir string) int {
		t.Helper()
		entries, err := os.ReadDir(runsDir)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", runsDir, err)
		}
		n := 0
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".gtxi") {
				n++
			}
		}
		return n
	}

	t.Run("restartCompletesAuthorizedCleanup", func(t *testing.T) {
		dir, f, runsDir := seedFourRuns(t)
		defer os.Chmod(runsDir, 0755)

		if err := os.Chmod(runsDir, 0500); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.ExpireTransactionIndexTail(16); err == nil {
			_ = f.Close()
			t.Fatal("expected ExpireTransactionIndexTail(16) cleanup error on read-only runs dir")
		}
		if f.V2Tail() != 0 || f.TransactionIndexTail() != 16 {
			_ = f.Close()
			t.Fatalf("pre-restart tails: v2=%d tx=%d, want 0/16", f.V2Tail(), f.TransactionIndexTail())
		}
		pendingPath := transactionIndexPendingExpiryPath(dir)
		if _, err := os.Stat(pendingPath); err != nil {
			_ = f.Close()
			t.Fatalf("expected pending expiry marker %s after interrupted cleanup: %v", pendingPath, err)
		}
		if got := countGTXI(t, runsDir); got != 4 {
			_ = f.Close()
			t.Fatalf("pre-restart .gtxi count = %d, want 4", got)
		}
		// Close (simulating process restart) and restore filesystem permissions.
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if err := os.Chmod(runsDir, 0755); err != nil {
			t.Fatal(err)
		}

		// Reopen writable: MUST succeed, unlink obsolete [0,16), remove pending marker,
		// and preserve [16,64) lookup coverage cleanly.
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable reopen after interrupted authorized ExpireTransactionIndexTail(16): %v", err)
		}
		if reopened.V2Tail() != 0 || reopened.TransactionIndexTail() != 16 || reopened.TransactionIndexCoverage() != 64 {
			_ = reopened.Close()
			t.Fatalf("reopened bounds: v2Tail=%d txTail=%d txCov=%d, want 0/16/64",
				reopened.V2Tail(), reopened.TransactionIndexTail(), reopened.TransactionIndexCoverage())
		}
		if got := countGTXI(t, runsDir); got != 3 {
			_ = reopened.Close()
			t.Fatalf("post-restart .gtxi count = %d, want 3 ([0,16) unlinked)", got)
		}
		if _, err := os.Stat(pendingPath); !errors.Is(err, os.ErrNotExist) {
			_ = reopened.Close()
			t.Fatalf("expected pending expiry marker removed after startup cleanup, stat err=%v", err)
		}
		entries, err := auditTxEntries(20, nil)
		if err != nil || len(entries) == 0 {
			_ = reopened.Close()
			t.Fatalf("auditTxEntries(20): %v", err)
		}
		cands, err := reopened.TransactionIndexCandidates(entries[0].Hash)
		if err != nil || len(cands) == 0 {
			_ = reopened.Close()
			t.Fatalf("TransactionIndexCandidates(block 20) = (%v, %v), want match", cands, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}

		// Second clean reopen (marker gone, obsolete run gone) must also succeed.
		reopened2, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("second writable reopen: %v", err)
		}
		defer reopened2.Close()
		if reopened2.TransactionIndexTail() != 16 || reopened2.TransactionIndexCoverage() != 64 {
			t.Fatalf("second reopen bounds = [%d,%d), want [16,64)", reopened2.TransactionIndexTail(), reopened2.TransactionIndexCoverage())
		}
	})

	t.Run("unauthorizedAdvancedTailWithoutMarkerStillRejected", func(t *testing.T) {
		dir, f, runsDir := seedFourRuns(t)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// Directly advance manifest to TailBlock=16 WITHOUT authorization marker.
		if _, _, err := ExpireTransactionIndexTail(dir, 16); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err == nil || !strings.Contains(err.Error(), "exceeds ancient V2 tail") {
			if reopened != nil {
				_ = reopened.Close()
			}
			t.Fatalf("writable reopen with unauthorized advanced tail err=%v, want exceeds ancient V2 tail", err)
		}
		if got := countGTXI(t, runsDir); got != 4 {
			t.Fatalf("unauthorized startup rejection must preserve [0,16) run, got %d files", got)
		}
	})

	t.Run("tamperedTailAbovePendingMarkerStillRejected", func(t *testing.T) {
		dir, f, runsDir := seedFourRuns(t)
		defer os.Chmod(runsDir, 0755)
		if err := os.Chmod(runsDir, 0500); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.ExpireTransactionIndexTail(16); err == nil {
			_ = f.Close()
			t.Fatal("expected cleanup failure")
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(runsDir, 0755); err != nil {
			t.Fatal(err)
		}
		// Tamper manifest further to 32 while pending marker only authorized 16.
		if _, _, err := ExpireTransactionIndexTail(dir, 32); err != nil {
			t.Fatal(err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err == nil || !strings.Contains(err.Error(), "exceeds authorized tail 16") {
			if reopened != nil {
				_ = reopened.Close()
			}
			t.Fatalf("writable reopen with tampered tail 32 > pending 16 err=%v, want exceeds authorized tail 16", err)
		}
	})
}

func TestRound27_R26_P2_4_PrecedingActiveSegmentHeaderCorruptionWithMtimeChangeRejected(t *testing.T) {
	seedTwoSegs := func(t *testing.T) (string, *Freezer) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    16,
			Source:        auditDirectSource,
		}); err != nil {
			t.Fatal(err)
		}
		return dir, f
	}

	corruptHeaderChecksumWithMtimeBump := func(t *testing.T, segPath string) {
		t.Helper()
		stBefore, err := os.Stat(segPath)
		if err != nil {
			t.Fatal(err)
		}
		fh, err := os.OpenFile(segPath, os.O_RDWR, 0644)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := fh.ReadAt(b[:], 56); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		b[0] ^= 0xff
		if _, err := fh.WriteAt(b[:], 56); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		bumped := stBefore.ModTime().Add(2 * time.Second)
		if err := os.Chtimes(segPath, bumped, bumped); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("precedingBodiesSegmentHeaderCorrupt", func(t *testing.T) {
		dir, f := seedTwoSegs(t)
		segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 8))
		corruptHeaderChecksumWithMtimeBump(t, segPath)

		beforeFrames := v2PersistentVerifyFrameCount.Load()
		if err := f.VerifyPersistentRange(8, 16, "bodies", "tx_infos"); err == nil || !strings.Contains(err.Error(), "header checksum mismatch") {
			t.Fatalf("VerifyPersistentRange(8,16) with corrupted preceding bodies[0,8) header err=%v, want header checksum mismatch", err)
		}
		if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 0 {
			t.Fatalf("expected structural reauthentication failure with 0 payload frames decoded, got %d", delta)
		}
	})

	t.Run("nonRequestedSiblingStateRootsHeaderCorrupt", func(t *testing.T) {
		dir, f := seedTwoSegs(t)
		segPath := filepath.Join(dir, "v2", "state_roots", v2SegmentName(8, 8))
		corruptHeaderChecksumWithMtimeBump(t, segPath)

		if err := f.VerifyPersistentRange(8, 16, "bodies", "tx_infos"); err == nil || !strings.Contains(err.Error(), "header checksum mismatch") {
			t.Fatalf("VerifyPersistentRange(8,16,bodies,tx_infos) with corrupted sibling state_roots[8,16) header err=%v, want header checksum mismatch", err)
		}
	})
}

func TestRound28_R27_P1_1_LaggingTxIndexTailAbovePendingMarkerRejected(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("chmod 0500 does not block unlink when running as root")
	}
	// Exact R27-P1-1 counterexample:
	//   - V2 [0,32) in two 16-block segments, v2Tail=0
	//   - tx-index built ONLY for [0,16) (legitimately lagging V2)
	//   - ExpireTransactionIndexTail(16) interrupted during cleanup -> pending marker 16,
	//     obsolete [0,16) still on disk, manifest empty at TailBlock=16
	//   - Close and advance empty manifest to TailBlock=32 (still <= V2Coverage=32)
	//   - Writable NewFreezer MUST fail closed ("exceeds authorized tail 16") instead of
	//     accepting tail/coverage 32 and clearing the marker!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
		SourceHead:              32,
		Source:                  auditDirectSource,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		SourceHead:    32,
		Source:        auditDirectSource,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if f.V2Coverage() != 32 || f.V2Tail() != 0 || f.TransactionIndexCoverage() != 16 {
		_ = f.Close()
		t.Fatalf("precondition: v2=[%d,%d) txCov=%d, want [0,32) / 16", f.V2Tail(), f.V2Coverage(), f.TransactionIndexCoverage())
	}

	runsDir := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory)
	defer os.Chmod(runsDir, 0755)
	if err := os.Chmod(runsDir, 0500); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := f.ExpireTransactionIndexTail(16); err == nil {
		_ = f.Close()
		t.Fatal("expected cleanup error on read-only runs dir")
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(runsDir, 0755); err != nil {
		t.Fatal(err)
	}

	// Advance empty manifest to 32 while pending marker only authorizes 16.
	if newTail, _, err := ExpireTransactionIndexTail(dir, 32); err != nil || newTail != 32 {
		t.Fatalf("ExpireTransactionIndexTail(dir, 32) = (%d, %v), want (32, nil)", newTail, err)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err == nil || !strings.Contains(err.Error(), "exceeds authorized tail 16") {
		if reopened != nil {
			_ = reopened.Close()
		}
		t.Fatalf("writable NewFreezer with lagging tx-index tail 32 > pending 16 err=%v, want exceeds authorized tail 16", err)
	}
	// Pending marker and [0,16) run must stay preserved on disk.
	if _, err := os.Stat(transactionIndexPendingExpiryPath(dir)); err != nil {
		t.Fatalf("pending marker deleted despite rejected startup: %v", err)
	}
	if _, err := os.Stat(TransactionIndexRunPath(dir, 0, 16)); err != nil {
		t.Fatalf("run [0,16) deleted despite rejected startup: %v", err)
	}
}

func TestRound28_R27_P2_1_CanceledCompactionStraddlingRunCleanedOnIndependentExpiryAndReopen(t *testing.T) {
	// Exact R27-P2-1 counterexample:
	//   1. Two published runs [0,8) and [8,16) with v2Tail=0.
	//   2. Canceled compaction installs merged [0,16) run file before manifest publish.
	//   3. ExpireTransactionIndexTail(8) advances manifest to [8,16), MUST remove BOTH
	//      [0,8) AND unreferenced straddling [0,16) (every block is either authorized
	//      expired < 8 or durably covered by active [8,16)), and clear expiry-pending.json.
	//   4. Close and reopen writable NewFreezer -> SUCCEEDS cleanly!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           8,
		FrameBlocks:             4,
		Online:                  true,
		SourceHead:              16,
		Source:                  auditDirectSource,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// Simulate compaction canceled right after installing merged [0,16) and before
	// manifest publication by passing a canceling publish wrapper.
	canceledBeforePublish := errors.New("canceled before manifest publish")
	if _, merged, err := compactTransactionIndexWithPublishContext(context.Background(), dir, 0, func(_ func() error) error {
		return canceledBeforePublish
	}); !errors.Is(err, canceledBeforePublish) || merged {
		_ = f.Close()
		t.Fatalf("simulated canceled compaction = (merged=%v, err=%v), want (false, %v)", merged, err, canceledBeforePublish)
	}
	straddlingPath := TransactionIndexRunPath(dir, 0, 16)
	if _, err := os.Stat(straddlingPath); err != nil {
		_ = f.Close()
		t.Fatalf("expected unreferenced merged run %s after canceled publish: %v", straddlingPath, err)
	}

	// Authorized independent expiry to 8 must remove [0,8) AND straddling [0,16),
	// leaving only active [8,16) and removing expiry-pending.json.
	if gotTail, err := f.ExpireTransactionIndexTail(8); err != nil || gotTail != 8 {
		_ = f.Close()
		t.Fatalf("ExpireTransactionIndexTail(8) = (%d, %v), want (8, nil)", gotTail, err)
	}
	if _, err := os.Stat(TransactionIndexRunPath(dir, 0, 8)); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("expired run [0,8) survived cleanup: err=%v", err)
	}
	if _, err := os.Stat(straddlingPath); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("straddling merged run [0,16) survived authorized cleanup: err=%v", err)
	}
	if _, err := os.Stat(TransactionIndexRunPath(dir, 8, 16)); err != nil {
		_ = f.Close()
		t.Fatalf("active run [8,16) missing: %v", err)
	}
	if _, err := os.Stat(transactionIndexPendingExpiryPath(dir)); !errors.Is(err, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("pending expiry marker survived cleanup: err=%v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Writable reopen must succeed cleanly with [8,16) intact!
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("writable reopen after canceled compaction + ExpireTransactionIndexTail(8): %v", err)
	}
	defer reopened.Close()
	if reopened.TransactionIndexTail() != 8 || reopened.TransactionIndexCoverage() != 16 {
		t.Fatalf("reopened tx-index = [%d,%d), want [8,16)", reopened.TransactionIndexTail(), reopened.TransactionIndexCoverage())
	}
	entries, err := auditTxEntries(10, nil)
	if err != nil || len(entries) == 0 {
		t.Fatalf("auditTxEntries(10): %v", err)
	}
	cands, err := reopened.TransactionIndexCandidates(entries[0].Hash)
	if err != nil || len(cands) == 0 {
		t.Fatalf("TransactionIndexCandidates(block 10) = (%v, %v), want match", cands, err)
	}

	// Unauthorized safety check: with maxExpiredEnd=0 (< selectedTail=8), a
	// straddling run [0,16) MUST be preserved by cleanupUnreferencedTransactionIndexRunsWithFloor.
	if err := os.WriteFile(straddlingPath, []byte("placeholder-run"), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := cleanupUnreferencedTransactionIndexRunsWithFloor(context.Background(), dir, reopened.txIndex, 0, false); err != nil {
		t.Fatalf("unauthorized-floor cleanup: %v", err)
	}
	if _, err := os.Stat(straddlingPath); err != nil {
		t.Fatalf("straddling run deleted despite maxExpiredEnd=0 < selectedTail=8: %v", err)
	}
	_ = os.Remove(straddlingPath)
}

func TestRound28_R27_P2_2_CompactionRecoversAfterPreInstallSyncFailureWithPendingMarker(t *testing.T) {
	// Exact R27-P2-2 counterexample:
	//   1. Four published runs [0,64), v2Tail=0.
	//   2. ExpireTransactionIndexTail(16) writes expiry-pending.json(16) and updates
	//      manifest.json to [16,64), then fails syncPublishedTransactionIndexDirs
	//      BEFORE replaceTransactionIndexStore (live tail remains 0).
	//   3. Restore sync hook and invoke CompactTransactionIndexTailWithStatsContext:
	//      MUST accept the authorized replacement tail 16, clean [0,16), remove
	//      expiry-pending.json, and complete compaction cleanly!
	//   4. Contrast: without expiry-pending.json (unauthorized tampered tail advance),
	//      CompactTransactionIndexTailWithStatsContext MUST still reject!
	t.Run("recoversAuthorizedPendingTail", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
			SourceHead:              64,
			Source:                  auditDirectSource,
			TransactionIndexEntries: auditTxEntries,
		}); err != nil {
			t.Fatal(err)
		}

		runsDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory))
		origSync := v2ReconcileSyncDir
		injected := errors.New("injected pre-install syncPublishedTransactionIndexDirs failure")
		v2ReconcileSyncDir = func(p string) error {
			if filepath.Clean(p) == runsDir {
				return injected
			}
			return origSync(p)
		}
		_, expErr := f.ExpireTransactionIndexTail(16)
		v2ReconcileSyncDir = origSync
		if !errors.Is(expErr, injected) {
			t.Fatalf("ExpireTransactionIndexTail(16) err=%v, want %v", expErr, injected)
		}
		// Live store was NOT replaced yet (tail still 0), while disk manifest is 16
		// and expiry-pending.json authorizes 16.
		if f.TransactionIndexTail() != 0 {
			t.Fatalf("precondition: live TransactionIndexTail = %d, want 0", f.TransactionIndexTail())
		}
		if _, err := os.Stat(transactionIndexPendingExpiryPath(dir)); err != nil {
			t.Fatalf("precondition: missing pending expiry marker: %v", err)
		}

		stats, err := f.CompactTransactionIndexTailWithStatsContext(context.Background())
		if err != nil {
			t.Fatalf("CompactTransactionIndexTailWithStatsContext after pre-install sync fail: %v", err)
		}
		if f.TransactionIndexTail() != 16 || f.TransactionIndexCoverage() != 64 {
			t.Fatalf("post-compaction tx-index = [%d,%d), want [16,64)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
		}
		if stats.CleanedFiles == 0 {
			t.Fatalf("expected obsolete [0,16) run cleaned during compaction reload, stats=%+v", stats)
		}
		if _, err := os.Stat(TransactionIndexRunPath(dir, 0, 16)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("obsolete run [0,16) survived compaction recovery: err=%v", err)
		}
		if _, err := os.Stat(transactionIndexPendingExpiryPath(dir)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("pending expiry marker survived compaction recovery: err=%v", err)
		}
		if f.txIndexCleanupPending.Load() {
			t.Fatal("expected txIndexCleanupPending=false after recovery compaction")
		}
	})

	t.Run("rejectsUnauthorizedAdvancedManifestWithoutPendingMarker", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
			SourceHead:              64,
			Source:                  auditDirectSource,
			TransactionIndexEntries: auditTxEntries,
		}); err != nil {
			t.Fatal(err)
		}
		// Tamper manifest on disk to TailBlock=16 WITHOUT pending marker while live tail is 0.
		if _, _, err := ExpireTransactionIndexTail(dir, 16); err != nil {
			t.Fatal(err)
		}
		if _, err := f.CompactTransactionIndexTailWithStatsContext(context.Background()); err == nil || !strings.Contains(err.Error(), "expected tail 0") {
			t.Fatalf("compaction over unauthorized advanced tail err=%v, want expected tail 0", err)
		}
		if f.TransactionIndexTail() != 0 {
			t.Fatalf("live tail mutated on rejected reload: got %d, want 0", f.TransactionIndexTail())
		}
	})
}

func TestRound29_R28_P2_1_InterruptedFutureBuildRetainsPendingAuthAcrossIndependentExpiry(t *testing.T) {
	buildAuditTxIndexRun := func(t *testing.T, dir string, start, end uint64) TransactionIndexBuildResult {
		t.Helper()
		res, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: 8,
			StartBlock: start,
			EndBlock:   end,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for num := start; num < end; num++ {
					entries, err := auditTxEntries(num, nil)
					if err != nil {
						return err
					}
					for _, e := range entries {
						if err := yield(e); err != nil {
							return err
						}
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("BuildTransactionIndexRun([%d,%d)): %v", start, end, err)
		}
		return res
	}

	t.Run("interruptedFusedBuild64ThenExpire32ReopensTwiceRejectsTamperAndCleansAfterBackfill", func(t *testing.T) {
		// Exact extension of RT:148-197 (R28-P2-1):
		//   1. Fused V2 [0,64) fails at BeforeTransactionIndexPublish, leaving V2 [0,64)
		//      and unpublished runs/0..0-0..64.gtxi with no tx-index manifest.
		//   2. Reopen #1 -> ExpireTransactionIndexTail(32) succeeds, preserves [0,64),
		//      and retains expiry-pending.json(32).
		//   3. Close -> Reopen #2 -> Close -> Reopen #3 all succeed cleanly.
		//   4. Unauthorized manifest tamper to TailBlock=48 is rejected ("exceeds authorized tail 32").
		//   5. Backfilling [32,64) + CompactTransactionIndexTailWithStatsContext cleans
		//      obsolete [0,64) and removes expiry-pending.json(32); final reopen succeeds.
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		injected := errors.New("injected tx-index publish failure")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:                 64,
			FrameBlocks:                   8,
			Online:                        true,
			SourceHead:                    64,
			Source:                        auditDirectSource,
			TransactionIndexPrefixBits:    8,
			TransactionIndexEntries:       auditTxEntries,
			BeforeTransactionIndexPublish: func() error { return injected },
		}); !errors.Is(err, injected) {
			_ = f.Close()
			t.Fatalf("MigrateV2 err = %v, want %v", err, injected)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		unpublished64 := TransactionIndexRunPath(dir, 0, 64)
		pendingPath := transactionIndexPendingExpiryPath(dir)
		if _, err := os.Stat(unpublished64); err != nil {
			t.Fatalf("precondition: expected unpublished run %s: %v", unpublished64, err)
		}

		// Reopen #1 and run independent ExpireTransactionIndexTail(32).
		r1, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen #1: %v", err)
		}
		if r1.V2Coverage() != 64 || r1.V2Tail() != 0 || r1.TransactionIndexCoverage() != 0 {
			_ = r1.Close()
			t.Fatalf("reopen #1 state: v2=[%d,%d) txCov=%d", r1.V2Tail(), r1.V2Coverage(), r1.TransactionIndexCoverage())
		}
		if gotTail, err := r1.ExpireTransactionIndexTail(32); err != nil || gotTail != 32 {
			_ = r1.Close()
			t.Fatalf("ExpireTransactionIndexTail(32) = (%d, %v), want (32, nil)", gotTail, err)
		}
		if _, err := os.Stat(unpublished64); err != nil {
			_ = r1.Close()
			t.Fatalf("unpublished [0,64) run must be preserved: %v", err)
		}
		if _, err := os.Stat(pendingPath); err != nil {
			_ = r1.Close()
			t.Fatalf("expiry-pending.json(32) must be retained while [0,64) overlaps (0,32): %v", err)
		}
		if err := r1.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen #2 and Reopen #3 must both succeed cleanly!
		for attempt := 2; attempt <= 3; attempt++ {
			rx, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen #%d after ExpireTransactionIndexTail(32): %v", attempt, err)
			}
			if rx.V2Tail() != 0 || rx.TransactionIndexTail() != 32 || rx.TransactionIndexCoverage() != 32 {
				_ = rx.Close()
				t.Fatalf("reopen #%d bounds: v2Tail=%d tx=[%d,%d), want 0 / [32,32)",
					attempt, rx.V2Tail(), rx.TransactionIndexTail(), rx.TransactionIndexCoverage())
			}
			if _, err := os.Stat(unpublished64); err != nil {
				_ = rx.Close()
				t.Fatalf("reopen #%d deleted preserved [0,64): %v", attempt, err)
			}
			if _, err := os.Stat(pendingPath); err != nil {
				_ = rx.Close()
				t.Fatalf("reopen #%d cleared retained expiry-pending.json(32): %v", attempt, err)
			}
			if err := rx.Close(); err != nil {
				t.Fatal(err)
			}
		}

		// Negative control: unauthorized tamper advancing empty manifest 32 -> 48
		// while pending marker authorizes only 32 MUST fail closed!
		manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
		savedManifest, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		if newTail, _, err := ExpireTransactionIndexTail(dir, 48); err != nil || newTail != 48 {
			t.Fatalf("tamper ExpireTransactionIndexTail(48) = (%d, %v)", newTail, err)
		}
		if bad, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); err == nil || !strings.Contains(err.Error(), "exceeds authorized tail 32") {
			if bad != nil {
				_ = bad.Close()
			}
			t.Fatalf("reopen over tampered tail 48 > pending 32 err=%v, want exceeds authorized tail 32", err)
		}
		if err := os.WriteFile(manifestPath, savedManifest, 0644); err != nil {
			t.Fatal(err)
		}

		// Backfill [32,64) and run maintenance cleanup: obsolete [0,64) and
		// expiry-pending.json(32) must now be cleaned automatically!
		r4, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen #4 after restoring manifest: %v", err)
		}
		buildRes := buildAuditTxIndexRun(t, dir, 32, 64)
		if err := r4.PublishTransactionIndexRun(buildRes); err != nil {
			_ = r4.Close()
			t.Fatalf("PublishTransactionIndexRun([32,64)): %v", err)
		}
		stats, err := r4.CompactTransactionIndexTailWithStatsContext(context.Background())
		if err != nil {
			_ = r4.Close()
			t.Fatalf("CompactTransactionIndexTailWithStatsContext after backfill: %v", err)
		}
		if stats.CleanedFiles == 0 {
			_ = r4.Close()
			t.Fatalf("expected obsolete [0,64) cleaned once [32,64) active, stats=%+v", stats)
		}
		if _, err := os.Stat(unpublished64); !errors.Is(err, os.ErrNotExist) {
			_ = r4.Close()
			t.Fatalf("obsolete [0,64) survived post-backfill cleanup: err=%v", err)
		}
		if _, err := os.Stat(pendingPath); !errors.Is(err, os.ErrNotExist) {
			_ = r4.Close()
			t.Fatalf("expiry-pending.json(32) survived post-backfill cleanup: err=%v", err)
		}
		if err := r4.Close(); err != nil {
			t.Fatal(err)
		}

		// Final clean reopen with neither marker nor orphan.
		r5, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("final clean reopen: %v", err)
		}
		defer r5.Close()
		if r5.TransactionIndexTail() != 32 || r5.TransactionIndexCoverage() != 64 {
			t.Fatalf("final bounds = [%d,%d), want [32,64)", r5.TransactionIndexTail(), r5.TransactionIndexCoverage())
		}
	})

	t.Run("activeRuns0_8_16WithUnpublished0_32ThenExpire8ReopensAndCleansAfterBackfill", func(t *testing.T) {
		// Active-manifest variant of R28-P2-1:
		//   - V2 [0,32) with v2Tail=0, active tx-index runs [0,8) + [8,16), plus an
		//     unpublished future-build run [0,32) on disk.
		//   - ExpireTransactionIndexTail(8) deletes [0,8), preserves [0,32), retains
		//     expiry-pending.json(8), and keeps active [8,16).
		//   - Multiple writable reopens succeed cleanly; after publishing [16,32),
		//     the next startup cleanup removes [0,32) and expiry-pending.json(8).
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             2,
			Online:                  true,
			SourceHead:              32,
			Source:                  auditDirectSource,
			TransactionIndexEntries: auditTxEntries,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			SourceHead:    32,
			Source:        auditDirectSource,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		// Plant an unpublished future-build run [0,32) extending past selectedCov=16.
		unpublished32 := TransactionIndexRunPath(dir, 0, 32)
		buildAuditTxIndexRun(t, dir, 0, 32)

		pendingPath := transactionIndexPendingExpiryPath(dir)
		if gotTail, err := f.ExpireTransactionIndexTail(8); err != nil || gotTail != 8 {
			_ = f.Close()
			t.Fatalf("ExpireTransactionIndexTail(8) = (%d, %v), want (8, nil)", gotTail, err)
		}
		if _, err := os.Stat(TransactionIndexRunPath(dir, 0, 8)); !errors.Is(err, os.ErrNotExist) {
			_ = f.Close()
			t.Fatalf("expired [0,8) run survived: err=%v", err)
		}
		if _, err := os.Stat(unpublished32); err != nil {
			_ = f.Close()
			t.Fatalf("unpublished [0,32) run must stay preserved: %v", err)
		}
		if _, err := os.Stat(pendingPath); err != nil {
			_ = f.Close()
			t.Fatalf("expiry-pending.json(8) must stay retained while [0,32) overlaps (0,8): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen #1 and Reopen #2 must both succeed with [8,16) readable.
		for attempt := 1; attempt <= 2; attempt++ {
			rx, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("active-manifest reopen #%d: %v", attempt, err)
			}
			if rx.TransactionIndexTail() != 8 || rx.TransactionIndexCoverage() != 16 {
				_ = rx.Close()
				t.Fatalf("reopen #%d bounds = [%d,%d), want [8,16)", attempt, rx.TransactionIndexTail(), rx.TransactionIndexCoverage())
			}
			entries, err := auditTxEntries(10, nil)
			if err != nil || len(entries) == 0 {
				_ = rx.Close()
				t.Fatalf("auditTxEntries(10): %v", err)
			}
			if cands, err := rx.TransactionIndexCandidates(entries[0].Hash); err != nil || len(cands) == 0 {
				_ = rx.Close()
				t.Fatalf("reopen #%d lookup block 10 = (%v, %v), want match", attempt, cands, err)
			}
			if attempt == 2 {
				// Backfill [16,32) and close without compacting so next startup cleanup removes [0,32) + marker.
				res := buildAuditTxIndexRun(t, dir, 16, 32)
				if err := rx.PublishTransactionIndexRun(res); err != nil {
					_ = rx.Close()
					t.Fatal(err)
				}
			}
			if err := rx.Close(); err != nil {
				t.Fatal(err)
			}
		}

		// Reopen #3: startup cleanup removes superseded straddling [0,32) and clears expiry-pending.json(8).
		r3, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen #3 post-backfill: %v", err)
		}
		defer r3.Close()
		if r3.TransactionIndexTail() != 8 || r3.TransactionIndexCoverage() != 32 {
			t.Fatalf("reopen #3 bounds = [%d,%d), want [8,32)", r3.TransactionIndexTail(), r3.TransactionIndexCoverage())
		}
		if _, err := os.Stat(unpublished32); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("obsolete [0,32) survived startup cleanup: err=%v", err)
		}
		if _, err := os.Stat(pendingPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expiry-pending.json(8) survived startup cleanup: err=%v", err)
		}
	})
}
