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

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/klauspost/compress/zstd"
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
	binary.BigEndian.PutUint64(h[:8], (number+1)<<16)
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
	auditSeedFreezerV1(t, f, 64)

	injected := errors.New("injected tx-index publish failure")
	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:                        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:                 64,
		FrameBlocks:                   8,
		Online:                        true,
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

// TestFreezerMigrateV2CooperativeYieldTruncateHeadNoDeadlock covers STORAGE-04:
// MigrateV2 holds v2BuildMu across CooperativeYield.Yield while releasing
// v2Migrate, tailMutation, and writeLock, so a Yield callback invoking
// TruncateHead (no-op or mutating) never self-deadlocks and mutating truncations
// abort migration cleanly with errV2LayoutChanged.
func TestFreezerMigrateV2CooperativeYieldTruncateHeadNoDeadlock(t *testing.T) {
	directSource := func(kind string, number uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(number), nil
		case "tx_infos":
			var info [24]byte
			binary.BigEndian.PutUint64(info[:8], number)
			copy(info[8:], "tx-info-row-data")
			return info[:], nil
		case "state_roots":
			var root [32]byte
			binary.BigEndian.PutUint64(root[:8], number)
			return root[:], nil
		default:
			return nil, fmt.Errorf("unknown kind %s", kind)
		}
	}

	t.Run("noopTruncateHeadDuringYieldCompletes", func(t *testing.T) {
		f, err := NewFreezer(t.TempDir(), "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}

		var yieldCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			_, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				Source:        directSource,
				SourceHead:    16,
				CooperativeYield: &V2CooperativeYield{
					Due: func() bool { return yieldCount.Load() == 0 },
					Yield: func(context.Context) error {
						yieldCount.Add(1)
						// No-op TruncateHead must acquire v2Migrate -> writeLock without deadlocking.
						_, err := f.TruncateHead(0)
						return err
					},
				},
			})
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil {
				_ = f.Close()
				t.Fatalf("MigrateV2 with no-op TruncateHead in Yield failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("MigrateV2 deadlocked on no-op TruncateHead inside CooperativeYield.Yield")
		}
		if yieldCount.Load() == 0 {
			_ = f.Close()
			t.Fatal("expected CooperativeYield.Yield to run")
		}
		if f.V2Coverage() != 16 {
			_ = f.Close()
			t.Fatalf("V2Coverage = %d, want 16", f.V2Coverage())
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("mutatingTruncateHeadDuringYieldReturnsLayoutChanged", func(t *testing.T) {
		f, err := NewFreezer(t.TempDir(), "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}

		var yieldCount atomic.Int32
		done := make(chan error, 1)
		go func() {
			_, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				Source:        directSource,
				SourceHead:    16,
				CooperativeYield: &V2CooperativeYield{
					Due: func() bool { return yieldCount.Load() == 0 },
					Yield: func(context.Context) error {
						yieldCount.Add(1)
						// Append 1 V1 item and then truncate it back to 0 so TruncateHead
						// genuinely executes head truncation under v2Migrate -> writeLock.
						if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
							if err := op.AppendRaw("bodies", 0, auditBodyPayload(0)); err != nil {
								return err
							}
							if err := op.AppendRaw("tx_infos", 0, []byte("tx0")); err != nil {
								return err
							}
							return op.AppendRaw("state_roots", 0, make([]byte, 32))
						}); err != nil {
							return err
						}
						_, err := f.TruncateHead(0)
						return err
					},
				},
			})
			done <- err
		}()
		select {
		case err := <-done:
			if !errors.Is(err, errV2LayoutChanged) {
				_ = f.Close()
				t.Fatalf("MigrateV2 after mutating TruncateHead in Yield err = %v, want %v", err, errV2LayoutChanged)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("MigrateV2 deadlocked on mutating TruncateHead inside CooperativeYield.Yield")
		}
		if yieldCount.Load() == 0 {
			_ = f.Close()
			t.Fatal("expected CooperativeYield.Yield to run")
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})

	t.Run("progressCompleteTruncateHeadNoDeadlock", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 64)

		var (
			progressCompleteSeen atomic.Int32
			truncateErr          error
		)
		type migOut struct {
			res V2MigrationResult
			err error
		}
		done := make(chan migOut, 1)
		go func() {
			res, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				KeepV1:        true,
				Progress: func(p V2MigrationProgress) {
					if p.Stage == "complete" && p.Segment == 1 {
						progressCompleteSeen.Add(1)
						// Shrink V1 head from 64 to 32 (>= V2 coverage 16) inside
						// the "complete" callback without deadlocking.
						_, truncateErr = f.TruncateHead(32)
					}
				},
			})
			done <- migOut{res: res, err: err}
		}()

		var out migOut
		select {
		case out = <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("MigrateV2 deadlocked on TruncateHead inside Progress complete callback")
		}
		if out.err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 with Progress complete TruncateHead failed: %v", out.err)
		}
		if progressCompleteSeen.Load() != 1 || truncateErr != nil {
			_ = f.Close()
			t.Fatalf("progressCompleteSeen=%d truncateErr=%v, want 1/nil", progressCompleteSeen.Load(), truncateErr)
		}
		if out.res.End != 32 || out.res.Head != 32 || f.V2Coverage() != 32 {
			_ = f.Close()
			t.Fatalf("post-truncate migration result End=%d Head=%d V2Coverage=%d, want 32/32/32",
				out.res.End, out.res.Head, f.V2Coverage())
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen after Progress complete TruncateHead: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 32 {
			t.Fatalf("reopened V2Coverage = %d, want 32", reopened.V2Coverage())
		}
	})

	t.Run("progressCompleteSerializesExternalTruncateTailAndCapsTargetOnAppend", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("open freezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 64)

		pruneEntering := make(chan struct{})
		var pruneHookOnce sync.Once
		f.testBeforeTruncateTailLock = func() {
			pruneHookOnce.Do(func() { close(pruneEntering) })
		}

		inComplete := make(chan struct{})
		resumeComplete := make(chan struct{})
		type migOut struct {
			res V2MigrationResult
			err error
		}
		migDone := make(chan migOut, 1)
		go func() {
			res, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				KeepV1:        false,
				Progress: func(p V2MigrationProgress) {
					if p.Stage == "complete" && p.Segment == 1 {
						// Append 32 more V1 rows during Progress("complete") to
						// verify target stays capped at the original 64-block bound.
						if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
							for n := uint64(64); n < 96; n++ {
								if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
									return err
								}
								if err := op.AppendRaw("tx_infos", n, []byte("tx")); err != nil {
									return err
								}
								if err := op.AppendRaw("state_roots", n, make([]byte, 32)); err != nil {
									return err
								}
							}
							return nil
						}); err != nil {
							t.Errorf("append during Progress(complete): %v", err)
						}
						close(inComplete)
						<-resumeComplete
					}
				},
			})
			migDone <- migOut{res: res, err: err}
		}()

		select {
		case <-inComplete:
		case out := <-migDone:
			_ = f.Close()
			t.Fatalf("MigrateV2 exited before Progress(complete): %+v", out)
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for Progress(complete)")
		}

		// Launch concurrent external TruncateTail(32) while Progress("complete")
		// is paused at V2Coverage == 16: tailMutation MUST stay held across
		// Progress("complete") so TruncateTail(32) cannot create a [16,32) gap.
		pruneDone := make(chan error, 1)
		go func() {
			_, err := f.TruncateTail(32)
			pruneDone <- err
		}()
		select {
		case <-pruneEntering:
		case err := <-pruneDone:
			close(resumeComplete)
			<-migDone
			_ = f.Close()
			t.Fatalf("external TruncateTail(32) finished before lock-entry hook: err=%v", err)
		case <-time.After(5 * time.Second):
			close(resumeComplete)
			<-migDone
			_ = f.Close()
			t.Fatal("timed out waiting for external TruncateTail(32) to enter tailMutation.Lock")
		}
		if f.tailMutation.TryLock() {
			f.tailMutation.Unlock()
			close(resumeComplete)
			<-migDone
			_ = f.Close()
			t.Fatal("expected tailMutation to remain held during Progress(complete)")
		}
		runtime.Gosched()
		select {
		case err := <-pruneDone:
			close(resumeComplete)
			<-migDone
			_ = f.Close()
			t.Fatalf("external TruncateTail(32) bypassed tailMutation during Progress(complete): err=%v", err)
		case <-time.After(50 * time.Millisecond):
		}

		close(resumeComplete)
		var out migOut
		select {
		case out = <-migDone:
		case <-time.After(5 * time.Second):
			t.Fatal("MigrateV2 did not finish after resuming Progress(complete)")
		}
		if out.err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 failed: %v", out.err)
		}
		if out.res.End != 64 || f.V2Coverage() != 64 {
			_ = f.Close()
			t.Fatalf("expected bounded migration to finish at original target 64 (not 96), got End=%d V2Coverage=%d",
				out.res.End, f.V2Coverage())
		}
		select {
		case err := <-pruneDone:
			if err != nil {
				_ = f.Close()
				t.Fatalf("serialized TruncateTail(32) after migration failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("serialized TruncateTail(32) did not unblock after MigrateV2 finished")
		}
		if f.V1Tail() != 64 {
			_ = f.Close()
			t.Fatalf("V1Tail = %d, want 64", f.V1Tail())
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen after concurrent TruncateTail during Progress(complete): %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 64 || reopened.V1Tail() != 64 {
			t.Fatalf("reopened coverage/tail = %d/%d, want 64/64", reopened.V2Coverage(), reopened.V1Tail())
		}
	})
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
	auditSeedFreezerV1(t, f, 64)

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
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
	auditSeedFreezerV1(t, f, 64)

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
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
	auditSeedFreezerV1(t, f2, 32)
	if _, err := f2.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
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
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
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
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Non-direct MigrateV2 must return errClosed.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
	}); !errors.Is(err, errClosed) {
		t.Fatalf("closed MigrateV2 = %v, want errClosed", err)
	}
	// Direct MigrateV2 (which would otherwise run recoverPublishedDirectV2 for the
	// existing [0,16) manifest on disk) must also return errClosed and not attach stores.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    16,
		Source: func(kind string, number uint64) ([]byte, error) {
			return auditBodyPayload(number), nil
		},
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
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		Transform: func(uint64, []byte, []byte) ([]byte, uint64, error) { return nil, 0, nil },
	}); !errors.Is(err, errClosed) {
		t.Fatalf("closed RewriteV2TransactionInfos = %v, want errClosed", err)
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
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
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
	auditSeedFreezerV1(t, f2, stressBlocks)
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
					wasClosing := closing.Load()
					items, rErr := f2.AncientRange("bodies", n, 6, 1<<20)
					isClosing := wasClosing || closing.Load()
					if rErr == nil {
						wantLen := 6
						if rem := int(stressBlocks - n); rem < wantLen {
							wantLen = rem
						}
						if !isClosing && len(items) != wantLen {
							t.Errorf("worker %d AncientRange(%d) truncated len=%d, want %d", workerID, n, len(items), wantLen)
							return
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
	auditSeedFreezerV1(&testing.T{}, f, initTotal)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: segBlocks,
		FrameBlocks:   8,
		Online:        true,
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

func TestMigrateV2NonDirectOfflineCancelResume(t *testing.T) {
	tables := []string{"bodies", "tx_infos", "state_roots"}
	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[24:], number+1)
		return []TransactionIndexEntry{{
			Hash:     hash,
			Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
		}}, nil
	}

	for _, withTxIndex := range []bool{false, true} {
		name := "basic"
		if withTxIndex {
			name = "withFusedTransactionIndex"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			auditSeedFreezerV1(t, f, 48)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			opts := V2MigrationOptions{
				Tables:        tables,
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        false,
				KeepV1:        true,
				Context:       ctx,
				Progress: func(p V2MigrationProgress) {
					if p.Stage == "complete" && p.Segment == 2 {
						cancel()
					}
				},
			}
			if withTxIndex {
				opts.TransactionIndexPrefixBits = 8
				opts.TransactionIndexEntries = txEntries
			}
			firstRes, err := f.MigrateV2(opts)
			if !errors.Is(err, context.Canceled) {
				_ = f.Close()
				t.Fatalf("first MigrateV2 err=%v, want context.Canceled (res=%+v)", err, firstRes)
			}
			if f.V2Coverage() != 0 {
				_ = f.Close()
				t.Fatalf("offline cancelled run unexpectedly updated live V2Coverage=%d, want 0", f.V2Coverage())
			}
			if got := f.v2DurableCoverage.Load(); got != 32 {
				_ = f.Close()
				t.Fatalf("v2DurableCoverage=%d after 2 committed segments, want 32", got)
			}

			// Retry on the SAME *Freezer with a fresh context: must reconcile
			// durable [0,32) (and tx-index if enabled) and complete cleanly to 48.
			var retryProgress []V2MigrationProgress
			retryOpts := V2MigrationOptions{
				Tables:        tables,
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        false,
				KeepV1:        true,
				Context:       context.Background(),
				Progress: func(p V2MigrationProgress) {
					retryProgress = append(retryProgress, p)
				},
			}
			if withTxIndex {
				retryOpts.TransactionIndexPrefixBits = 8
				retryOpts.TransactionIndexEntries = txEntries
			}
			retryRes, err := f.MigrateV2(retryOpts)
			if err != nil {
				_ = f.Close()
				t.Fatalf("retry MigrateV2 failed: %v", err)
			}
			if retryRes.Start != 32 || retryRes.End != 48 || retryRes.Segments != 1 {
				_ = f.Close()
				t.Fatalf("retry MigrateV2 result=%+v, want Start=32 End=48 Segments=1", retryRes)
			}
			if f.V2Coverage() != 48 {
				_ = f.Close()
				t.Fatalf("live V2Coverage=%d after retry, want 48", f.V2Coverage())
			}
			if withTxIndex && f.TransactionIndexCoverage() != 48 {
				_ = f.Close()
				t.Fatalf("live TransactionIndexCoverage=%d after retry, want 48", f.TransactionIndexCoverage())
			}
			if len(retryProgress) != 1 || retryProgress[0].Start != 32 || retryProgress[0].End != 48 {
				_ = f.Close()
				t.Fatalf("unexpected retry progress: %+v", retryProgress)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen NewFreezer: %v", err)
			}
			defer reopened.Close()
			if reopened.V2Coverage() != 48 {
				t.Fatalf("reopened V2Coverage=%d, want 48", reopened.V2Coverage())
			}
			if withTxIndex && reopened.TransactionIndexCoverage() != 48 {
				t.Fatalf("reopened TransactionIndexCoverage=%d, want 48", reopened.TransactionIndexCoverage())
			}
			for n := uint64(0); n < 48; n++ {
				got, err := reopened.Ancient("bodies", n)
				if err != nil {
					t.Fatalf("reopened Ancient(bodies, %d): %v", n, err)
				}
				if !bytes.Equal(got, auditBodyPayload(n)) {
					t.Fatalf("reopened Ancient(bodies, %d) payload mismatch", n)
				}
			}
		})
	}
}

func TestMigrateV2NonDirectBeforeTxIndexPublishRetryPreservesDurableSegment(t *testing.T) {
	tables := []string{"bodies", "tx_infos", "state_roots"}
	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[24:], number+1)
		return []TransactionIndexEntry{{
			Hash:     hash,
			Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
		}}, nil
	}

	t.Run("failingRetryPreservesDurableSegment0_16", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)

		injected := errors.New("stop after durable V2 manifest [0,16)")
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
		})
		if !errors.Is(err, injected) {
			_ = f.Close()
			t.Fatalf("first MigrateV2 err=%v, want %v", err, injected)
		}
		if f.V2Coverage() != 0 {
			_ = f.Close()
			t.Fatalf("live V2Coverage=%d before retry, want 0", f.V2Coverage())
		}

		base := filepath.Join(dir, "v2")
		seg0Name := v2SegmentName(0, 16)
		seg1Name := v2SegmentName(16, 16)
		referenced, err := durableV2ManifestSegmentPaths(base)
		if err != nil {
			_ = f.Close()
			t.Fatalf("durableV2ManifestSegmentPaths: %v", err)
		}
		for _, kind := range tables {
			p := filepath.Clean(filepath.Join(base, kind, seg0Name))
			if _, ok := referenced[p]; !ok {
				_ = f.Close()
				t.Fatalf("durable manifest did not reference %s", p)
			}
		}

		// Retry on the SAME *Freezer with a failing transform on tx_infos row 16
		// (after bodies [16,32) is written), forcing cleanupUnpublished to run.
		transformFail := errors.New("inject transform failure on segment [16,32)")
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
			Transform: func(kind string, number uint64, data, _ []byte) ([]byte, error) {
				if kind == "tx_infos" && number == 16 {
					return nil, transformFail
				}
				return data, nil
			},
		})
		if !errors.Is(err, transformFail) {
			_ = f.Close()
			t.Fatalf("retry MigrateV2 err=%v, want %v", err, transformFail)
		}
		if f.V2Coverage() != 16 {
			_ = f.Close()
			t.Fatalf("live V2Coverage=%d after reconciled retry, want 16", f.V2Coverage())
		}
		// Durable [0,16) segment files MUST remain intact on disk, while the
		// newly created unpublished [16,32) bodies segment was cleaned up.
		for _, kind := range tables {
			if _, statErr := os.Stat(filepath.Join(base, kind, seg0Name)); statErr != nil {
				_ = f.Close()
				t.Fatalf("durable segment %s/%s missing after failing retry: %v", kind, seg0Name, statErr)
			}
		}
		if _, statErr := os.Stat(filepath.Join(base, "bodies", seg1Name)); !errors.Is(statErr, os.ErrNotExist) {
			_ = f.Close()
			t.Fatalf("unpublished bodies/%s should have been cleaned up, stat err=%v", seg1Name, statErr)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer after failing retry: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 16 || reopened.TransactionIndexCoverage() != 0 {
			t.Fatalf("reopened coverage v2=%d txIndex=%d, want 16/0", reopened.V2Coverage(), reopened.TransactionIndexCoverage())
		}
		for n := uint64(0); n < 32; n++ {
			got, err := reopened.Ancient("bodies", n)
			if err != nil {
				t.Fatalf("reopened Ancient(bodies, %d): %v", n, err)
			}
			if !bytes.Equal(got, auditBodyPayload(n)) {
				t.Fatalf("reopened Ancient(bodies, %d) payload mismatch", n)
			}
		}
	})

	t.Run("singleSegmentRetryAdoptsDurableSegment", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 16)

		injected := errors.New("stop after durable [0,16)")
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
		})
		if !errors.Is(err, injected) {
			_ = f.Close()
			t.Fatalf("first MigrateV2 err=%v, want %v", err, injected)
		}
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
			BeforeTransactionIndexPublish: func() error {
				return injected
			},
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("retry MigrateV2 on reconciled single segment failed: %v", err)
		}
		if res.Start != 16 || res.End != 16 || res.Segments != 0 || f.V2Coverage() != 16 {
			_ = f.Close()
			t.Fatalf("unexpected retry result=%+v coverage=%d", res, f.V2Coverage())
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 16 {
			t.Fatalf("reopened V2Coverage=%d, want 16", reopened.V2Coverage())
		}
		for n := uint64(0); n < 16; n++ {
			got, err := reopened.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				t.Fatalf("reopened Ancient(bodies, %d): err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
			}
		}
	})
}

func TestMigrateV2NonDirectConcurrentModifyAncientsRace(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	const initialBlocks = uint64(64)
	const totalBlocks = uint64(256)
	auditSeedFreezerV1(t, f, initialBlocks)

	appendDone := make(chan error, 1)
	appendStarted := make(chan struct{})
	go func() {
		next := initialBlocks
		firstBatch := true
		for next < totalBlocks {
			batchEnd := min(next+4, totalBlocks)
			_, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := next; n < batchEnd; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-info-%d", n))); err != nil {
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
				appendDone <- err
				return
			}
			if firstBatch {
				close(appendStarted)
				firstBatch = false
			}
			next = batchEnd
			runtime.Gosched()
		}
		appendDone <- nil
	}()

	select {
	case <-appendStarted:
	case err := <-appendDone:
		if err != nil {
			t.Fatalf("initial ModifyAncients failed before migration started: %v", err)
		}
		appendDone = nil
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for initial ModifyAncients batch")
	}
	var progressBytes atomic.Uint64
	var progressCount atomic.Uint64
	for {
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        false,
			Progress: func(p V2MigrationProgress) {
				progressBytes.Store(p.PhysicalBytes)
				progressCount.Add(1)
			},
		})
		if err != nil {
			t.Fatalf("concurrent MigrateV2: %v", err)
		}
		if res.End >= totalBlocks {
			break
		}
		select {
		case err := <-appendDone:
			if err != nil {
				t.Fatalf("concurrent ModifyAncients: %v", err)
			}
			appendDone = nil
		default:
			runtime.Gosched()
		}
	}
	if appendDone != nil {
		if err := <-appendDone; err != nil {
			t.Fatalf("concurrent ModifyAncients: %v", err)
		}
	}
	if f.V2Coverage() != totalBlocks {
		t.Fatalf("V2Coverage=%d, want %d", f.V2Coverage(), totalBlocks)
	}
	if progressCount.Load() == 0 || progressBytes.Load() == 0 {
		t.Fatalf("expected non-zero progress count/bytes, got count=%d bytes=%d", progressCount.Load(), progressBytes.Load())
	}
}

func TestRewriteV2TransactionInfosCallbackPanicReleasesV2Mu(t *testing.T) {
	cases := []struct {
		name      string
		setupOpts func() V2TxInfoRewriteOptions
	}{
		{
			name: "observePanic",
			setupOpts: func() V2TxInfoRewriteOptions {
				return V2TxInfoRewriteOptions{
					Observe: func(number uint64, txInfo, body []byte) error {
						panic("boom-observe")
					},
					Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
						return txInfo, 0, nil
					},
				}
			},
		},
		{
			name: "auditTransformPanic",
			setupOpts: func() V2TxInfoRewriteOptions {
				return V2TxInfoRewriteOptions{
					Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
						panic("boom-audit-transform")
					},
				}
			},
		},
		{
			name: "auditProgressPanic",
			setupOpts: func() V2TxInfoRewriteOptions {
				return V2TxInfoRewriteOptions{
					ProgressInterval: time.Nanosecond,
					Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
						time.Sleep(time.Microsecond)
						return txInfo, 0, nil
					},
					Progress: func(p V2TxInfoRewriteProgress) {
						if p.Stage == "auditing" {
							panic("boom-audit-progress")
						}
					},
				}
			},
		},
		{
			name: "rewriteTransformPanic",
			setupOpts: func() V2TxInfoRewriteOptions {
				var calls uint64
				return V2TxInfoRewriteOptions{
					Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
						calls++
						// Complete the 16-row audit pass with modified bytes so
						// RewriteV2TransactionInfos enters the second v2Mu.RLock()
						// rewrite section, then panic inside rewrite.
						if calls > 16 {
							panic("boom-rewrite-transform")
						}
						return append([]byte("compact:"), txInfo...), 1, nil
					},
				}
			},
		},
		{
			name: "rewriteProgressPanic",
			setupOpts: func() V2TxInfoRewriteOptions {
				return V2TxInfoRewriteOptions{
					ProgressInterval: time.Nanosecond,
					Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
						time.Sleep(time.Microsecond)
						return append([]byte("compact:"), txInfo...), 1, nil
					},
					Progress: func(p V2TxInfoRewriteProgress) {
						if p.Stage == "rewriting" {
							panic("boom-rewrite-progress")
						}
					},
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			auditSeedFreezerV1(t, f, 16)
			if _, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				KeepV1:        false,
			}); err != nil {
				_ = f.Close()
				t.Fatalf("MigrateV2 setup: %v", err)
			}

			var recovered any
			func() {
				defer func() {
					recovered = recover()
				}()
				_, _ = f.RewriteV2TransactionInfos(tc.setupOpts())
			}()
			if recovered == nil {
				_ = f.Close()
				t.Fatal("expected RewriteV2TransactionInfos callback panic, got nil")
			}

			// Close() acquires v2BuildMu -> v2Migrate -> writeLock -> v2Mu.Lock().
			// If v2Mu.RLock() leaked during the panic, Close() will deadlock here.
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- f.Close()
			}()
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("Close after callback panic failed: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("Close deadlocked after RewriteV2TransactionInfos %s (v2Mu.RLock leaked)", tc.name)
			}
		})
	}
}

func TestMigrateV2ReconcileRequiresSyncDirBeforeV1Reclamation(t *testing.T) {
	tables := []string{"bodies", "tx_infos", "state_roots"}

	// Migrate [0,16) online, publish [16,32) on disk without live install, then
	// verify failing syncDir blocks V1 reclamation through 32 until syncDir
	// succeeds.
	dir2 := t.TempDir()
	f2, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f2, 48)
	if _, err := f2.MigrateV2(V2MigrationOptions{
		Tables:        tables,
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        false,
	}); err != nil {
		_ = f2.Close()
		t.Fatalf("dir2 MigrateV2 [0,16): %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err = f2.MigrateV2(V2MigrationOptions{
		Tables:        tables,
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        false,
		KeepV1:        true,
		Context:       ctx,
		Progress: func(p V2MigrationProgress) {
			if p.Stage == "complete" && p.End == 32 {
				cancel()
			}
		},
	})
	if !errors.Is(err, context.Canceled) {
		_ = f2.Close()
		t.Fatalf("dir2 offline cancel err=%v, want context.Canceled", err)
	}
	if f2.V2Coverage() != 16 || f2.V1Tail() != 16 {
		_ = f2.Close()
		t.Fatalf("dir2 before reconcile: v2=%d tail=%d, want 16/16", f2.V2Coverage(), f2.V1Tail())
	}

	origSyncDir := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origSyncDir }()

	syncFail := errors.New("injected manifests syncDir failure")
	manifestsDir := filepath.Clean(filepath.Join(dir2, "v2", "manifests"))
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			return syncFail
		}
		return origSyncDir(name)
	}

	// Retry with KeepV1=false while syncDir fails: reconciliation MUST abort
	// before live adoption or V1 reclamation through 32.
	_, err = f2.MigrateV2(V2MigrationOptions{
		Tables:        tables,
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        false,
	})
	if !errors.Is(err, syncFail) {
		_ = f2.Close()
		t.Fatalf("reconcile with failing syncDir err=%v, want %v", err, syncFail)
	}
	if f2.V2Coverage() != 16 || f2.V1Tail() != 16 {
		_ = f2.Close()
		t.Fatalf("failed reconcile syncDir mutated state: v2=%d tail=%d, want 16/16", f2.V2Coverage(), f2.V1Tail())
	}
	if got, rErr := f2.tables["bodies"].Retrieve(20); rErr != nil || !bytes.Equal(got, auditBodyPayload(20)) {
		_ = f2.Close()
		t.Fatalf("V1 row 20 lost despite failed reconcile syncDir: err=%v", rErr)
	}

	// Restore working syncDir with recording and retry: must sync v2/manifests
	// and table dirs, adopt [16,32), reclaim V1, and finish through 48 cleanly.
	synced := make(map[string]int)
	v2ReconcileSyncDir = func(name string) error {
		synced[filepath.Clean(name)]++
		return origSyncDir(name)
	}
	res, err := f2.MigrateV2(V2MigrationOptions{
		Tables:        tables,
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        false,
	})
	if err != nil {
		_ = f2.Close()
		t.Fatalf("retry MigrateV2 after syncDir cleared: %v", err)
	}
	if res.Start != 32 || res.End != 48 || f2.V2Coverage() != 48 || f2.V1Tail() != 48 {
		_ = f2.Close()
		t.Fatalf("after cleared syncDir: res=%+v v2=%d tail=%d", res, f2.V2Coverage(), f2.V1Tail())
	}
	if synced[manifestsDir] == 0 {
		_ = f2.Close()
		t.Fatalf("expected reconciliation to sync %s, synced=%v", manifestsDir, synced)
	}
	for _, kind := range tables {
		tableDir := filepath.Clean(filepath.Join(dir2, "v2", kind))
		if synced[tableDir] == 0 {
			_ = f2.Close()
			t.Fatalf("expected reconciliation to sync %s, synced=%v", tableDir, synced)
		}
	}
	if err := f2.Close(); err != nil {
		t.Fatalf("Close dir2: %v", err)
	}
	reopened, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen dir2: %v", err)
	}
	defer reopened.Close()
	if reopened.V2Coverage() != 48 || reopened.V1Tail() != 48 {
		t.Fatalf("reopened dir2 v2=%d tail=%d, want 48/48", reopened.V2Coverage(), reopened.V1Tail())
	}

	t.Run("reopenRequiresSyncDirBeforeV1Reclamation", func(t *testing.T) {
		reopenDir := t.TempDir()
		rf, err := NewFreezer(reopenDir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, rf, 32)
		if _, err := rf.MigrateV2(V2MigrationOptions{
			Tables:        tables,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			_ = rf.Close()
			t.Fatalf("initial MigrateV2 [0,16): %v", err)
		}
		// Publish [16,32) with KeepV1=true so V1 tail stays at 16 while manifest
		// [16,32) is visible on disk, then Close + reopen without rebooting.
		if _, err := rf.MigrateV2(V2MigrationOptions{
			Tables:        tables,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = rf.Close()
			t.Fatalf("publish [16,32) with KeepV1: %v", err)
		}
		if err := rf.Close(); err != nil {
			t.Fatalf("Close before reopen: %v", err)
		}

		rf2, err := NewFreezer(reopenDir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer rf2.Close()
		if rf2.V2Coverage() != 32 || rf2.V1Tail() != 16 {
			t.Fatalf("reopened state: v2=%d tail=%d, want 32/16", rf2.V2Coverage(), rf2.V1Tail())
		}

		origSync := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origSync }()
		manifestsPath := filepath.Clean(filepath.Join(reopenDir, "v2", "manifests"))
		reopenSyncFail := errors.New("injected reopen manifests syncDir failure")
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == manifestsPath {
				return reopenSyncFail
			}
			return origSync(name)
		}

		// Even though disk coverage == live coverage == 32, reclaiming overlapping
		// V1 [16,32) MUST sync V2 dirs first and abort if sync fails.
		_, err = rf2.MigrateV2(V2MigrationOptions{
			Tables:        tables,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        false,
		})
		if !errors.Is(err, reopenSyncFail) {
			t.Fatalf("reopen MigrateV2 with failing syncDir err=%v, want %v", err, reopenSyncFail)
		}
		if rf2.V1Tail() != 16 {
			t.Fatalf("V1Tail=%d after failed reopen syncDir, want 16", rf2.V1Tail())
		}
		if got, rErr := rf2.tables["bodies"].Retrieve(20); rErr != nil || !bytes.Equal(got, auditBodyPayload(20)) {
			t.Fatalf("V1 row 20 lost despite failed reopen syncDir: err=%v", rErr)
		}

		reopenSynced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			reopenSynced[filepath.Clean(name)]++
			return origSync(name)
		}
		if _, err := rf2.MigrateV2(V2MigrationOptions{
			Tables:        tables,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			t.Fatalf("reopen MigrateV2 retry after syncDir cleared: %v", err)
		}
		if rf2.V1Tail() != 32 {
			t.Fatalf("V1Tail=%d after cleared reopen syncDir, want 32", rf2.V1Tail())
		}
		if reopenSynced[manifestsPath] == 0 {
			t.Fatalf("expected reopen V1 reclamation to sync %s, synced=%v", manifestsPath, reopenSynced)
		}
	})
}

func TestMigrateV2OfflineTxIndexReloadFailureAndRetryReconciliation(t *testing.T) {
	tables := []string{"bodies", "tx_infos", "state_roots"}
	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[24:], number+1)
		return []TransactionIndexEntry{{
			Hash:     hash,
			Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
		}}, nil
	}

	t.Run("atomicOfflineReloadFailure", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)

		origOpenIdx := openTransactionIndexStoreForReload
		defer func() { openTransactionIndexStoreForReload = origOpenIdx }()

		idxFail := errors.New("transient offline tx-index reload failure")
		openTransactionIndexStoreForReload = func(ancientDir string) (*TransactionIndexStore, error) {
			return nil, idxFail
		}

		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			MaxSegments:                1,
			Online:                     false,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		})
		if !errors.Is(err, idxFail) {
			_ = f.Close()
			t.Fatalf("offline MigrateV2 err=%v, want %v", err, idxFail)
		}
		// Both live stores must stay unmodified when offline tx-index reload fails.
		if f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 {
			_ = f.Close()
			t.Fatalf("failed offline tx-index reload partially installed live state: v2=%d txIndex=%d",
				f.V2Coverage(), f.TransactionIndexCoverage())
		}

		// Clear transient failure and retry: must adopt durable [0,16) V2 +
		// tx-index and fuse [16,32) cleanly to 32/32.
		openTransactionIndexStoreForReload = origOpenIdx
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     false,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("retry offline MigrateV2 failed: %v", err)
		}
		if res.Start != 16 || res.End != 32 || res.TransactionIndexRuns != 1 {
			_ = f.Close()
			t.Fatalf("unexpected retry result=%+v", res)
		}
		if f.V2Coverage() != 32 || f.TransactionIndexCoverage() != 32 {
			_ = f.Close()
			t.Fatalf("after retry: v2=%d txIndex=%d, want 32/32", f.V2Coverage(), f.TransactionIndexCoverage())
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 32 || reopened.TransactionIndexCoverage() != 32 {
			t.Fatalf("reopened v2=%d txIndex=%d, want 32/32", reopened.V2Coverage(), reopened.TransactionIndexCoverage())
		}
	})

	t.Run("atomicOfflineReloadFailureKeepV1False", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)

		origOpenIdx := openTransactionIndexStoreForReload
		defer func() { openTransactionIndexStoreForReload = origOpenIdx }()

		idxFail := errors.New("transient offline KeepV1=false tx-index reload failure")
		openTransactionIndexStoreForReload = func(ancientDir string) (*TransactionIndexStore, error) {
			return nil, idxFail
		}

		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			MaxSegments:                1,
			Online:                     false,
			KeepV1:                     false,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		})
		if !errors.Is(err, idxFail) {
			_ = f.Close()
			t.Fatalf("offline KeepV1=false MigrateV2 err=%v, want %v", err, idxFail)
		}
		// V1 MUST NOT have been reclaimed before the atomic V2+index swap, so
		// live Ancient reads keep serving block 7 without an out-of-bounds gap.
		if f.V2Coverage() != 0 || f.TransactionIndexCoverage() != 0 || f.V1Tail() != 0 {
			_ = f.Close()
			t.Fatalf("failed offline KeepV1=false reload mutated live state: v2=%d txIndex=%d tail=%d",
				f.V2Coverage(), f.TransactionIndexCoverage(), f.V1Tail())
		}
		if got, rErr := f.Ancient("bodies", 7); rErr != nil || !bytes.Equal(got, auditBodyPayload(7)) {
			_ = f.Close()
			t.Fatalf("Ancient(bodies, 7) failed after failed offline reload: err=%v", rErr)
		}

		// Clear transient failure and retry: reconciles [0,16), reclaims V1,
		// fuses [16,32), and finishes cleanly at 32/32/32.
		openTransactionIndexStoreForReload = origOpenIdx
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     false,
			KeepV1:                     false,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("retry offline KeepV1=false MigrateV2 failed: %v", err)
		}
		if res.Start != 16 || res.End != 32 || res.TransactionIndexRuns != 1 {
			_ = f.Close()
			t.Fatalf("unexpected retry result=%+v", res)
		}
		if f.V2Coverage() != 32 || f.TransactionIndexCoverage() != 32 || f.V1Tail() != 32 {
			_ = f.Close()
			t.Fatalf("after retry: v2=%d txIndex=%d tail=%d, want 32/32/32",
				f.V2Coverage(), f.TransactionIndexCoverage(), f.V1Tail())
		}
		for _, n := range []uint64{7, 25} {
			if got, rErr := f.Ancient("bodies", n); rErr != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				_ = f.Close()
				t.Fatalf("Ancient(bodies, %d) after retry: err=%v", n, rErr)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 32 || reopened.TransactionIndexCoverage() != 32 || reopened.V1Tail() != 32 {
			t.Fatalf("reopened v2=%d txIndex=%d tail=%d, want 32/32/32",
				reopened.V2Coverage(), reopened.TransactionIndexCoverage(), reopened.V1Tail())
		}
	})

	t.Run("reconcilesPublishedTxIndexWhenV2AlreadyMatched", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)

		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			MaxSegments:                1,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 [0,16): %v", err)
		}
		if f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 16 {
			_ = f.Close()
			t.Fatalf("after [0,16): v2=%d txIndex=%d, want 16/16", f.V2Coverage(), f.TransactionIndexCoverage())
		}

		// Simulate a stale live tx-index store while durable V2 (16) and
		// durable tx-index (16) are both already on disk.
		f.replaceTransactionIndexStore(&TransactionIndexStore{base: filepath.Join(dir, transactionIndexDirectoryName)})
		if f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 0 {
			_ = f.Close()
			t.Fatalf("simulated stale txIndex: v2=%d txIndex=%d, want 16/0", f.V2Coverage(), f.TransactionIndexCoverage())
		}

		origSyncDir := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origSyncDir }()
		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origSyncDir(name)
		}

		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                     tables,
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			KeepV1:                     true,
			TransactionIndexPrefixBits: 8,
			TransactionIndexEntries:    txEntries,
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("retry MigrateV2 with stale live txIndex: %v", err)
		}
		if res.Start != 16 || res.End != 32 || res.TransactionIndexRuns != 1 {
			_ = f.Close()
			t.Fatalf("unexpected retry result=%+v", res)
		}
		if f.V2Coverage() != 32 || f.TransactionIndexCoverage() != 32 {
			_ = f.Close()
			t.Fatalf("after retry: v2=%d txIndex=%d, want 32/32", f.V2Coverage(), f.TransactionIndexCoverage())
		}
		txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
		if synced[txDir] == 0 {
			_ = f.Close()
			t.Fatalf("expected tx-index reconciliation to sync %s, synced=%v", txDir, synced)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
	})
}

func TestMigrateV2PostRenameSegmentSyncFailureCleansOrphan(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)

	origSegSync := v2SegmentSyncDir
	defer func() { v2SegmentSyncDir = origSegSync }()

	bodiesDir := filepath.Clean(filepath.Join(dir, "v2", "bodies"))
	syncFail := errors.New("injected post-rename segment syncDir failure")
	v2SegmentSyncDir = func(name string) error {
		if filepath.Clean(name) == bodiesDir {
			return syncFail
		}
		return origSegSync(name)
	}

	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        true,
	})
	if !errors.Is(err, syncFail) {
		t.Fatalf("MigrateV2 with failing post-rename syncDir err=%v, want %v", err, syncFail)
	}
	segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 16))
	if _, statErr := os.Stat(segPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected post-rename failed segment %s to be cleaned up, stat err=%v", segPath, statErr)
	}

	// Restore syncDir and confirm subsequent migration completes cleanly.
	v2SegmentSyncDir = origSegSync
	res, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        true,
	})
	if err != nil {
		t.Fatalf("retry MigrateV2 after syncDir restored: %v", err)
	}
	if res.End != 16 || f.V2Coverage() != 16 {
		t.Fatalf("retry result=%+v coverage=%d, want 16", res, f.V2Coverage())
	}
}

func TestMigrateV2RecoveredTxIndexRunRequiresRunsSyncDir(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 16)

	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var hash [32]byte
		binary.BigEndian.PutUint64(hash[24:], number+1)
		return []TransactionIndexEntry{{
			Hash:     hash,
			Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
		}}, nil
	}

	// Pre-populate a valid uncommitted .gtxi run file in tx-index/runs/ (no
	// tx-index/manifest.json), simulating a prior run rename whose syncDir
	// failed before manifest publication.
	runPath := TransactionIndexRunPath(dir, 0, 16)
	if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
		PrefixBits: AdaptiveTransactionIndexPrefixBits(16, 8),
		StartBlock: 0,
		EndBlock:   16,
		Iterate: func(yield func(TransactionIndexEntry) error) error {
			for n := uint64(0); n < 16; n++ {
				entries, err := txEntries(n, nil)
				if err != nil {
					return err
				}
				for _, entry := range entries {
					if err := yield(entry); err != nil {
						return err
					}
				}
			}
			return nil
		},
	}); err != nil {
		_ = f.Close()
		t.Fatalf("pre-build uncommitted .gtxi run: %v", err)
	}

	origSync := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origSync }()

	runsDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory))
	runsSyncFail := errors.New("injected recovered tx-index/runs syncDir failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == runsDir {
			return runsSyncFail
		}
		return origSync(name)
	}

	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:                     []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:              16,
		FrameBlocks:                8,
		Online:                     true,
		KeepV1:                     true,
		TransactionIndexPrefixBits: 8,
		TransactionIndexEntries:    txEntries,
	})
	if !errors.Is(err, runsSyncFail) {
		_ = f.Close()
		t.Fatalf("MigrateV2 recovering .gtxi with failing runs syncDir err=%v, want %v", err, runsSyncFail)
	}
	txManifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	if _, statErr := os.Stat(txManifestPath); !errors.Is(statErr, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("tx-index manifest must not be published when recovered runs syncDir fails, stat err=%v", statErr)
	}
	if f.TransactionIndexCoverage() != 0 {
		_ = f.Close()
		t.Fatalf("TransactionIndexCoverage=%d after failed runs syncDir, want 0", f.TransactionIndexCoverage())
	}

	// Restore syncDir with recording and retry: recovered run must sync runsDir
	// and publish both V2 and tx-index cleanly.
	synced := make(map[string]int)
	v2ReconcileSyncDir = func(name string) error {
		synced[filepath.Clean(name)]++
		return origSync(name)
	}
	res, err := f.MigrateV2(V2MigrationOptions{
		Tables:                     []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:              16,
		FrameBlocks:                8,
		Online:                     true,
		KeepV1:                     true,
		TransactionIndexPrefixBits: 8,
		TransactionIndexEntries:    txEntries,
	})
	if err != nil {
		_ = f.Close()
		t.Fatalf("retry MigrateV2 after runs syncDir cleared: %v", err)
	}
	if res.End != 16 || res.TransactionIndexRuns != 1 || f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 16 {
		_ = f.Close()
		t.Fatalf("unexpected retry state: res=%+v v2=%d txIndex=%d", res, f.V2Coverage(), f.TransactionIndexCoverage())
	}
	if synced[runsDir] == 0 {
		_ = f.Close()
		t.Fatalf("expected recovered .gtxi run to sync %s, synced=%v", runsDir, synced)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer: %v", err)
	}
	defer reopened.Close()
	if reopened.V2Coverage() != 16 || reopened.TransactionIndexCoverage() != 16 {
		t.Fatalf("reopened v2=%d txIndex=%d, want 16/16", reopened.V2Coverage(), reopened.TransactionIndexCoverage())
	}
}

func TestPruneTailFilesPostRenameIndexSyncFailureKeepsLiveOffsetsAligned(t *testing.T) {
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		copy(root[:8], "root----")
		binary.BigEndian.PutUint64(root[8:16], n)
		binary.BigEndian.PutUint64(root[16:24], ^n)
		binary.BigEndian.PutUint64(root[24:32], n*0x9e3779b97f4a7c15)
		return root[:]
	}
	seedDistinct := func(t *testing.T, f *Freezer, count uint64) {
		t.Helper()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < count; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%04d", n))); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("seedDistinct(%d): %v", count, err)
		}
	}
	// failOnStateRootsIndexRename deterministically injects syncFail strictly
	// when state_roots.ridx has just been renamed to its compacted size,
	// regardless of Go map iteration order over f.tables.
	failOnStateRootsIndexRename := func(dir string, origSize int64, syncFail error, origSync func(string) error) func(string) error {
		cleanDir := filepath.Clean(dir)
		idxPath := filepath.Join(dir, "state_roots.ridx")
		return func(name string) error {
			if filepath.Clean(name) == cleanDir {
				if stat, err := os.Stat(idxPath); err == nil && stat.Size() != origSize {
					return syncFail
				}
			}
			return origSync(name)
		}
	}
	pendingState := func(tab *freezerTable) (dirSync, cleanup bool) {
		tab.lock.RLock()
		defer tab.lock.RUnlock()
		return tab.tailDirSyncPending, tab.tailCleanupPending
	}

	t.Run("48DistinctRowsOfflineKeepV1False", func(t *testing.T) {
		dir := t.TempDir()
		// 128-byte shards hold exactly four 32-byte uncompressed state_roots per shard.
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		seedDistinct(t, f, 48)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		origStat, err := os.Stat(filepath.Join(dir, "state_roots.ridx"))
		if err != nil {
			_ = f.Close()
			t.Fatalf("stat state_roots.ridx: %v", err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		syncFail := errors.New("injected post-rename V1 index syncDir failure")
		atomicRenameSyncDir = failOnStateRootsIndexRename(dir, origStat.Size(), syncFail, origSync)

		// Offline migration of [0,16) publishes V2 [0,16), reloads live V2, then
		// reclaims V1 and fails post-rename syncDir deterministically on state_roots.
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        false,
			KeepV1:        false,
		})
		if !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("MigrateV2 err=%v, want %v", err, syncFail)
		}
		srTable := f.tables["state_roots"]
		if got := srTable.itemOffset.Load(); got != 16 {
			_ = f.Close()
			t.Fatalf("state_roots itemOffset=%d after post-rename sync failure, want 16", got)
		}
		dirSyncPend, cleanupPend := pendingState(srTable)
		if !dirSyncPend || !cleanupPend {
			_ = f.Close()
			t.Fatalf("state_roots pending=(%v,%v), want (true,true)", dirSyncPend, cleanupPend)
		}
		// Shards 0..3 MUST remain on disk until dir sync succeeds.
		for shard := uint32(0); shard < 4; shard++ {
			if _, statErr := os.Stat(srTable.dataFilePath(shard)); statErr != nil {
				_ = f.Close()
				t.Fatalf("shard %d unexpectedly deleted before dir sync: %v", shard, statErr)
			}
		}

		// Repeated prune on state_roots while syncDir still fails preserves
		// pending state and leaves shards 0..3 intact. Calling srTable directly
		// avoids map-iteration order choosing another table first.
		if _, err := srTable.pruneTailFiles(); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("repeated failing state_roots.pruneTailFiles err=%v, want %v", err, syncFail)
		}
		dirSyncPend, cleanupPend = pendingState(srTable)
		if !dirSyncPend || !cleanupPend {
			_ = f.Close()
			t.Fatalf("pending cleared despite repeated syncDir failure: (%v,%v)", dirSyncPend, cleanupPend)
		}

		// Live itemOffset must stay aligned with the reopened index file so row
		// 16 returns row 16 (not 32), and every surviving row 16..47 matches.
		for n := uint64(16); n < 48; n++ {
			got, rErr := srTable.Retrieve(n)
			if rErr != nil {
				_ = f.Close()
				t.Fatalf("state_roots.Retrieve(%d) after post-rename sync failure: %v", n, rErr)
			}
			if !bytes.Equal(got, distinctRoot(n)) {
				_ = f.Close()
				t.Fatalf("state_roots.Retrieve(%d) returned corrupted/shifted row: got %x want %x", n, got, distinctRoot(n))
			}
		}

		// Clear sync failure and finish migrating [16,48) on the SAME freezer.
		atomicRenameSyncDir = origSync
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        false,
			KeepV1:        false,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("retry MigrateV2 [16,48): %v", err)
		}
		if f.V2Coverage() != 48 || f.V1Tail() != 48 {
			_ = f.Close()
			t.Fatalf("final state: v2=%d tail=%d, want 48/48", f.V2Coverage(), f.V1Tail())
		}
		dirSyncPend, cleanupPend = pendingState(srTable)
		if dirSyncPend || cleanupPend {
			_ = f.Close()
			t.Fatalf("pending flags remained set after clean retry: (%v,%v)", dirSyncPend, cleanupPend)
		}
		for shard := uint32(0); shard < 4; shard++ {
			if _, statErr := os.Stat(srTable.dataFilePath(shard)); !errors.Is(statErr, os.ErrNotExist) {
				_ = f.Close()
				t.Fatalf("obsolete shard %d was not removed after retry, stat err=%v", shard, statErr)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		for n := uint64(0); n < 48; n++ {
			got, rErr := reopened.Ancient("state_roots", n)
			if rErr != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("reopened Ancient(state_roots, %d): err=%v match=%v", n, rErr, bytes.Equal(got, distinctRoot(n)))
			}
		}
	})

	t.Run("20RowsZeroSegmentSuffixReadable", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		seedDistinct(t, f, 20)
		if err := f.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		origStat, err := os.Stat(filepath.Join(dir, "state_roots.ridx"))
		if err != nil {
			t.Fatalf("stat state_roots.ridx: %v", err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		syncFail := errors.New("injected 20-row post-rename index syncDir failure")
		atomicRenameSyncDir = failOnStateRootsIndexRename(dir, origStat.Size(), syncFail, origSync)

		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        false,
			KeepV1:        false,
		})
		if !errors.Is(err, syncFail) {
			t.Fatalf("MigrateV2 err=%v, want %v", err, syncFail)
		}
		srTable := f.tables["state_roots"]
		if srTable.itemOffset.Load() != 16 {
			t.Fatalf("state_roots itemOffset=%d, want 16", srTable.itemOffset.Load())
		}
		for n := uint64(16); n < 20; n++ {
			got, rErr := f.Ancient("state_roots", n)
			if rErr != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("Ancient(state_roots, %d) after failed prune: err=%v match=%v", n, rErr, bytes.Equal(got, distinctRoot(n)))
			}
		}

		// Re-run MigrateV2() BEFORE explicit PruneTailFiles(): zero new segments
		// (Start=End=16), suffix [16,20) remains readable, and explicit
		// PruneTailFiles() then completes pending cleanup cleanly.
		atomicRenameSyncDir = origSync
		retryRes, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        false,
			KeepV1:        false,
		})
		if err != nil {
			t.Fatalf("zero-segment retry MigrateV2: %v", err)
		}
		if retryRes.Start != 16 || retryRes.End != 16 || retryRes.Segments != 0 {
			t.Fatalf("zero-segment retry result=%+v, want Start=16 End=16 Segments=0", retryRes)
		}
		for n := uint64(16); n < 20; n++ {
			got, rErr := f.Ancient("state_roots", n)
			if rErr != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("Ancient(state_roots, %d) after zero-segment retry: err=%v match=%v", n, rErr, bytes.Equal(got, distinctRoot(n)))
			}
		}
		if _, err := f.PruneTailFiles(); err != nil {
			t.Fatalf("retry PruneTailFiles: %v", err)
		}
		dirSyncPend, cleanupPend := pendingState(srTable)
		if dirSyncPend || cleanupPend {
			t.Fatalf("pending flags remained after retry PruneTailFiles: (%v,%v)", dirSyncPend, cleanupPend)
		}
		for shard := uint32(0); shard < 4; shard++ {
			if _, statErr := os.Stat(srTable.dataFilePath(shard)); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("obsolete shard %d remained after retry PruneTailFiles: stat err=%v", shard, statErr)
			}
		}
		for n := uint64(16); n < 20; n++ {
			got, rErr := f.Ancient("state_roots", n)
			if rErr != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("Ancient(state_roots, %d) after retry PruneTailFiles: err=%v match=%v", n, rErr, bytes.Equal(got, distinctRoot(n)))
			}
		}
	})

	t.Run("allHiddenThenAppendNoCorruption", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		// Use 15 (not 16) 32-byte roots in 128-byte shards so shard 3 holds 96
		// bytes (96+32 == 128 <= 128): capacity rollover does NOT trigger, so
		// only the empty-compacted-index reset path prevents corruption/leaks.
		seedDistinct(t, f, 15)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		origStat, err := os.Stat(filepath.Join(dir, "state_roots.ridx"))
		if err != nil {
			_ = f.Close()
			t.Fatalf("stat state_roots.ridx: %v", err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		syncFail := errors.New("injected all-hidden post-rename index syncDir failure")
		atomicRenameSyncDir = failOnStateRootsIndexRename(dir, origStat.Size(), syncFail, origSync)

		if _, err := f.TruncateTail(15); err != nil {
			_ = f.Close()
			t.Fatalf("TruncateTail(15): %v", err)
		}
		if _, err := f.PruneTailFiles(); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("PruneTailFiles err=%v, want %v", err, syncFail)
		}
		srTable := f.tables["state_roots"]
		if srTable.itemOffset.Load() != 15 {
			_ = f.Close()
			t.Fatalf("state_roots itemOffset=%d, want 15", srTable.itemOffset.Load())
		}

		// While dir sync still fails, appending row 15 MUST fail closed.
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 15, auditBodyPayload(15)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 15, []byte("tx-0015")); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 15, distinctRoot(15))
		}); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("ModifyAncients(15) while dir sync failing err=%v, want %v", err, syncFail)
		}

		// Restore syncDir and append row 15 directly without explicit
		// PruneTailFiles: must sync dir, remove dead shards 0..2, truncate shard
		// 3 to 0, and write row 15 at offset 0 of shard 3 with zero dead shards.
		atomicRenameSyncDir = origSync
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 15, auditBodyPayload(15)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 15, []byte("tx-0015")); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 15, distinctRoot(15))
		}); err != nil {
			_ = f.Close()
			t.Fatalf("ModifyAncients(15): %v", err)
		}
		got, err := f.Ancient("state_roots", 15)
		if err != nil || !bytes.Equal(got, distinctRoot(15)) {
			_ = f.Close()
			t.Fatalf("Ancient(state_roots, 15) after all-hidden sync failure + append: err=%v len=%d match=%v",
				err, len(got), bytes.Equal(got, distinctRoot(15)))
		}
		for shard := uint32(0); shard < 3; shard++ {
			if _, statErr := os.Stat(srTable.dataFilePath(shard)); !errors.Is(statErr, os.ErrNotExist) {
				_ = f.Close()
				t.Fatalf("obsolete shard %d remained after empty-index append reset: stat err=%v", shard, statErr)
			}
		}
		shard3Stat, err := os.Stat(srTable.dataFilePath(3))
		if err != nil || shard3Stat.Size() != 32 {
			_ = f.Close()
			t.Fatalf("expected shard 3 reused at offset 0 with size 32, stat=%v err=%v", shard3Stat, err)
		}
		if _, statErr := os.Stat(srTable.dataFilePath(4)); !errors.Is(statErr, os.ErrNotExist) {
			_ = f.Close()
			t.Fatalf("unexpected rollover shard 4 created: stat err=%v", statErr)
		}
		dirSyncPend, cleanupPend := pendingState(srTable)
		if dirSyncPend || cleanupPend {
			_ = f.Close()
			t.Fatalf("pending flags remained after empty-index append reset: (%v,%v)", dirSyncPend, cleanupPend)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		got, err = reopened.Ancient("state_roots", 15)
		if err != nil || !bytes.Equal(got, distinctRoot(15)) {
			t.Fatalf("reopened Ancient(state_roots, 15): err=%v match=%v", err, bytes.Equal(got, distinctRoot(15)))
		}
	})
}

func TestFreezerTablePendingDirSyncBlocksFlushOffsetAndDestructiveOps(t *testing.T) {
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		copy(root[:8], "p1root--")
		binary.BigEndian.PutUint64(root[8:16], n)
		binary.BigEndian.PutUint64(root[16:24], ^n)
		binary.BigEndian.PutUint64(root[24:32], n*0x9e3779b97f4a7c15)
		return root[:]
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 48; n++ {
			if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%04d", n))); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatalf("seed 48 rows: %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("Sync: %v", err)
	}

	srTable := f.tables["state_roots"]
	const origFlushOffset = int64(49 * indexEntrySize) // 294B
	if srTable.metadata.flushOffset != origFlushOffset {
		_ = f.Close()
		t.Fatalf("initial flushOffset=%d, want %d", srTable.metadata.flushOffset, origFlushOffset)
	}

	origSync := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origSync }()

	cleanDir := filepath.Clean(dir)
	idxPath := filepath.Join(dir, "state_roots.ridx")
	syncFail := errors.New("injected persistent V1 dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == cleanDir {
			if stat, err := os.Stat(idxPath); err == nil && stat.Size() != origFlushOffset {
				return syncFail
			}
		}
		return origSync(name)
	}

	if _, err := f.TruncateTail(16); err != nil {
		_ = f.Close()
		t.Fatalf("TruncateTail(16): %v", err)
	}
	if _, err := f.PruneTailFiles(); !errors.Is(err, syncFail) {
		_ = f.Close()
		t.Fatalf("PruneTailFiles err=%v, want %v", err, syncFail)
	}

	// While dir sync remains broken, Sync(), TruncateHead(), and Close() MUST
	// fail closed without rewinding flushOffset to 198B or deleting shards.
	if err := f.Sync(); !errors.Is(err, syncFail) {
		_ = f.Close()
		t.Fatalf("Sync with pending dir sync err=%v, want %v", err, syncFail)
	}
	if srTable.metadata.flushOffset != origFlushOffset {
		_ = f.Close()
		t.Fatalf("Sync rewound flushOffset to %d before dir sync, want %d", srTable.metadata.flushOffset, origFlushOffset)
	}
	if _, err := f.TruncateHead(40); !errors.Is(err, syncFail) {
		_ = f.Close()
		t.Fatalf("TruncateHead(40) with pending dir sync err=%v, want %v", err, syncFail)
	}
	if srTable.metadata.flushOffset != origFlushOffset || f.head.Load() != 48 {
		_ = f.Close()
		t.Fatalf("TruncateHead mutated state before dir sync: flushOffset=%d head=%d",
			srTable.metadata.flushOffset, f.head.Load())
	}
	for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
		if got := f.tables[kind].items.Load(); got != 48 {
			_ = f.Close()
			t.Fatalf("TruncateHead mutated sibling table %s items=%d before dir sync, want 48", kind, got)
		}
	}
	if _, statErr := os.Stat(srTable.dataFilePath(11)); statErr != nil {
		_ = f.Close()
		t.Fatalf("TruncateHead removed shard 11 before dir sync: %v", statErr)
	}
	if err := f.Close(); !errors.Is(err, syncFail) {
		t.Fatalf("Close with pending dir sync err=%v, want %v", err, syncFail)
	}
	readDiskFlushOffset := func(label string) int64 {
		t.Helper()
		mf, err := os.Open(filepath.Join(dir, "state_roots.meta"))
		if err != nil {
			t.Fatalf("%s: open state_roots.meta: %v", label, err)
		}
		defer mf.Close()
		meta := decodeV2(mf)
		if meta == nil {
			t.Fatalf("%s: decodeV2(state_roots.meta) returned nil", label)
		}
		return meta.flushOffset
	}
	if got := readDiskFlushOffset("after failed Close"); got != origFlushOffset {
		t.Fatalf("on-disk state_roots.meta flushOffset=%d after failed Close, want %d", got, origFlushOffset)
	}

	// Writable reopen while dir sync still fails MUST also fail closed before
	// rewinding flushOffset or deleting shards 0..3.
	if reopenedFail, err := NewFreezer(dir, "", false, 128, auditTableConfigs()); !errors.Is(err, syncFail) {
		if reopenedFail != nil {
			_ = reopenedFail.Close()
		}
		t.Fatalf("writable NewFreezer while dir sync failing err=%v, want %v", err, syncFail)
	}
	if got := readDiskFlushOffset("after failed writable NewFreezer"); got != origFlushOffset {
		t.Fatalf("on-disk state_roots.meta flushOffset=%d after failed writable reopen, want %d", got, origFlushOffset)
	}
	for shard := uint32(0); shard < 4; shard++ {
		if _, statErr := os.Stat(filepath.Join(dir, fmt.Sprintf("state_roots.%04d.rdat", shard))); statErr != nil {
			t.Fatalf("shard %d removed despite failed writable reopen dir sync: %v", shard, statErr)
		}
	}

	// Once dir sync recovers, writable reopen succeeds, cleans shards 0..3, and
	// preserves every surviving row [16,48).
	atomicRenameSyncDir = origSync
	reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer after syncDir cleared: %v", err)
	}
	defer reopened.Close()
	for shard := uint32(0); shard < 4; shard++ {
		if _, statErr := os.Stat(filepath.Join(dir, fmt.Sprintf("state_roots.%04d.rdat", shard))); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("obsolete shard %d remained after clean writable reopen: stat err=%v", shard, statErr)
		}
	}
	for n := uint64(16); n < 48; n++ {
		got, rErr := reopened.Ancient("state_roots", n)
		if rErr != nil || !bytes.Equal(got, distinctRoot(n)) {
			t.Fatalf("reopened Ancient(state_roots, %d): err=%v match=%v", n, rErr, bytes.Equal(got, distinctRoot(n)))
		}
	}
}

func TestFreezerTxIndexManifestSyncRetryOnPublishAndCompaction(t *testing.T) {
	buildRun := func(t *testing.T, dir string, start, end uint64) TransactionIndexBuildResult {
		t.Helper()
		res, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
			PrefixBits: AdaptiveTransactionIndexPrefixBits(end-start, 8),
			StartBlock: start,
			EndBlock:   end,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for n := start; n < end; n++ {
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
			t.Fatalf("BuildTransactionIndexRun [%d,%d): %v", start, end, err)
		}
		return res
	}

	t.Run("publishReconciliationRequiresManifestDirSync", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}
		run0 := buildRun(t, dir, 0, 16)

		origAtomicSync := atomicRenameSyncDir
		origReconcileSync := v2ReconcileSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomicSync
			v2ReconcileSyncDir = origReconcileSync
		}()

		txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
		manifestSyncFail := errors.New("injected tx-index manifest dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return manifestSyncFail
			}
			return origAtomicSync(name)
		}
		// Manifest rename succeeds, dir sync fails -> live f.txIndex stays at 0.
		if err := f.PublishTransactionIndexRun(run0); !errors.Is(err, manifestSyncFail) {
			_ = f.Close()
			t.Fatalf("initial PublishTransactionIndexRun err=%v, want %v", err, manifestSyncFail)
		}
		if f.TransactionIndexCoverage() != 0 {
			_ = f.Close()
			t.Fatalf("live txIndex coverage=%d after manifest sync failure, want 0", f.TransactionIndexCoverage())
		}

		// Retry while reconcile dir sync still fails: MUST NOT adopt or return nil.
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return manifestSyncFail
			}
			return origReconcileSync(name)
		}
		if err := f.PublishTransactionIndexRun(run0); !errors.Is(err, manifestSyncFail) {
			_ = f.Close()
			t.Fatalf("retry PublishTransactionIndexRun with failing dir sync err=%v, want %v", err, manifestSyncFail)
		}
		if f.TransactionIndexCoverage() != 0 {
			_ = f.Close()
			t.Fatalf("failed reconcile installed txIndex coverage=%d, want 0", f.TransactionIndexCoverage())
		}

		// Restore dir sync with recording: retry syncs tx-index/ and succeeds.
		atomicRenameSyncDir = origAtomicSync
		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcileSync(name)
		}
		if err := f.PublishTransactionIndexRun(run0); err != nil {
			_ = f.Close()
			t.Fatalf("retry PublishTransactionIndexRun after sync cleared: %v", err)
		}
		if f.TransactionIndexCoverage() != 16 || synced[txDir] == 0 {
			_ = f.Close()
			t.Fatalf("after cleared publish retry: coverage=%d synced=%v", f.TransactionIndexCoverage(), synced)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen + idempotent PublishTransactionIndexRun must also sync tx-index/.
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return manifestSyncFail
			}
			return origReconcileSync(name)
		}
		if err := reopened.PublishTransactionIndexRun(run0); !errors.Is(err, manifestSyncFail) {
			t.Fatalf("reopen idempotent PublishTransactionIndexRun err=%v, want %v", err, manifestSyncFail)
		}
		v2ReconcileSyncDir = origReconcileSync
		if err := reopened.PublishTransactionIndexRun(run0); err != nil {
			t.Fatalf("reopen idempotent PublishTransactionIndexRun after sync cleared: %v", err)
		}
	})

	t.Run("compactionReconciliationRequiresManifestDirSync", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2: %v", err)
		}
		run0 := buildRun(t, dir, 0, 16)
		run1 := buildRun(t, dir, 16, 32)
		if err := f.PublishTransactionIndexRun(run0); err != nil {
			t.Fatalf("publish run0: %v", err)
		}
		if err := f.PublishTransactionIndexRun(run1); err != nil {
			t.Fatalf("publish run1: %v", err)
		}

		origAtomicSync := atomicRenameSyncDir
		origReconcileSync := v2ReconcileSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomicSync
			v2ReconcileSyncDir = origReconcileSync
		}()

		txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
		manifestSyncFail := errors.New("injected compaction manifest dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return manifestSyncFail
			}
			return origAtomicSync(name)
		}
		if _, err := f.CompactTransactionIndexTail(); !errors.Is(err, manifestSyncFail) {
			t.Fatalf("initial CompactTransactionIndexTail err=%v, want %v", err, manifestSyncFail)
		}

		// Retry while reconcile dir sync still fails: MUST abort before adopting
		// merged manifest or deleting obsolete pre-compaction runs.
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return manifestSyncFail
			}
			return origReconcileSync(name)
		}
		if _, err := f.CompactTransactionIndexTail(); !errors.Is(err, manifestSyncFail) {
			t.Fatalf("retry CompactTransactionIndexTail with failing dir sync err=%v, want %v", err, manifestSyncFail)
		}
		for _, oldPath := range []string{run0.Path, run1.Path} {
			if _, statErr := os.Stat(oldPath); statErr != nil {
				t.Fatalf("obsolete run %s deleted before manifest dir sync: %v", oldPath, statErr)
			}
		}

		// Restore dir sync with recording: retry syncs tx-index/, installs merged
		// run [0,32), and reclaims obsolete [0,16) and [16,32) runs.
		atomicRenameSyncDir = origAtomicSync
		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcileSync(name)
		}
		if _, err := f.CompactTransactionIndexTail(); err != nil {
			t.Fatalf("retry CompactTransactionIndexTail after sync cleared: %v", err)
		}
		if synced[txDir] == 0 {
			t.Fatalf("expected compaction reconciliation to sync %s, synced=%v", txDir, synced)
		}
		for _, oldPath := range []string{run0.Path, run1.Path} {
			if _, statErr := os.Stat(oldPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("obsolete run %s remained after clean compaction retry: stat err=%v", oldPath, statErr)
			}
		}
		if f.TransactionIndexCoverage() != 32 {
			t.Fatalf("TransactionIndexCoverage=%d, want 32", f.TransactionIndexCoverage())
		}
	})

	t.Run("mergePublishRequiresRunsDirSync", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2: %v", err)
		}
		if err := f.PublishTransactionIndexRun(buildRun(t, dir, 0, 16)); err != nil {
			t.Fatalf("publish run0: %v", err)
		}
		if err := f.PublishTransactionIndexRun(buildRun(t, dir, 16, 32)); err != nil {
			t.Fatalf("publish run1: %v", err)
		}

		origReconcileSync := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcileSync }()

		runsDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName, transactionIndexRunsDirectory))
		runsSyncFail := errors.New("injected merge publish runs syncDir failure")
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == runsDir {
				return runsSyncFail
			}
			return origReconcileSync(name)
		}
		if _, err := f.CompactTransactionIndexTail(); !errors.Is(err, runsSyncFail) {
			t.Fatalf("CompactTransactionIndexTail with failing runs dir sync err=%v, want %v", err, runsSyncFail)
		}
		manifest, err := readTransactionIndexManifest(filepath.Join(dir, transactionIndexDirectoryName))
		if err != nil || len(manifest.Runs) != 2 {
			t.Fatalf("manifest changed despite failed merge runs dir sync: runs=%+v err=%v", manifest.Runs, err)
		}

		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcileSync(name)
		}
		if merged, err := f.CompactTransactionIndexTail(); err != nil || !merged {
			t.Fatalf("CompactTransactionIndexTail retry = %v/%v, want true/nil", merged, err)
		}
		if synced[runsDir] == 0 {
			t.Fatalf("expected merge publish to sync %s, synced=%v", runsDir, synced)
		}
		manifest, err = readTransactionIndexManifest(filepath.Join(dir, transactionIndexDirectoryName))
		if err != nil || len(manifest.Runs) != 1 || manifest.Runs[0].EndBlock != 32 {
			t.Fatalf("manifest after merge retry=%+v err=%v", manifest.Runs, err)
		}
	})
}

func TestFreezerSyncSerializedWithConcurrentModifyAncients(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}

	appendRange := func(start, end uint64) error {
		_, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := start; n < end; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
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
		return err
	}

	// Phase 1: deterministic mutual-exclusion proof using testBeforeSyncTables.
	// Sync() holds writeLock across table flushes, so a concurrent ModifyAncients
	// must block until Sync() completes flushing items [0,6) to flushOffset=42.
	if err := appendRange(0, 4); err != nil {
		_ = f.Close()
		t.Fatalf("seed [0,4): %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("baseline Sync: %v", err)
	}
	if err := appendRange(4, 6); err != nil {
		_ = f.Close()
		t.Fatalf("append [4,6): %v", err)
	}
	srTable := f.tables["state_roots"]
	const (
		baselineFlushOffset = int64(5 * indexEntrySize) // 30B for 4 items
		syncFlushOffset     = int64(7 * indexEntrySize) // 42B for 6 items
	)
	if srTable.metadata.flushOffset != baselineFlushOffset {
		_ = f.Close()
		t.Fatalf("pre-Sync flushOffset=%d, want %d", srTable.metadata.flushOffset, baselineFlushOffset)
	}

	inSync := make(chan struct{})
	releaseSync := make(chan struct{})
	f.testBeforeSyncTables = func() {
		close(inSync)
		<-releaseSync
	}
	syncDone := make(chan error, 1)
	go func() { syncDone <- f.Sync() }()
	<-inSync

	if f.writeLock.TryLock() {
		f.writeLock.Unlock()
		close(releaseSync)
		<-syncDone
		_ = f.Close()
		t.Fatal("Sync() did not hold writeLock while inside testBeforeSyncTables")
	}

	appendDone := make(chan error, 1)
	go func() { appendDone <- appendRange(6, 7) }()

	select {
	case err := <-appendDone:
		close(releaseSync)
		<-syncDone
		_ = f.Close()
		t.Fatalf("ModifyAncients completed while Sync() held writeLock (err=%v)", err)
	case <-time.After(30 * time.Millisecond):
	}
	if f.head.Load() != 6 {
		close(releaseSync)
		<-syncDone
		<-appendDone
		_ = f.Close()
		t.Fatalf("head advanced to %d while Sync() held writeLock, want 6", f.head.Load())
	}

	close(releaseSync)
	if err := <-syncDone; err != nil {
		<-appendDone
		_ = f.Close()
		t.Fatalf("hooked Sync failed: %v", err)
	}
	if err := <-appendDone; err != nil {
		_ = f.Close()
		t.Fatalf("blocked ModifyAncients failed: %v", err)
	}
	f.testBeforeSyncTables = nil
	if f.head.Load() != 7 {
		_ = f.Close()
		t.Fatalf("head=%d after serialized Sync+ModifyAncients, want 7", f.head.Load())
	}
	// Sync() must have flushed [0,6) (42B) BEFORE ModifyAncients wrote item 6
	// (48B), leaving flushOffset at exactly 42B until the next Sync().
	srTable.lock.RLock()
	gotIntermediateFlush := srTable.metadata.flushOffset
	srTable.lock.RUnlock()
	if gotIntermediateFlush != syncFlushOffset {
		_ = f.Close()
		t.Fatalf("intermediate flushOffset=%d, want %d (proving Sync completed before ModifyAncients appended)", gotIntermediateFlush, syncFlushOffset)
	}

	// Phase 2: high-contention concurrent stress loop under -race.
	const total = uint64(160)
	stopSync := make(chan struct{})
	syncErrCh := make(chan error, 1)
	go func() {
		for {
			select {
			case <-stopSync:
				syncErrCh <- nil
				return
			default:
				if err := f.Sync(); err != nil {
					syncErrCh <- err
					return
				}
				runtime.Gosched()
			}
		}
	}()

	for base := uint64(7); base < total; base += 4 {
		end := min(base+4, total)
		if err := appendRange(base, end); err != nil {
			close(stopSync)
			<-syncErrCh
			_ = f.Close()
			t.Fatalf("ModifyAncients(%d..%d): %v", base, end, err)
		}
	}
	close(stopSync)
	if err := <-syncErrCh; err != nil {
		_ = f.Close()
		t.Fatalf("concurrent Sync failed: %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("final Sync: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer: %v", err)
	}
	defer reopened.Close()
	if reopened.head.Load() != total {
		t.Fatalf("reopened head=%d, want %d", reopened.head.Load(), total)
	}
	for n := uint64(0); n < total; n++ {
		got, err := reopened.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("reopened Ancient(bodies, %d): err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
	}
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

func TestMigrateV2StaleRecoveredTxIndexRunAfterTruncateHeadIsRebuilt(t *testing.T) {
	makeHash := func(tag byte, n uint64) [32]byte {
		var h [32]byte
		h[0] = tag
		h[1] = byte(n)
		binary.BigEndian.PutUint64(h[24:], n+1)
		return h
	}

	for _, tc := range []struct {
		name   string
		etlBuf int
	}{
		{name: "inMemoryETL", etlBuf: 0},
		{name: "spilledETL", etlBuf: 256},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			auditSeedFreezerV1(t, f, 16)

			// Build an uncommitted .gtxi run for [0,16) containing OLD hashes
			// (tag 0xAA), simulating a run left behind before TruncateHead.
			runPath := TransactionIndexRunPath(dir, 0, 16)
			if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
				PrefixBits: AdaptiveTransactionIndexPrefixBits(16, 8),
				StartBlock: 0,
				EndBlock:   16,
				Iterate: func(yield func(TransactionIndexEntry) error) error {
					for n := uint64(0); n < 16; n++ {
						if err := yield(TransactionIndexEntry{
							Hash:     makeHash(0xAA, n),
							Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
						}); err != nil {
							return err
						}
					}
					return nil
				},
			}); err != nil {
				_ = f.Close()
				t.Fatalf("pre-build stale .gtxi run: %v", err)
			}

			// TruncateHead(0) and re-append 16 replacement blocks (same cardinality!)
			// whose transactions carry NEW hashes (tag 0xBB).
			if _, err := f.TruncateHead(0); err != nil {
				_ = f.Close()
				t.Fatalf("TruncateHead(0): %v", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 16; n++ {
					body := append([]byte("replacement-"), auditBodyPayload(n)...)
					if err := op.AppendRaw("bodies", n, body); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("new-tx-%d", n))); err != nil {
						return err
					}
					var root [32]byte
					root[0] = 0xBB
					binary.BigEndian.PutUint64(root[24:], n)
					if err := op.AppendRaw("state_roots", n, root[:]); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				_ = f.Close()
				t.Fatalf("re-append replacement blocks: %v", err)
			}

			res, err := f.MigrateV2(V2MigrationOptions{
				Tables:                         []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks:                  16,
				FrameBlocks:                    8,
				Online:                         true,
				KeepV1:                         true,
				TransactionIndexPrefixBits:     8,
				TransactionIndexETLBufferBytes: tc.etlBuf,
				TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
					return []TransactionIndexEntry{{
						Hash:     makeHash(0xBB, number),
						Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
					}}, nil
				},
			})
			if err != nil {
				_ = f.Close()
				t.Fatalf("MigrateV2 over stale equal-cardinality .gtxi run: %v", err)
			}
			if res.End != 16 || res.TransactionIndexRuns != 1 || f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 16 {
				_ = f.Close()
				t.Fatalf("unexpected MigrateV2 state: res=%+v v2=%d txIndex=%d", res, f.V2Coverage(), f.TransactionIndexCoverage())
			}

			verifyIndex := func(target *Freezer, label string) {
				for n := uint64(0); n < 16; n++ {
					wantLoc := transactionLocationMarker | n<<transactionLocationOrdinalBits
					gotNew, err := target.TransactionIndexCandidates(makeHash(0xBB, n))
					if err != nil || len(gotNew) != 1 || gotNew[0] != wantLoc {
						t.Fatalf("%s: new hash[%d] candidates=%v err=%v, want [%d]", label, n, gotNew, err, wantLoc)
					}
					gotStale, err := target.TransactionIndexCandidates(makeHash(0xAA, n))
					if err != nil || len(gotStale) != 0 {
						t.Fatalf("%s: stale pre-TruncateHead hash[%d] leaked into published index: candidates=%v err=%v", label, n, gotStale, err)
					}
				}
			}
			verifyIndex(f, "live")
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen NewFreezer: %v", err)
			}
			defer reopened.Close()
			verifyIndex(reopened, "reopened")
		})
	}
}

func TestMigrateV2StaleRecoveredTxIndexRunVariants(t *testing.T) {
	makeEntry := func(prefixByte, suffixTag byte, block, ordinal uint64) TransactionIndexEntry {
		var h [32]byte
		h[0] = prefixByte
		h[1] = suffixTag
		h[2] = byte(block)
		binary.BigEndian.PutUint64(h[24:], block+1)
		return TransactionIndexEntry{
			Hash:     h,
			Location: transactionLocationMarker | block<<transactionLocationOrdinalBits | ordinal,
		}
	}

	buildStaleRun := func(t *testing.T, dir string, entries []TransactionIndexEntry) {
		t.Helper()
		runPath := TransactionIndexRunPath(dir, 0, 16)
		if _, err := BuildTransactionIndexRun(runPath, TransactionIndexBuildOptions{
			PrefixBits: AdaptiveTransactionIndexPrefixBits(uint64(len(entries)), 8),
			StartBlock: 0,
			EndBlock:   16,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for _, e := range entries {
					if err := yield(e); err != nil {
						return err
					}
				}
				return nil
			},
		}); err != nil {
			t.Fatalf("pre-build stale .gtxi run: %v", err)
		}
	}

	type variant struct {
		name      string
		stale     []TransactionIndexEntry
		current   []TransactionIndexEntry
		forbidden []TransactionIndexEntry
	}

	var lateStale, lateCurrent []TransactionIndexEntry
	for n := uint64(0); n < 16; n++ {
		e := makeEntry(byte(n), 0x11, n, 0)
		lateStale = append(lateStale, e)
		if n == 15 {
			lateCurrent = append(lateCurrent, makeEntry(byte(n), 0x22, n, 0))
		} else {
			lateCurrent = append(lateCurrent, e)
		}
	}

	var locStale, locCurrent []TransactionIndexEntry
	for n := uint64(0); n < 16; n++ {
		locStale = append(locStale, makeEntry(byte(n), 0x33, n, 0))
		ord := uint64(0)
		if n == 7 {
			ord = 3
		}
		locCurrent = append(locCurrent, makeEntry(byte(n), 0x33, n, ord))
	}

	var suffixStale, suffixCurrent []TransactionIndexEntry
	for n := uint64(0); n < 16; n++ {
		// Same 8-bit prefix (0x42) across every entry; only suffix bytes differ.
		suffixStale = append(suffixStale, makeEntry(0x42, 0x10+byte(n), n, 0))
		suffixCurrent = append(suffixCurrent, makeEntry(0x42, 0x80+byte(n), n, 0))
	}

	variants := []variant{
		{
			name:      "lateMismatch",
			stale:     lateStale,
			current:   lateCurrent,
			forbidden: []TransactionIndexEntry{lateStale[15]},
		},
		{
			name:    "locationOnlyMismatch",
			stale:   locStale,
			current: locCurrent,
		},
		{
			name:      "suffixOnlyMismatch",
			stale:     suffixStale,
			current:   suffixCurrent,
			forbidden: suffixStale,
		},
		{
			name:      "asymmetricEmpty_nonEmptyStaleVsEmptySource",
			stale:     lateStale,
			current:   nil,
			forbidden: lateStale,
		},
		{
			name:    "asymmetricEmpty_emptyStaleVsNonEmptySource",
			stale:   nil,
			current: lateCurrent,
		},
	}

	for _, tc := range variants {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			auditSeedFreezerV1(t, f, 16)
			buildStaleRun(t, dir, tc.stale)

			byBlock := make(map[uint64][]TransactionIndexEntry, len(tc.current))
			for _, e := range tc.current {
				blk := transactionIndexLocationBlock(e.Location)
				byBlock[blk] = append(byBlock[blk], e)
			}

			res, err := f.MigrateV2(V2MigrationOptions{
				Tables:                     []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks:              16,
				FrameBlocks:                8,
				Online:                     true,
				KeepV1:                     true,
				TransactionIndexPrefixBits: 8,
				TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
					return byBlock[number], nil
				},
			})
			if err != nil {
				_ = f.Close()
				t.Fatalf("MigrateV2(%s): %v", tc.name, err)
			}
			if res.End != 16 || res.TransactionIndexRuns != 1 || res.TransactionIndexRows != uint64(len(tc.current)) || f.TransactionIndexCoverage() != 16 {
				_ = f.Close()
				t.Fatalf("MigrateV2(%s) result=%+v txIndexCoverage=%d, want End=16 Runs=1 Rows=%d Coverage=16",
					tc.name, res, f.TransactionIndexCoverage(), len(tc.current))
			}
			manifest, err := readTransactionIndexManifest(filepath.Join(dir, transactionIndexDirectoryName))
			if err != nil || len(manifest.Runs) != 1 || manifest.Runs[0].StartBlock != 0 || manifest.Runs[0].EndBlock != 16 || manifest.Runs[0].Rows != uint64(len(tc.current)) {
				_ = f.Close()
				t.Fatalf("MigrateV2(%s) manifest=%+v err=%v, want 1 run [0,16) rows=%d", tc.name, manifest, err, len(tc.current))
			}

			verify := func(target *Freezer, label string) {
				if target.TransactionIndexCoverage() != 16 {
					t.Fatalf("%s/%s: TransactionIndexCoverage=%d, want 16", tc.name, label, target.TransactionIndexCoverage())
				}
				for _, want := range tc.current {
					got, err := target.TransactionIndexCandidates(want.Hash)
					if err != nil || len(got) != 1 || got[0] != want.Location {
						t.Fatalf("%s/%s: current hash %x candidates=%v err=%v, want [%d]",
							tc.name, label, want.Hash[:4], got, err, want.Location)
					}
				}
				for _, bad := range tc.forbidden {
					got, err := target.TransactionIndexCandidates(bad.Hash)
					if err != nil || len(got) != 0 {
						t.Fatalf("%s/%s: stale hash %x leaked candidates=%v err=%v",
							tc.name, label, bad.Hash[:4], got, err)
					}
				}
			}
			verify(f, "live")
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen NewFreezer: %v", err)
			}
			defer reopened.Close()
			if reopened.txIndex == nil || len(reopened.txIndex.runs) != 1 || reopened.txIndex.runs[0].Rows() != uint64(len(tc.current)) {
				t.Fatalf("%s/reopened: unexpected txIndex runs=%v", tc.name, reopened.txIndex)
			}
			if err := reopened.txIndex.runs[0].Verify(); err != nil {
				t.Fatalf("%s/reopened: Verify() failed: %v", tc.name, err)
			}
			verify(reopened, "reopened")
		})
	}
}

func TestModifyAncientsPendingDirSyncPreflightAndFlushOffsetSettlement(t *testing.T) {
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		copy(root[:8], "preflt--")
		binary.BigEndian.PutUint64(root[8:16], n)
		binary.BigEndian.PutUint64(root[16:24], ^n)
		binary.BigEndian.PutUint64(root[24:32], n*0x9e3779b97f4a7c15)
		return root[:]
	}
	appendRow := func(f *Freezer, start, end uint64) error {
		_, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := start; n < end; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%04d", n))); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		})
		return err
	}

	setupPartialPending := func(t *testing.T) (string, *Freezer, *freezerTable, error, func()) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		// 19 rows -> state_roots has shards 0..3 full (rows 0..15) and shard 4
		// with 3 rows (rows 16..18 = 96B). Index is 20*6 = 120B, flushOffset = 120.
		if err := appendRow(f, 0, 19); err != nil {
			_ = f.Close()
			t.Fatalf("seed 19 rows: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		srTable := f.tables["state_roots"]
		const origFlushOffset = int64(20 * indexEntrySize) // 120B
		if srTable.metadata.flushOffset != origFlushOffset {
			_ = f.Close()
			t.Fatalf("initial flushOffset=%d, want %d", srTable.metadata.flushOffset, origFlushOffset)
		}
		origSync := atomicRenameSyncDir
		cleanDir := filepath.Clean(dir)
		idxPath := filepath.Join(dir, "state_roots.ridx")
		syncFail := errors.New("injected 19-row pending dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == cleanDir {
				if stat, err := os.Stat(idxPath); err == nil && stat.Size() != origFlushOffset {
					return syncFail
				}
			}
			return origSync(name)
		}
		if _, err := f.TruncateTail(16); err != nil {
			atomicRenameSyncDir = origSync
			_ = f.Close()
			t.Fatalf("TruncateTail(16): %v", err)
		}
		if _, err := f.PruneTailFiles(); !errors.Is(err, syncFail) {
			atomicRenameSyncDir = origSync
			_ = f.Close()
			t.Fatalf("PruneTailFiles err=%v, want %v", err, syncFail)
		}
		if srTable.itemOffset.Load() != 16 || srTable.metadata.flushOffset != origFlushOffset {
			atomicRenameSyncDir = origSync
			_ = f.Close()
			t.Fatalf("post-prune state: itemOffset=%d flushOffset=%d, want 16/120", srTable.itemOffset.Load(), srTable.metadata.flushOffset)
		}
		restore := func() { atomicRenameSyncDir = origSync }
		return dir, f, srTable, syncFail, restore
	}

	t.Run("rolloverAppendBlockedThenSettlesFlushOffset", func(t *testing.T) {
		dir, f, srTable, syncFail, restore := setupPartialPending(t)
		defer restore()

		// Appending rows 19 and 20 would roll shard 4 -> shard 5 on row 20.
		// Preflight must fail closed BEFORE any table mutates or diverges.
		if err := appendRow(f, 19, 21); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("ModifyAncients(19..21) while dir sync failing err=%v, want %v", err, syncFail)
		}
		if f.head.Load() != 19 || f.checkRecoveryErr() != nil {
			_ = f.Close()
			t.Fatalf("head=%d recoveryErr=%v after preflight failure, want 19/nil", f.head.Load(), f.checkRecoveryErr())
		}
		for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
			if got := f.tables[kind].items.Load(); got != 19 {
				_ = f.Close()
				t.Fatalf("table %s items=%d after preflight failure, want 19", kind, got)
			}
		}
		if srTable.metadata.flushOffset != 120 {
			_ = f.Close()
			t.Fatalf("flushOffset=%d after preflight failure, want 120", srTable.metadata.flushOffset)
		}
		if _, statErr := os.Stat(srTable.dataFilePath(5)); !errors.Is(statErr, os.ErrNotExist) {
			_ = f.Close()
			t.Fatalf("unexpected shard 5 created on failed preflight: stat err=%v", statErr)
		}

		// Clear sync failure: preflight syncs dir and settles flushOffset from
		// stale 120B down to compacted 24B BEFORE appending rows 19..20; row 20
		// triggers shard 4 -> shard 5 rollover (eager batch), and the 2PC
		// pre-unlink table.Sync() durably settles flushOffset to complete 36B
		// before clearing batch-pending.json.
		restore()
		if err := appendRow(f, 19, 21); err != nil {
			_ = f.Close()
			t.Fatalf("ModifyAncients(19..21) after sync cleared: %v", err)
		}
		gotFlush := srTable.metadata.flushOffset
		if f.head.Load() != 21 || gotFlush != 36 {
			_ = f.Close()
			t.Fatalf("after rollover append: head=%d flushOffset=%d, want 21/36", f.head.Load(), gotFlush)
		}
		for n := uint64(16); n < 21; n++ {
			got, err := f.Ancient("state_roots", n)
			if err != nil || !bytes.Equal(got, distinctRoot(n)) {
				_ = f.Close()
				t.Fatalf("live Ancient(state_roots, %d): err=%v match=%v", n, err, bytes.Equal(got, distinctRoot(n)))
			}
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("final Sync: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		if reopened.head.Load() != 21 {
			t.Fatalf("reopened head=%d, want 21", reopened.head.Load())
		}
		for n := uint64(16); n < 21; n++ {
			got, err := reopened.Ancient("state_roots", n)
			if err != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("reopened Ancient(state_roots, %d): err=%v match=%v", n, err, bytes.Equal(got, distinctRoot(n)))
			}
		}
	})

	t.Run("singleRowNonRolloverAppendSettlesFlushOffset", func(t *testing.T) {
		dir, f, srTable, syncFail, restore := setupPartialPending(t)
		defer restore()

		// Row 19 alone fits in shard 4 (96+32=128 <= 128, no rollover).
		if err := appendRow(f, 19, 20); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("single-row ModifyAncients(19) while dir sync failing err=%v, want %v", err, syncFail)
		}
		if f.head.Load() != 19 || srTable.metadata.flushOffset != 120 {
			_ = f.Close()
			t.Fatalf("state after single-row preflight failure: head=%d flushOffset=%d, want 19/120",
				f.head.Load(), srTable.metadata.flushOffset)
		}

		restore()
		if err := appendRow(f, 19, 20); err != nil {
			_ = f.Close()
			t.Fatalf("single-row ModifyAncients(19) after sync cleared: %v", err)
		}
		// Preflight must have settled flushOffset to 24B BEFORE writing row 19
		// at index bytes [24,30), never leaving stale flushOffset=120B > EOF.
		if f.head.Load() != 20 || srTable.metadata.flushOffset != 24 {
			_ = f.Close()
			t.Fatalf("after single-row append: head=%d flushOffset=%d, want 20/24", f.head.Load(), srTable.metadata.flushOffset)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if srTable.metadata.flushOffset != 30 {
			_ = f.Close()
			t.Fatalf("flushOffset after Sync=%d, want 30", srTable.metadata.flushOffset)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer: %v", err)
		}
		defer reopened.Close()
		for n := uint64(16); n < 20; n++ {
			got, err := reopened.Ancient("state_roots", n)
			if err != nil || !bytes.Equal(got, distinctRoot(n)) {
				t.Fatalf("reopened Ancient(state_roots, %d): err=%v match=%v", n, err, bytes.Equal(got, distinctRoot(n)))
			}
		}
	})
}

func TestModifyAncientsPartialBatchCommitRestoresHeadAndIndexPositions(t *testing.T) {
	distinctRoot := func(tag byte, n uint64) []byte {
		var root [32]byte
		root[0] = tag
		copy(root[1:8], "batch--")
		binary.BigEndian.PutUint64(root[8:16], n)
		binary.BigEndian.PutUint64(root[16:24], ^n)
		binary.BigEndian.PutUint64(root[24:32], n*0x9e3779b97f4a7c15)
		return root[:]
	}

	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 15; n++ {
			if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%04d", n))); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, distinctRoot(0x01, n)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatalf("seed 15 rows: %v", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("Sync: %v", err)
	}
	if _, err := f.TruncateTail(15); err != nil {
		_ = f.Close()
		t.Fatalf("TruncateTail(15): %v", err)
	}
	if _, err := f.PruneTailFiles(); err != nil {
		_ = f.Close()
		t.Fatalf("PruneTailFiles: %v", err)
	}

	srTable := f.tables["state_roots"]
	if srTable.itemOffset.Load() != 15 || srTable.headBytes != 0 {
		_ = f.Close()
		t.Fatalf("expected reset empty state_roots table at offset 15 headBytes 0, got %d/%d",
			srTable.itemOffset.Load(), srTable.headBytes)
	}

	origIndexWrite := freezerBatchIndexWrite
	defer func() { freezerBatchIndexWrite = origIndexWrite }()

	idxFail := errors.New("injected batch index write failure")
	srIdxPath := filepath.Clean(srTable.index.Name())
	freezerBatchIndexWrite = func(file *os.File, b []byte) (int, error) {
		if filepath.Clean(file.Name()) == srIdxPath {
			return 0, idxFail
		}
		return origIndexWrite(file, b)
	}

	rowA := distinctRoot(0xAA, 15)
	rowB := distinctRoot(0xBB, 15)
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		if err := op.AppendRaw("bodies", 15, auditBodyPayload(15)); err != nil {
			return err
		}
		if err := op.AppendRaw("tx_infos", 15, []byte("tx-row-A")); err != nil {
			return err
		}
		return op.AppendRaw("state_roots", 15, rowA)
	}); !errors.Is(err, idxFail) {
		_ = f.Close()
		t.Fatalf("ModifyAncients(rowA) err=%v, want %v", err, idxFail)
	}
	if f.head.Load() != 15 || f.checkRecoveryErr() != nil {
		_ = f.Close()
		t.Fatalf("post-rollback head=%d recoveryErr=%v, want 15/nil", f.head.Load(), f.checkRecoveryErr())
	}
	for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
		if got := f.tables[kind].items.Load(); got != 15 {
			_ = f.Close()
			t.Fatalf("sibling table %s items=%d after rollback, want 15", kind, got)
		}
	}
	if stat, err := srTable.head.Stat(); err != nil || stat.Size() != 0 {
		_ = f.Close()
		t.Fatalf("state_roots head file was not truncated back to 0 after failed index write: stat=%v err=%v", stat, err)
	}

	// Retry with rowB after clearing index write failure: must write rowB at
	// offset 0 and never serve stale rowA bytes.
	freezerBatchIndexWrite = origIndexWrite
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		if err := op.AppendRaw("bodies", 15, auditBodyPayload(15)); err != nil {
			return err
		}
		if err := op.AppendRaw("tx_infos", 15, []byte("tx-row-B")); err != nil {
			return err
		}
		return op.AppendRaw("state_roots", 15, rowB)
	}); err != nil {
		_ = f.Close()
		t.Fatalf("ModifyAncients(rowB): %v", err)
	}
	got, err := f.Ancient("state_roots", 15)
	if err != nil || !bytes.Equal(got, rowB) {
		_ = f.Close()
		t.Fatalf("live Ancient(state_roots, 15): err=%v got=%x want=%x (rowA=%x)", err, got, rowB, rowA)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("Sync: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer: %v", err)
	}
	defer reopened.Close()
	got, err = reopened.Ancient("state_roots", 15)
	if err != nil || !bytes.Equal(got, rowB) {
		t.Fatalf("reopened Ancient(state_roots, 15): err=%v got=%x want=%x", err, got, rowB)
	}

	// Sub-scenario: partial index write (3 of 6 bytes written before error) on a
	// non-empty table followed by uncommitted shard rollover rollback.
	t.Run("partialIndexBytesAndUncommittedRolloverRollback", func(t *testing.T) {
		dir2 := t.TempDir()
		f2, err := NewFreezer(dir2, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		// Seed 4 rows filling shard 0 of state_roots (4*32 = 128B).
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 4; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(0x01, n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("seed 4: %v", err)
		}
		if err := f2.Sync(); err != nil {
			_ = f2.Close()
			t.Fatalf("Sync: %v", err)
		}
		sr2 := f2.tables["state_roots"]
		sr2IdxPath := filepath.Clean(sr2.index.Name())
		origW := freezerBatchIndexWrite
		defer func() { freezerBatchIndexWrite = origW }()
		partialFail := errors.New("injected partial 3-byte index write failure")
		partialInjected := false
		freezerBatchIndexWrite = func(file *os.File, b []byte) (int, error) {
			if filepath.Clean(file.Name()) == sr2IdxPath && len(b) >= 3 {
				n, wErr := origW(file, b[:3])
				if wErr != nil || n != 3 {
					t.Errorf("partial 3-byte index write failed: n=%d err=%v", n, wErr)
				}
				if st, sErr := file.Stat(); sErr != nil || st.Size() != 33 {
					t.Errorf("partial index stat after 3-byte write: size=%v err=%v, want 33", st, sErr)
				}
				partialInjected = true
				return n, partialFail
			}
			return origW(file, b)
		}
		// Appending row 4 triggers advanceHead() (creating shard 1) before
		// commit writes 32B to shard 1 and writes only 3 of 6 index bytes.
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 4, auditBodyPayload(4)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 4, []byte("tx-4A")); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 4, distinctRoot(0xAA, 4))
		}); !errors.Is(err, partialFail) {
			_ = f2.Close()
			t.Fatalf("ModifyAncients(4A) err=%v, want %v", err, partialFail)
		}
		if !partialInjected {
			_ = f2.Close()
			t.Fatal("expected 3-byte partial index write hook to fire")
		}
		// Rollback must truncate the 3 partial index bytes back to 30B, rewind
		// headId from 1 back to 0 (removing empty shard 1), and restore headBytes=128.
		if sr2.headId != 0 || sr2.headBytes != 128 || f2.head.Load() != 4 {
			_ = f2.Close()
			t.Fatalf("post-rollback state: headId=%d headBytes=%d head=%d, want 0/128/4", sr2.headId, sr2.headBytes, f2.head.Load())
		}
		if st, err := sr2.index.Stat(); err != nil || st.Size() != 30 {
			_ = f2.Close()
			t.Fatalf("post-rollback index size=%v err=%v, want 30", st, err)
		}
		if _, statErr := os.Stat(sr2.dataFilePath(1)); !errors.Is(statErr, os.ErrNotExist) {
			_ = f2.Close()
			t.Fatalf("uncommitted shard 1 remained after rollback: stat err=%v", statErr)
		}

		// Retry with row 4B: succeeds cleanly live and on reopen.
		freezerBatchIndexWrite = origW
		row4B := distinctRoot(0xBB, 4)
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 4, auditBodyPayload(4)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 4, []byte("tx-4B")); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 4, row4B)
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("ModifyAncients(4B): %v", err)
		}
		got4, err := f2.Ancient("state_roots", 4)
		if err != nil || !bytes.Equal(got4, row4B) {
			_ = f2.Close()
			t.Fatalf("live Ancient(state_roots, 4) err=%v match=%v", err, bytes.Equal(got4, row4B))
		}
		if err := f2.Sync(); err != nil {
			_ = f2.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f2.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		re2, err := NewFreezer(dir2, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer re2.Close()
		got4, err = re2.Ancient("state_roots", 4)
		if err != nil || !bytes.Equal(got4, row4B) {
			t.Fatalf("reopened Ancient(state_roots, 4) err=%v match=%v", err, bytes.Equal(got4, row4B))
		}
	})
}

func TestTruncateHeadMidLoopFailureLatchesRecoveryErr(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 20)
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatalf("Sync: %v", err)
	}

	// Deterministically allow the first table's truncateHead(10) to complete
	// (items == 10) and fail the second table's setFlushOffset(66, true) AFTER
	// its index file has already been physically shortened to 66B.
	origMetaHook := freezerMetaWriteHook
	defer func() { freezerMetaWriteHook = origMetaHook }()

	metaFail := errors.New("injected second-table TruncateHead metadata failure")
	var (
		metaCalls    int
		failedMetaOf string
	)
	freezerMetaWriteHook = func(file *os.File, tail uint64, offset int64, sync bool) error {
		metaCalls++
		if metaCalls == 2 {
			failedMetaOf = filepath.Base(file.Name())
			return metaFail
		}
		return nil
	}

	if _, err := f.TruncateHead(10); !errors.Is(err, metaFail) {
		_ = f.Close()
		t.Fatalf("TruncateHead(10) err=%v, want %v", err, metaFail)
	}
	if f.checkRecoveryErr() == nil {
		_ = f.Close()
		t.Fatal("expected TruncateHead mid-loop failure to latch recoveryErr")
	}

	// Verify genuine destructive cross-table divergence occurred before failure:
	// exactly one table reached items=10, and the failing table's physical index
	// was already truncated to (10+1)*6 = 66B while its in-memory items stayed 20.
	truncatedTables, unchangedTables := 0, 0
	for name, tbl := range f.tables {
		if tbl.items.Load() == 10 {
			truncatedTables++
		} else {
			unchangedTables++
			if failedMetaOf == name+".meta" {
				st, sErr := tbl.index.Stat()
				if sErr != nil || st.Size() != int64(11*indexEntrySize) {
					_ = f.Close()
					t.Fatalf("failing table %s index size=%v err=%v, want 66B", name, st, sErr)
				}
			}
		}
	}
	if truncatedTables != 1 || unchangedTables != 2 {
		_ = f.Close()
		t.Fatalf("expected 1 truncated and 2 uncompleted tables, got %d/%d", truncatedTables, unchangedTables)
	}

	// Every live read, write, and maintenance API must fail closed with the
	// latched recovery error until Close + reopen.
	var zeroHash [32]byte
	if _, err := f.Ancients(); !errors.Is(err, metaFail) {
		t.Fatalf("Ancients() err=%v, want %v", err, metaFail)
	}
	if _, err := f.AncientCount("bodies"); !errors.Is(err, metaFail) {
		t.Fatalf("AncientCount() err=%v, want %v", err, metaFail)
	}
	if _, err := f.HasAncient("bodies", 0); !errors.Is(err, metaFail) {
		t.Fatalf("HasAncient() err=%v, want %v", err, metaFail)
	}
	if _, err := f.Ancient("bodies", 0); !errors.Is(err, metaFail) {
		t.Fatalf("Ancient() err=%v, want %v", err, metaFail)
	}
	if _, err := f.AncientNoCopy("bodies", 0); !errors.Is(err, metaFail) {
		t.Fatalf("AncientNoCopy() err=%v, want %v", err, metaFail)
	}
	if _, err := f.AncientRange("bodies", 0, 1, 0); !errors.Is(err, metaFail) {
		t.Fatalf("AncientRange() err=%v, want %v", err, metaFail)
	}
	if _, err := f.Tail(); !errors.Is(err, metaFail) {
		t.Fatalf("Tail() err=%v, want %v", err, metaFail)
	}
	if _, err := f.TransactionIndexCandidates(zeroHash); !errors.Is(err, metaFail) {
		t.Fatalf("TransactionIndexCandidates() err=%v, want %v", err, metaFail)
	}
	if _, err := f.TransactionIndexCandidatesSince(zeroHash, 0); !errors.Is(err, metaFail) {
		t.Fatalf("TransactionIndexCandidatesSince() err=%v, want %v", err, metaFail)
	}
	if _, err := f.AncientSize("bodies"); !errors.Is(err, metaFail) {
		t.Fatalf("AncientSize() err=%v, want %v", err, metaFail)
	}
	if _, err := f.Stats(); !errors.Is(err, metaFail) {
		t.Fatalf("Stats() err=%v, want %v", err, metaFail)
	}
	if err := f.Sync(); !errors.Is(err, metaFail) {
		t.Fatalf("Sync() err=%v, want %v", err, metaFail)
	}
	if _, err := f.ModifyAncients(func(AncientWriteOp) error { return nil }); !errors.Is(err, metaFail) {
		t.Fatalf("ModifyAncients() err=%v, want %v", err, metaFail)
	}
	if _, err := f.TruncateHead(10); !errors.Is(err, metaFail) {
		t.Fatalf("TruncateHead() err=%v, want %v", err, metaFail)
	}
	if _, err := f.TruncateTail(5); !errors.Is(err, metaFail) {
		t.Fatalf("TruncateTail() err=%v, want %v", err, metaFail)
	}
	if _, err := f.PruneTailFiles(); !errors.Is(err, metaFail) {
		t.Fatalf("PruneTailFiles() err=%v, want %v", err, metaFail)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
	}); !errors.Is(err, metaFail) {
		t.Fatalf("MigrateV2() err=%v, want %v", err, metaFail)
	}
	if _, _, _, err := f.ExpireV2Tail(10); !errors.Is(err, metaFail) {
		t.Fatalf("ExpireV2Tail() err=%v, want %v", err, metaFail)
	}
	if err := f.AdvanceExpiredV2Range(0, 10); !errors.Is(err, metaFail) {
		t.Fatalf("AdvanceExpiredV2Range() err=%v, want %v", err, metaFail)
	}
	if err := f.PublishTransactionIndexRun(TransactionIndexBuildResult{StartBlock: 0, EndBlock: 8}); !errors.Is(err, metaFail) {
		t.Fatalf("PublishTransactionIndexRun() err=%v, want %v", err, metaFail)
	}
	if _, err := f.CompactTransactionIndexTail(); !errors.Is(err, metaFail) {
		t.Fatalf("CompactTransactionIndexTail() err=%v, want %v", err, metaFail)
	}
	if _, err := f.ExpireTransactionIndexTail(10); !errors.Is(err, metaFail) {
		t.Fatalf("ExpireTransactionIndexTail() err=%v, want %v", err, metaFail)
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) { return txInfo, 0, nil },
	}); !errors.Is(err, metaFail) {
		t.Fatalf("RewriteV2TransactionInfos() err=%v, want %v", err, metaFail)
	}

	// Verify V2/direct/tx-index boolean and error APIs on an otherwise fully
	// eligible direct-V2 fixture (where every predicate is true before latch).
	t.Run("eligibleDirectV2ApisFlipClosedOnRecoveryLatch", func(t *testing.T) {
		v2Dir := t.TempDir()
		df, err := NewFreezer(v2Dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer df.Close()
		directSrc := func(kind string, n uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				return auditBodyPayload(n), nil
			case "tx_infos":
				return []byte(fmt.Sprintf("tx-%d", n)), nil
			default:
				var root [32]byte
				binary.BigEndian.PutUint64(root[:8], n)
				return root[:], nil
			}
		}
		txEntries := func(n uint64, _ []byte) ([]TransactionIndexEntry, error) {
			var h [32]byte
			h[0] = 0x55
			binary.BigEndian.PutUint64(h[24:], n)
			return []TransactionIndexEntry{{
				Hash:     h,
				Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
			}}, nil
		}
		for _, end := range []uint64{8, 16} {
			if _, err := df.MigrateV2(V2MigrationOptions{
				Tables:                  []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks:           8,
				FrameBlocks:             4,
				Online:                  true,
				SourceHead:              end,
				Source:                  directSrc,
				TransactionIndexEntries: txEntries,
			}); err != nil {
				t.Fatalf("seed direct V2 -> %d: %v", end, err)
			}
		}
		// Seed segment [16,24) without fused tx-index so a real [16,24) tx-index
		// run is strictly eligible for PublishTransactionIndexRun (<= V2Coverage 24).
		if _, err := df.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    24,
			Source:        directSrc,
		}); err != nil {
			t.Fatalf("seed direct V2 -> 24: %v", err)
		}
		eligibleRunPath := TransactionIndexRunPath(v2Dir, 16, 24)
		eligibleRun, err := BuildTransactionIndexRun(eligibleRunPath, TransactionIndexBuildOptions{
			StartBlock: 16,
			EndBlock:   24,
			Iterate: func(emit func(TransactionIndexEntry) error) error {
				for n := uint64(16); n < 24; n++ {
					entries, err := txEntries(n, nil)
					if err != nil {
						return err
					}
					for _, e := range entries {
						if err := emit(e); err != nil {
							return err
						}
					}
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("BuildTransactionIndexRun [16,24): %v", err)
		}
		// Pre-latch: every predicate is genuinely eligible/true.
		if !df.HasBoundedTransactionIndexCompaction(0) {
			t.Fatal("pre-latch HasBoundedTransactionIndexCompaction(0) = false, want true")
		}
		if !df.CanAppendV2Direct(24) {
			t.Fatal("pre-latch CanAppendV2Direct(24) = false, want true")
		}
		if cov, canAppend, observed := df.TryDirectV2AppendStatus(); !observed || !canAppend || cov != 24 {
			t.Fatalf("pre-latch TryDirectV2AppendStatus = (%d, %v, %v), want (24, true, true)", cov, canAppend, observed)
		}
		if got := df.ExpirableV2Tail(24); got != 24 {
			t.Fatalf("pre-latch ExpirableV2Tail(24) = %d, want 24", got)
		}

		latchErr := errors.New("injected recovery latch on eligible direct V2")
		df.recordRecoveryErr(latchErr)

		// Post-latch: every eligible boolean predicate flips closed and every
		// eligible operation fails with latchErr (not an unrelated prerequisite error).
		if df.HasBoundedTransactionIndexCompaction(0) {
			t.Fatal("post-latch HasBoundedTransactionIndexCompaction(0) = true, want false")
		}
		if df.CanAppendV2Direct(24) {
			t.Fatal("post-latch CanAppendV2Direct(24) = true, want false")
		}
		if _, canAppend, observed := df.TryDirectV2AppendStatus(); !observed || canAppend {
			t.Fatalf("post-latch TryDirectV2AppendStatus = (canAppend=%v, observed=%v), want (false, true)", canAppend, observed)
		}
		if got := df.ExpirableV2Tail(24); got != 0 {
			t.Fatalf("post-latch ExpirableV2Tail(24) = %d, want 0", got)
		}
		if _, err := df.AncientNoCopy("bodies", 0); !errors.Is(err, latchErr) {
			t.Fatalf("AncientNoCopy err=%v, want %v", err, latchErr)
		}
		if _, _, _, err := df.ExpireV2Tail(8); !errors.Is(err, latchErr) {
			t.Fatalf("ExpireV2Tail(8) err=%v, want %v", err, latchErr)
		}
		if err := df.AdvanceExpiredV2Range(24, 32); !errors.Is(err, latchErr) {
			t.Fatalf("AdvanceExpiredV2Range(24,32) err=%v, want %v", err, latchErr)
		}
		if _, err := df.CompactTransactionIndexTail(); !errors.Is(err, latchErr) {
			t.Fatalf("CompactTransactionIndexTail err=%v, want %v", err, latchErr)
		}
		if _, err := df.ExpireTransactionIndexTail(8); !errors.Is(err, latchErr) {
			t.Fatalf("ExpireTransactionIndexTail(8) err=%v, want %v", err, latchErr)
		}
		if err := df.PublishTransactionIndexRun(eligibleRun); !errors.Is(err, latchErr) {
			t.Fatalf("PublishTransactionIndexRun(eligible [16,24)) err=%v, want %v", err, latchErr)
		}
	})

	// Clear fault: Close on a poisoned freezer must return recoveryErr without
	// calling doSync(), while still releasing FLOCK so writable reopen repairs
	// all tables to exact head 10.
	freezerMetaWriteHook = origMetaHook
	if err := f.Close(); !errors.Is(err, metaFail) {
		t.Fatalf("Close after recoveryErr=%v, want %v", err, metaFail)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer after recoveryErr: %v", err)
	}
	defer reopened.Close()
	head, err := reopened.Ancients()
	if err != nil || head != 10 {
		t.Fatalf("reopened head=%d err=%v, want exact 10", head, err)
	}
	for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
		cnt, err := reopened.AncientCount(kind)
		if err != nil || cnt != 10 {
			t.Fatalf("reopened AncientCount(%s)=%d err=%v, want 10", kind, cnt, err)
		}
	}
	for n := uint64(0); n < 10; n++ {
		got, err := reopened.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("reopened Ancient(bodies, %d): err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
	}
}

func TestWritableNewFreezerEnforcesPublishedDirSyncBarriers(t *testing.T) {
	t.Run("directV2ManifestDirSyncFailure", func(t *testing.T) {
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

		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected direct V2 manifests dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == manifestsDir {
				return syncFail
			}
			return origAtomic(name)
		}

		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			SourceHead:    16,
			Source: func(kind string, number uint64) ([]byte, error) {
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
			},
		})
		if !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("direct MigrateV2 err=%v, want %v", err, syncFail)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Writable restart while manifests dir sync still fails MUST fail closed.
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == manifestsDir {
				return syncFail
			}
			return origReconcile(name)
		}
		if reopenedFail, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); !errors.Is(err, syncFail) {
			if reopenedFail != nil {
				_ = reopenedFail.Close()
			}
			t.Fatalf("writable NewFreezer with failing V2 manifests dir sync err=%v, want %v", err, syncFail)
		}

		// Once cleared, writable restart syncs v2/manifests and exposes coverage=16.
		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcile(name)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable NewFreezer after sync cleared: %v", err)
		}
		defer reopened.Close()
		if reopened.V2Coverage() != 16 || synced[manifestsDir] == 0 {
			t.Fatalf("reopened coverage=%d synced=%v, want 16 with %s synced", reopened.V2Coverage(), synced, manifestsDir)
		}
	})

	t.Run("txIndexManifestDirSyncFailureNoOrphans", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}
		runRes, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 16), TransactionIndexBuildOptions{
			PrefixBits: AdaptiveTransactionIndexPrefixBits(16, 8),
			StartBlock: 0,
			EndBlock:   16,
			Iterate: func(yield func(TransactionIndexEntry) error) error {
				for n := uint64(0); n < 16; n++ {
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
			_ = f.Close()
			t.Fatalf("BuildTransactionIndexRun: %v", err)
		}

		origAtomic := atomicRenameSyncDir
		origReconcile := v2ReconcileSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomic
			v2ReconcileSyncDir = origReconcile
		}()

		txDir := filepath.Clean(filepath.Join(dir, transactionIndexDirectoryName))
		syncFail := errors.New("injected tx-index manifest dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return syncFail
			}
			return origAtomic(name)
		}
		if err := f.PublishTransactionIndexRun(runRes); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("PublishTransactionIndexRun err=%v, want %v", err, syncFail)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Even with 0 orphans, writable restart must fail closed if tx-index/
		// dir sync fails so unsynced tx-index coverage cannot authorize hot pruning.
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txDir {
				return syncFail
			}
			return origReconcile(name)
		}
		if reopenedFail, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); !errors.Is(err, syncFail) {
			if reopenedFail != nil {
				_ = reopenedFail.Close()
			}
			t.Fatalf("writable NewFreezer with failing tx-index dir sync err=%v, want %v", err, syncFail)
		}

		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcile(name)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable NewFreezer after sync cleared: %v", err)
		}
		defer reopened.Close()
		if reopened.TransactionIndexCoverage() != 16 || synced[txDir] == 0 {
			t.Fatalf("reopened txIndexCoverage=%d synced=%v, want 16 with %s synced", reopened.TransactionIndexCoverage(), synced, txDir)
		}
	})

	t.Run("v2TailDirSyncFailureBeforeExpiredCleanup", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}

		origAtomic := atomicRenameSyncDir
		origReconcile := v2ReconcileSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomic
			v2ReconcileSyncDir = origReconcile
		}()

		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		syncFail := errors.New("injected v2 tail dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == v2Base {
				return syncFail
			}
			return origAtomic(name)
		}
		if _, _, _, err := f.ExpireV2Tail(16); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("ExpireV2Tail(16) err=%v, want %v", err, syncFail)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		expiredManifest := filepath.Join(v2Base, "manifests", v2ManifestName(0, 16))
		expiredBodySeg := filepath.Join(v2Base, "bodies", v2SegmentName(0, 16))
		if _, err := os.Stat(expiredManifest); err != nil {
			t.Fatalf("expected expired manifest to remain after tail sync failure: %v", err)
		}

		// Direct cleanupExpiredV2Files and writable NewFreezer MUST both fail
		// closed without unlinking [0,16) files while v2/ dir sync fails.
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == v2Base {
				return syncFail
			}
			return origReconcile(name)
		}
		if _, err := cleanupExpiredV2Files(v2Base, 16); !errors.Is(err, syncFail) {
			t.Fatalf("cleanupExpiredV2Files with failing v2 dir sync err=%v, want %v", err, syncFail)
		}
		if _, err := os.Stat(expiredBodySeg); err != nil {
			t.Fatalf("expired segment deleted despite failing cleanupExpiredV2Files dir sync: %v", err)
		}
		if reopenedFail, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); !errors.Is(err, syncFail) {
			if reopenedFail != nil {
				_ = reopenedFail.Close()
			}
			t.Fatalf("writable NewFreezer with failing v2 tail dir sync err=%v, want %v", err, syncFail)
		}
		if _, err := os.Stat(expiredManifest); err != nil {
			t.Fatalf("expired manifest deleted despite failing NewFreezer dir sync: %v", err)
		}
		if _, err := os.Stat(expiredBodySeg); err != nil {
			t.Fatalf("expired segment deleted despite failing NewFreezer dir sync: %v", err)
		}

		// Clear sync failure: verify v2/ is synced BEFORE expired files are removed.
		syncedBeforeUnlink := false
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == v2Base {
				if _, err := os.Stat(expiredManifest); err == nil {
					syncedBeforeUnlink = true
				}
			}
			return origReconcile(name)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable NewFreezer after sync cleared: %v", err)
		}
		defer reopened.Close()
		if !syncedBeforeUnlink {
			t.Fatal("expected v2/ directory sync to complete BEFORE unlinking expired manifest/segments")
		}
		if reopened.V2Tail() != 16 || reopened.V2Coverage() != 32 {
			t.Fatalf("reopened tail=%d coverage=%d, want 16/32", reopened.V2Tail(), reopened.V2Coverage())
		}
		if _, statErr := os.Stat(expiredManifest); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expired manifest remained after clean reopen: stat err=%v", statErr)
		}
		if _, statErr := os.Stat(expiredBodySeg); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expired body segment remained after clean reopen: stat err=%v", statErr)
		}
		got, err := reopened.Ancient("bodies", 16)
		if err != nil || !bytes.Equal(got, auditBodyPayload(16)) {
			t.Fatalf("surviving block 16 after reopen: err=%v match=%v", err, bytes.Equal(got, auditBodyPayload(16)))
		}
	})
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

func TestRewriteV2TransactionInfosRetrySyncsDirsBeforeRemovingLegacySegment(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}

	transform := func(number uint64, txInfo, _ []byte) ([]byte, uint64, error) {
		rewritten := append([]byte("compact-"), txInfo...)
		return rewritten, 1, nil
	}

	origAtomic := atomicRenameSyncDir
	origReconcile := v2ReconcileSyncDir
	defer func() {
		atomicRenameSyncDir = origAtomic
		v2ReconcileSyncDir = origReconcile
	}()

	v2Base := filepath.Join(dir, "v2")
	txInfosDir := filepath.Clean(filepath.Join(v2Base, "tx_infos"))
	manifestsDir := filepath.Clean(filepath.Join(v2Base, "manifests"))
	legacyPath := filepath.Join(txInfosDir, v2SegmentName(0, 16))
	syncFail := errors.New("injected rewrite dir sync failure")

	// First pass: manifest rename succeeds on disk (TxInfoIDsCompacted=true),
	// then manifests dir sync fails -> legacy segment stays on disk.
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			return syncFail
		}
		return origAtomic(name)
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, syncFail) {
		_ = f.Close()
		t.Fatalf("initial RewriteV2TransactionInfos err=%v, want %v", err, syncFail)
	}
	if _, statErr := os.Stat(legacyPath); statErr != nil {
		_ = f.Close()
		t.Fatalf("legacy segment missing after failed initial rewrite: %v", statErr)
	}

	// Retry while tx_infos or manifests dir sync fails MUST abort BEFORE
	// removing the legacy segment.
	atomicRenameSyncDir = origAtomic
	for _, failDir := range []string{txInfosDir, manifestsDir} {
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == failDir {
				return syncFail
			}
			return origReconcile(name)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("retry RewriteV2TransactionInfos failing %s err=%v, want %v", failDir, err, syncFail)
		}
		if _, statErr := os.Stat(legacyPath); statErr != nil {
			_ = f.Close()
			t.Fatalf("legacy segment removed despite failing %s syncDir: %v", failDir, statErr)
		}
	}

	// Clear dir sync failure: verify BOTH tx_infos and manifests dirs are synced
	// while legacyPath still exists, then legacyPath is removed and live reads
	// serve rewritten bytes.
	syncedBeforeDelete := make(map[string]bool)
	v2ReconcileSyncDir = func(name string) error {
		clean := filepath.Clean(name)
		if _, statErr := os.Stat(legacyPath); statErr == nil {
			syncedBeforeDelete[clean] = true
		}
		return origReconcile(name)
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err != nil {
		_ = f.Close()
		t.Fatalf("retry RewriteV2TransactionInfos after sync cleared: %v", err)
	}
	if !syncedBeforeDelete[txInfosDir] || !syncedBeforeDelete[manifestsDir] {
		_ = f.Close()
		t.Fatalf("expected both tx_infos and manifests synced before legacy delete, syncedBeforeDelete=%v", syncedBeforeDelete)
	}
	if _, statErr := os.Stat(legacyPath); !errors.Is(statErr, os.ErrNotExist) {
		_ = f.Close()
		t.Fatalf("legacy segment remained after clean rewrite retry: stat err=%v", statErr)
	}
	got, err := f.Ancient("tx_infos", 0)
	if err != nil || !bytes.HasPrefix(got, []byte("compact-")) {
		_ = f.Close()
		t.Fatalf("live Ancient(tx_infos, 0) after rewrite retry = %q err=%v, want compact-*", got, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen NewFreezer: %v", err)
	}
	defer reopened.Close()
	got, err = reopened.Ancient("tx_infos", 0)
	if err != nil || !bytes.HasPrefix(got, []byte("compact-")) {
		t.Fatalf("reopened Ancient(tx_infos, 0) = %q err=%v, want compact-*", got, err)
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

func TestMetadataPersistenceFailureKeepsPreflightObligationPending(t *testing.T) {
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		copy(root[:8], "metafail")
		binary.BigEndian.PutUint64(root[8:16], n)
		binary.BigEndian.PutUint64(root[16:24], ^n)
		binary.BigEndian.PutUint64(root[24:32], n*0x9e3779b97f4a7c15)
		return root[:]
	}
	appendRange := func(f *Freezer, start, end uint64) error {
		_, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := start; n < end; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%04d", n))); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		})
		return err
	}
	readDiskFlushOffset := func(t *testing.T, dir string) int64 {
		t.Helper()
		mf, err := os.Open(filepath.Join(dir, "state_roots.meta"))
		if err != nil {
			t.Fatalf("open state_roots.meta: %v", err)
		}
		defer mf.Close()
		meta := decodeV2(mf)
		if meta == nil {
			t.Fatal("decodeV2(state_roots.meta) returned nil")
		}
		return meta.flushOffset
	}

	setup19Pending := func(t *testing.T) (string, *Freezer, *freezerTable) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if err := appendRange(f, 0, 19); err != nil {
			_ = f.Close()
			t.Fatalf("seed 19: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		srTable := f.tables["state_roots"]
		origSync := atomicRenameSyncDir
		cleanDir := filepath.Clean(dir)
		idxPath := filepath.Join(dir, "state_roots.ridx")
		syncFail := errors.New("injected initial dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == cleanDir {
				if st, err := os.Stat(idxPath); err == nil && st.Size() != 120 {
					return syncFail
				}
			}
			return origSync(name)
		}
		if _, err := f.TruncateTail(16); err != nil {
			atomicRenameSyncDir = origSync
			_ = f.Close()
			t.Fatalf("TruncateTail(16): %v", err)
		}
		if _, err := f.PruneTailFiles(); !errors.Is(err, syncFail) {
			atomicRenameSyncDir = origSync
			_ = f.Close()
			t.Fatalf("PruneTailFiles err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origSync
		return dir, f, srTable
	}

	for _, tc := range []struct {
		name     string
		failSync bool
	}{
		{name: "preWriteMetadataFailure", failSync: false},
		{name: "postWriteMetadataSyncFailure", failSync: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, f, srTable := setup19Pending(t)
			origWrite := freezerMetaWriteHook
			origMetaSync := freezerMetaSyncHook
			defer func() {
				freezerMetaWriteHook = origWrite
				freezerMetaSyncHook = origMetaSync
			}()

			metaFail := errors.New("injected metadata persistence failure: " + tc.name)
			srMetaPath := filepath.Clean(filepath.Join(dir, "state_roots.meta"))
			if tc.failSync {
				freezerMetaSyncHook = func(file *os.File) error {
					if filepath.Clean(file.Name()) == srMetaPath {
						return metaFail
					}
					return nil
				}
			} else {
				freezerMetaWriteHook = func(file *os.File, _ uint64, _ int64, _ bool) error {
					if filepath.Clean(file.Name()) == srMetaPath {
						return metaFail
					}
					return nil
				}
			}

			// First append syncs dir (clearing tailDirSyncPending), then fails
			// persisting flushOffset=24. Cached flushOffset MUST stay 120 and
			// flushOffsetDirty MUST stay true.
			if err := appendRange(f, 19, 20); !errors.Is(err, metaFail) {
				_ = f.Close()
				t.Fatalf("first ModifyAncients(19) err=%v, want %v", err, metaFail)
			}
			if srTable.tailDirSyncPending {
				_ = f.Close()
				t.Fatal("expected tailDirSyncPending cleared after dir sync succeeded")
			}
			if srTable.metadata.flushOffset != 120 || !srTable.metadata.flushOffsetDirty {
				_ = f.Close()
				t.Fatalf("after failed metadata persist: cached flushOffset=%d dirty=%v, want 120/true",
					srTable.metadata.flushOffset, srTable.metadata.flushOffsetDirty)
			}
			if !tc.failSync {
				if got := readDiskFlushOffset(t, dir); got != 120 {
					_ = f.Close()
					t.Fatalf("disk flushOffset=%d after pre-write fail, want 120", got)
				}
			}

			// Second append while metadata persistence STILL fails MUST NOT
			// bypass prepareForAppend()!
			if err := appendRange(f, 19, 20); !errors.Is(err, metaFail) {
				_ = f.Close()
				t.Fatalf("second ModifyAncients(19) bypassed preflight: err=%v, want %v", err, metaFail)
			}
			if f.head.Load() != 19 {
				_ = f.Close()
				t.Fatalf("head=%d after repeated metadata failure, want 19", f.head.Load())
			}

			// Clear fault: third append settles flushOffset=24 cleanly before writing row 19.
			freezerMetaWriteHook = origWrite
			freezerMetaSyncHook = origMetaSync
			if err := appendRange(f, 19, 20); err != nil {
				_ = f.Close()
				t.Fatalf("ModifyAncients(19) after fault cleared: %v", err)
			}
			if srTable.metadata.flushOffset != 24 || srTable.metadata.flushOffsetDirty || readDiskFlushOffset(t, dir) != 24 {
				_ = f.Close()
				t.Fatalf("post-recovery flushOffset cached=%d dirty=%v disk=%d, want 24/false/24",
					srTable.metadata.flushOffset, srTable.metadata.flushOffsetDirty, readDiskFlushOffset(t, dir))
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatalf("Sync: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			reopened, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen NewFreezer: %v", err)
			}
			defer reopened.Close()
			for n := uint64(16); n < 20; n++ {
				got, err := reopened.Ancient("state_roots", n)
				if err != nil || !bytes.Equal(got, distinctRoot(n)) {
					t.Fatalf("reopened Ancient(state_roots, %d): err=%v match=%v", n, err, bytes.Equal(got, distinctRoot(n)))
				}
			}
		})
	}

	t.Run("independentFlushOffsetDirtyForcesPreflightWhenOffsetNotExceedingIndex", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 10)
		if err := f.Sync(); err != nil {
			t.Fatalf("initial Sync: %v", err)
		}
		// Append 2 unsynced rows: expectedIndexSize=78 while cached flushOffset=66 (<= 78).
		if err := appendRange(f, 10, 12); err != nil {
			t.Fatalf("append 10..12: %v", err)
		}
		srTable := f.tables["state_roots"]
		srMetaPath := filepath.Clean(filepath.Join(dir, "state_roots.meta"))
		if srTable.metadata.flushOffset != 66 || srTable.tailDirSyncPending || srTable.shardDirSyncPending {
			t.Fatalf("unexpected pre-fault state: flushOffset=%d tailDir=%v shardDir=%v",
				srTable.metadata.flushOffset, srTable.tailDirSyncPending, srTable.shardDirSyncPending)
		}

		origMetaSync := freezerMetaSyncHook
		defer func() { freezerMetaSyncHook = origMetaSync }()
		syncFail := errors.New("injected ordinary Sync post-write metadata fsync failure")
		freezerMetaSyncHook = func(file *os.File) error {
			if filepath.Clean(file.Name()) == srMetaPath {
				return syncFail
			}
			return nil
		}
		if err := f.Sync(); !errors.Is(err, syncFail) {
			t.Fatalf("Sync with metadata fsync failure err=%v, want %v", err, syncFail)
		}
		// Now flushOffset (66) <= expectedIndexSize (78) and NO dir syncs are pending;
		// ONLY flushOffsetDirty=true must force prepareForAppend() before callback entry.
		if srTable.metadata.flushOffset != 66 || !srTable.metadata.flushOffsetDirty {
			t.Fatalf("post-Sync-fail state: flushOffset=%d dirty=%v, want 66/true",
				srTable.metadata.flushOffset, srTable.metadata.flushOffsetDirty)
		}
		callbackEntered := false
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			callbackEntered = true
			return nil
		}); !errors.Is(err, syncFail) {
			t.Fatalf("ModifyAncients with only flushOffsetDirty=true err=%v, want %v", err, syncFail)
		}
		if callbackEntered {
			t.Fatal("ModifyAncients entered callback despite flushOffsetDirty=true with flushOffset <= expectedIndexSize")
		}
		freezerMetaSyncHook = origMetaSync
		if err := appendRange(f, 12, 13); err != nil {
			t.Fatalf("ModifyAncients(12) after clearing metadata sync fault: %v", err)
		}
		if srTable.metadata.flushOffset != 78 || srTable.metadata.flushOffsetDirty {
			t.Fatalf("post-recovery state: flushOffset=%d dirty=%v, want 78/false",
				srTable.metadata.flushOffset, srTable.metadata.flushOffsetDirty)
		}
	})

	for _, failSync := range []bool{false, true} {
		name := "virtualTailPreWriteFailureDoesNotPoisonCache"
		if failSync {
			name = "virtualTailPostWriteSyncFailureDoesNotPoisonCache"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			defer f.Close()
			auditSeedFreezerV1(t, f, 16)
			if err := f.Sync(); err != nil {
				t.Fatalf("Sync: %v", err)
			}
			origWrite := freezerMetaWriteHook
			origSync := freezerMetaSyncHook
			defer func() {
				freezerMetaWriteHook = origWrite
				freezerMetaSyncHook = origSync
			}()
			vtFail := errors.New("injected virtualTail metadata persistence failure")
			srMetaPath := filepath.Clean(filepath.Join(dir, "state_roots.meta"))
			if failSync {
				freezerMetaSyncHook = func(file *os.File) error {
					if filepath.Clean(file.Name()) == srMetaPath {
						return vtFail
					}
					return nil
				}
			} else {
				freezerMetaWriteHook = func(file *os.File, _ uint64, _ int64, _ bool) error {
					if filepath.Clean(file.Name()) == srMetaPath {
						return vtFail
					}
					return nil
				}
			}
			srTable := f.tables["state_roots"]
			if err := srTable.truncateTail(8); !errors.Is(err, vtFail) {
				t.Fatalf("truncateTail(8) err=%v, want %v", err, vtFail)
			}
			if srTable.metadata.virtualTail != 0 || srTable.itemHidden.Load() != 0 {
				t.Fatalf("failed truncateTail poisoned cache: virtualTail=%d itemHidden=%d, want 0/0",
					srTable.metadata.virtualTail, srTable.itemHidden.Load())
			}
		})
	}
}

func TestRecoveryErrConcurrencyPanicHandoffsAndPartialTruncateTail(t *testing.T) {
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		binary.BigEndian.PutUint64(root[:8], n)
		binary.BigEndian.PutUint64(root[24:], ^n)
		return root[:]
	}

	t.Run("waitingExpireV2TailSeesRecoveryErrAfterWriteLock", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}

		origMetaHook := freezerMetaWriteHook
		defer func() { freezerMetaWriteHook = origMetaHook }()

		inCallback := make(chan struct{})
		releaseCallback := make(chan struct{})
		cbErr := errors.New("abort after eager rollover commit")
		rbMetaFail := errors.New("injected rollback metadata failure")

		modifyDone := make(chan error, 1)
		go func() {
			_, err := f.ModifyAncients(func(op AncientWriteOp) error {
				// Append 5 rows so state_roots (maxTableSize=128) eagerly commits
				// shard rollover before we fail and force rollback truncateHead.
				for n := uint64(32); n < 37; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
						return err
					}
				}
				close(inCallback)
				<-releaseCallback
				return cbErr
			})
			modifyDone <- err
		}()
		<-inCallback

		// Start ExpireV2Tail(16) while ModifyAncients owns writeLock: wait until
		// ExpireV2Tail holds v2Migrate (proving it is queued on writeLock.Lock).
		expireDone := make(chan error, 1)
		go func() {
			_, _, _, err := f.ExpireV2Tail(16)
			expireDone <- err
		}()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if !f.v2Migrate.TryLock() {
				break
			}
			f.v2Migrate.Unlock()
			runtime.Gosched()
		}
		if f.v2Migrate.TryLock() {
			f.v2Migrate.Unlock()
			close(releaseCallback)
			<-modifyDone
			<-expireDone
			_ = f.Close()
			t.Fatal("ExpireV2Tail did not acquire v2Migrate while waiting on writeLock")
		}

		// Force rollback truncateHead(32) to fail and latch recoveryErr.
		freezerMetaWriteHook = func(*os.File, uint64, int64, bool) error {
			return rbMetaFail
		}
		close(releaseCallback)

		if err := <-modifyDone; !errors.Is(err, cbErr) {
			<-expireDone
			_ = f.Close()
			t.Fatalf("ModifyAncients err=%v, want %v", err, cbErr)
		}
		if err := <-expireDone; err == nil || !errors.Is(err, rbMetaFail) {
			_ = f.Close()
			t.Fatalf("waiting ExpireV2Tail(16) err=%v, want wrapped %v", err, rbMetaFail)
		}
		if f.V2Tail() != 0 {
			_ = f.Close()
			t.Fatalf("waiting ExpireV2Tail mutated V2Tail to %d despite recoveryErr", f.V2Tail())
		}
		freezerMetaWriteHook = origMetaHook
		_ = f.Close()
	})

	t.Run("waitingTruncateHeadAndPublishTxIndexSeeRecoveryErr", func(t *testing.T) {
		for _, opName := range []string{"TruncateHead", "PublishTransactionIndexRun"} {
			t.Run(opName, func(t *testing.T) {
				dir := t.TempDir()
				f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
				if err != nil {
					t.Fatalf("NewFreezer: %v", err)
				}
				auditSeedFreezerV1(t, f, 32)
				if err := f.Sync(); err != nil {
					_ = f.Close()
					t.Fatalf("Sync: %v", err)
				}
				if _, err := f.MigrateV2(V2MigrationOptions{
					Tables:        []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks: 16,
					FrameBlocks:   8,
					Online:        true,
					KeepV1:        true,
				}); err != nil {
					_ = f.Close()
					t.Fatalf("MigrateV2: %v", err)
				}
				var runRes TransactionIndexBuildResult
				if opName == "PublishTransactionIndexRun" {
					runRes, err = BuildTransactionIndexRun(TransactionIndexRunPath(dir, 0, 16), TransactionIndexBuildOptions{
						PrefixBits: 8,
						StartBlock: 0,
						EndBlock:   16,
						Iterate: func(yield func(TransactionIndexEntry) error) error {
							for n := uint64(0); n < 16; n++ {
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
						_ = f.Close()
						t.Fatalf("BuildTransactionIndexRun: %v", err)
					}
				}

				origMetaHook := freezerMetaWriteHook
				defer func() { freezerMetaWriteHook = origMetaHook }()

				inCallback := make(chan struct{})
				releaseCallback := make(chan struct{})
				cbErr := errors.New("abort after eager commit")
				rbMetaFail := errors.New("injected rollback metadata failure")

				modifyDone := make(chan error, 1)
				go func() {
					_, err := f.ModifyAncients(func(op AncientWriteOp) error {
						for n := uint64(32); n < 37; n++ {
							if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
								return err
							}
							if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
								return err
							}
							if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
								return err
							}
						}
						close(inCallback)
						<-releaseCallback
						return cbErr
					})
					modifyDone <- err
				}()
				<-inCallback

				waiterDone := make(chan error, 1)
				go func() {
					if opName == "TruncateHead" {
						_, err := f.TruncateHead(24)
						waiterDone <- err
					} else {
						waiterDone <- f.PublishTransactionIndexRun(runRes)
					}
				}()
				deadline := time.Now().Add(2 * time.Second)
				for time.Now().Before(deadline) {
					if !f.v2Migrate.TryLock() {
						break
					}
					f.v2Migrate.Unlock()
					runtime.Gosched()
				}
				if f.v2Migrate.TryLock() {
					f.v2Migrate.Unlock()
					close(releaseCallback)
					<-modifyDone
					<-waiterDone
					_ = f.Close()
					t.Fatalf("%s did not acquire v2Migrate while waiting on writeLock", opName)
				}

				freezerMetaWriteHook = func(*os.File, uint64, int64, bool) error {
					return rbMetaFail
				}
				close(releaseCallback)

				if err := <-modifyDone; !errors.Is(err, cbErr) {
					<-waiterDone
					_ = f.Close()
					t.Fatalf("ModifyAncients err=%v, want %v", err, cbErr)
				}
				if err := <-waiterDone; err == nil || !errors.Is(err, rbMetaFail) {
					_ = f.Close()
					t.Fatalf("waiting %s err=%v, want wrapped %v", opName, err, rbMetaFail)
				}
				if opName == "PublishTransactionIndexRun" && f.TransactionIndexCoverage() != 0 {
					_ = f.Close()
					t.Fatalf("waiting PublishTransactionIndexRun published coverage=%d despite recoveryErr", f.TransactionIndexCoverage())
				}
				freezerMetaWriteHook = origMetaHook
				_ = f.Close()
			})
		}
	})

	t.Run("migrateV2StopsAfterCompleteCallbackRecoveryLatch", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 64)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}

		origMetaHook := freezerMetaWriteHook
		defer func() { freezerMetaWriteHook = origMetaHook }()

		metaFail := errors.New("injected complete-callback TruncateHead failure")
		cbTriggered := false
		res, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
			Progress: func(p V2MigrationProgress) {
				if p.Stage == "complete" && p.End == 16 && !cbTriggered {
					cbTriggered = true
					calls := 0
					freezerMetaWriteHook = func(*os.File, uint64, int64, bool) error {
						calls++
						if calls == 2 {
							return metaFail
						}
						return nil
					}
					_, _ = f.TruncateHead(32)
					freezerMetaWriteHook = origMetaHook
				}
			},
		})
		if !cbTriggered {
			_ = f.Close()
			t.Fatal("complete callback did not run")
		}
		if err == nil || !errors.Is(err, metaFail) {
			_ = f.Close()
			t.Fatalf("MigrateV2 after complete-callback recoveryErr = res=%+v err=%v, want wrapped %v", res, err, metaFail)
		}
		if f.V2Coverage() != 16 || res.Segments != 1 {
			_ = f.Close()
			t.Fatalf("MigrateV2 continued past latched recoveryErr: coverage=%d segments=%d, want 16/1",
				f.V2Coverage(), res.Segments)
		}
		_ = f.Close()
	})

	t.Run("modifyAncientsCallbackPanicRollsBackEagerCommit", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if err := f.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}

		var recovered any
		func() {
			defer func() { recovered = recover() }()
			_, _ = f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(16); n < 21; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
						return err
					}
				}
				panic("boom-after-eager-commit")
			})
		}()
		if recovered != "boom-after-eager-commit" {
			t.Fatalf("recovered panic = %v, want boom-after-eager-commit", recovered)
		}
		if f.head.Load() != 16 || f.checkRecoveryErr() != nil {
			t.Fatalf("after panic rollback: head=%d recoveryErr=%v, want 16/nil", f.head.Load(), f.checkRecoveryErr())
		}
		for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
			if got := f.tables[kind].items.Load(); got != 16 {
				t.Fatalf("table %s items=%d after callback panic rollback, want 16", kind, got)
			}
		}
		// Clean subsequent append at row 16 must succeed.
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 16, auditBodyPayload(16)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 16, []byte("tx-16-clean")); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 16, distinctRoot(16))
		}); err != nil {
			t.Fatalf("post-panic ModifyAncients(16): %v", err)
		}
		got, err := f.Ancient("state_roots", 16)
		if err != nil || !bytes.Equal(got, distinctRoot(16)) {
			t.Fatalf("Ancient(state_roots, 16) = err=%v match=%v", err, bytes.Equal(got, distinctRoot(16)))
		}
	})

	t.Run("partialTruncateTailFailureLatchesRecoveryErr", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 20)
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}

		origMetaHook := freezerMetaWriteHook
		defer func() { freezerMetaWriteHook = origMetaHook }()

		metaFail := errors.New("injected second-table TruncateTail failure")
		calls := 0
		freezerMetaWriteHook = func(*os.File, uint64, int64, bool) error {
			calls++
			if calls == 2 {
				return metaFail
			}
			return nil
		}
		if _, err := f.TruncateTail(8); !errors.Is(err, metaFail) {
			_ = f.Close()
			t.Fatalf("TruncateTail(8) err=%v, want %v", err, metaFail)
		}
		if f.checkRecoveryErr() == nil {
			_ = f.Close()
			t.Fatal("expected partial TruncateTail failure to latch recoveryErr")
		}
		if _, err := f.ModifyAncients(func(AncientWriteOp) error { return nil }); err == nil {
			_ = f.Close()
			t.Fatal("ModifyAncients succeeded after partial TruncateTail recoveryErr")
		}
		freezerMetaWriteHook = origMetaHook
		if err := f.Close(); !errors.Is(err, metaFail) {
			t.Fatalf("Close after partial TruncateTail=%v, want %v", err, metaFail)
		}
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen NewFreezer after partial TruncateTail: %v", err)
		}
		defer reopened.Close()
		tail, err := reopened.Tail()
		if err != nil || tail != 8 {
			t.Fatalf("reopened Tail=%d err=%v, want 8/nil", tail, err)
		}
		for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
			if got := reopened.tables[kind].itemHidden.Load(); got != 8 {
				t.Fatalf("reopened table %s itemHidden=%d, want 8", kind, got)
			}
		}
	})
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

func TestParentDirectorySyncOnNewV1ShardAndFirstV2AndTxIndexPublish(t *testing.T) {
	t.Run("v1ShardRolloverRequiresParentDirSyncBeforeFlushOffset", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()

		appendRow := func(start, end uint64) error {
			_, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := start; n < end; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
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
			return err
		}

		// 4 rows fill shard 0 of state_roots (4*32=128B); Sync settles flushOffset=30B.
		if err := appendRow(0, 4); err != nil {
			t.Fatalf("seed 4: %v", err)
		}
		if err := f.Sync(); err != nil {
			t.Fatalf("initial Sync: %v", err)
		}
		srTable := f.tables["state_roots"]
		if srTable.metadata.flushOffset != 30 {
			t.Fatalf("initial flushOffset=%d, want 30", srTable.metadata.flushOffset)
		}

		// Row 4 rolls state_roots into newly created shard 1 -> sets shardDirSyncPending.
		if err := appendRow(4, 5); err != nil {
			t.Fatalf("append row 4: %v", err)
		}
		if !srTable.shardDirSyncPending {
			t.Fatal("expected shardDirSyncPending=true after shard 1 creation")
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		cleanDir := filepath.Clean(dir)
		dirFail := errors.New("injected new-shard parent dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == cleanDir {
				return dirFail
			}
			return origSync(name)
		}
		if err := f.Sync(); !errors.Is(err, dirFail) {
			t.Fatalf("Sync with failing new-shard parent dir sync err=%v, want %v", err, dirFail)
		}
		if srTable.metadata.flushOffset != 30 || !srTable.shardDirSyncPending {
			t.Fatalf("failed new-shard dir sync advanced flushOffset=%d or cleared pending=%v",
				srTable.metadata.flushOffset, srTable.shardDirSyncPending)
		}

		dirSyncs := 0
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == cleanDir {
				dirSyncs++
			}
			return origSync(name)
		}
		if err := f.Sync(); err != nil {
			t.Fatalf("Sync after dir sync cleared: %v", err)
		}
		if dirSyncs == 0 || srTable.shardDirSyncPending || srTable.metadata.flushOffset != 36 {
			t.Fatalf("post-sync state: dirSyncs=%d pending=%v flushOffset=%d, want >0/false/36",
				dirSyncs, srTable.shardDirSyncPending, srTable.metadata.flushOffset)
		}
		// Subsequent Sync with no new shard does not redundantly sync dir.
		before := dirSyncs
		if err := f.Sync(); err != nil {
			t.Fatalf("second Sync: %v", err)
		}
		if dirSyncs != before {
			t.Fatalf("redundant parent dir sync on clean Sync: before=%d after=%d", before, dirSyncs)
		}
	})

	t.Run("firstDirectV2AndTxIndexPublishSyncAncientRootAndParents", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()

		cleanRoot := filepath.Clean(dir)
		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		rootFail := errors.New("injected ancient root dir sync failure")

		opts := V2MigrationOptions{
			Tables:                     []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:              16,
			FrameBlocks:                8,
			Online:                     true,
			SourceHead:                 16,
			TransactionIndexPrefixBits: 8,
			Source: func(kind string, number uint64) ([]byte, error) {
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
			},
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[24:], number+1)
				return []TransactionIndexEntry{{
					Hash:     h,
					Location: transactionLocationMarker | number<<transactionLocationOrdinalBits,
				}}, nil
			},
		}

		// Failing ancientDir sync must prevent first V2 manifest commit.
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == cleanRoot {
				return rootFail
			}
			return origReconcile(name)
		}
		if _, err := f.MigrateV2(opts); !errors.Is(err, rootFail) {
			t.Fatalf("first direct MigrateV2 with failing root dir sync err=%v, want %v", err, rootFail)
		}
		manifestPath := filepath.Join(v2Base, "manifests", v2ManifestName(0, 16))
		if _, statErr := os.Stat(manifestPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("V2 manifest published despite failed ancientDir parent sync: stat err=%v", statErr)
		}

		// Clear root dir sync failure and record synced dirs.
		synced := make(map[string]int)
		v2ReconcileSyncDir = func(name string) error {
			synced[filepath.Clean(name)]++
			return origReconcile(name)
		}
		if _, err := f.MigrateV2(opts); err != nil {
			t.Fatalf("first direct MigrateV2 after sync cleared: %v", err)
		}
		if synced[v2Base] == 0 || synced[cleanRoot] < 2 {
			t.Fatalf("expected v2/ and ancientDir synced for both V2 and tx-index first publish, synced=%v", synced)
		}
	})
}

func TestStandaloneCompactTransactionIndexRebuildsLegacyV2UnpublishedMergeRun(t *testing.T) {
	// convertV2ToV1 rewrites an unpublished V2 merged run into a genuinely valid
	// legacy V1 .gtxi file (fixed 8-byte locations, version=1) so the test
	// exercises V1 recovery rejection directly.
	convertV2ToV1 := func(t *testing.T, path string) {
		t.Helper()
		v2Run, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatalf("open V2 run for V1 conversion: %v", err)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			_ = v2Run.Close()
			t.Fatalf("read V2 run for V1 conversion: %v", err)
		}
		dirOffset := binary.BigEndian.Uint64(raw[48:56])
		dirEntries := binary.BigEndian.Uint64(raw[56:64])
		dataOffset := binary.BigEndian.Uint64(raw[64:72])
		var out bytes.Buffer
		out.Write(raw[:dataOffset])
		newDir := make([]uint64, dirEntries)
		for i := uint64(0); i+1 < dirEntries; i++ {
			newDir[i] = uint64(out.Len())
			start := binary.BigEndian.Uint64(raw[dirOffset+i*8 : dirOffset+(i+1)*8])
			end := binary.BigEndian.Uint64(raw[dirOffset+(i+1)*8 : dirOffset+(i+2)*8])
			if end == start {
				continue
			}
			fpData, locData, width, err := v2Run.readEncodedBucketBounds(start, end)
			if err != nil {
				_ = v2Run.Close()
				t.Fatalf("read V2 bucket %d: %v", i, err)
			}
			rows := len(fpData) / 8
			loc8 := make([]byte, rows*8)
			for r := 0; r < rows; r++ {
				loc, err := v2Run.decodeLocation(locData[r*width:(r+1)*width], width)
				if err != nil {
					_ = v2Run.Close()
					t.Fatalf("decode V2 location %d/%d: %v", i, r, err)
				}
				binary.BigEndian.PutUint64(loc8[r*8:(r+1)*8], loc)
			}
			var bhdr [transactionIndexBucketHeaderSize]byte
			binary.BigEndian.PutUint32(bhdr[0:4], uint32(rows))
			binary.BigEndian.PutUint32(bhdr[4:8], crc32.Checksum(fpData, transactionIndexCRC))
			binary.BigEndian.PutUint32(bhdr[8:12], crc32.Checksum(loc8, transactionIndexCRC))
			binary.BigEndian.PutUint32(bhdr[12:16], crc32.Checksum(bhdr[:12], transactionIndexCRC))
			out.Write(bhdr[:])
			out.Write(fpData)
			out.Write(loc8)
		}
		_ = v2Run.Close()
		newDir[dirEntries-1] = uint64(out.Len())
		v1Bytes := out.Bytes()
		for i, off := range newDir {
			binary.BigEndian.PutUint64(v1Bytes[dirOffset+uint64(i)*8:dirOffset+uint64(i+1)*8], off)
		}
		binary.BigEndian.PutUint32(v1Bytes[8:12], 1)
		binary.BigEndian.PutUint64(v1Bytes[72:80], uint64(len(v1Bytes)))
		binary.BigEndian.PutUint32(v1Bytes[80:84], crc32.Checksum(v1Bytes[dirOffset:dataOffset], transactionIndexCRC))
		binary.BigEndian.PutUint32(v1Bytes[84:88], crc32.Checksum(v1Bytes[:84], transactionIndexCRC))
		if err := os.WriteFile(path, v1Bytes, 0644); err != nil {
			t.Fatalf("write V1 run: %v", err)
		}
		v1Run, err := OpenTransactionIndexRun(path)
		if err != nil {
			t.Fatalf("OpenTransactionIndexRun(V1): %v", err)
		}
		defer v1Run.Close()
		if v1Run.Version() != 1 {
			t.Fatalf("converted run version=%d, want 1", v1Run.Version())
		}
		if err := v1Run.Verify(); err != nil {
			t.Fatalf("Verify(V1): %v", err)
		}
	}

	cases := []struct {
		name       string
		legacyVer  uint32
		prefixBits uint32
	}{
		{name: "legacyV2Prefix8", legacyVer: transactionIndexVersionV2, prefixBits: 8},
		{name: "legacyV1Prefix12", legacyVer: 1, prefixBits: 12},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// Non-zero byte 8 (0x7b) ensures V3 inputs retain only the top 64
			// bits; an unpublished legacy V1/V2 merged run built from V3 inputs
			// would store zero-filled lower fingerprint bits and miss real lookups.
			makeRealHash := func(n uint64) [32]byte {
				var h [32]byte
				h[0] = 0x12
				h[1] = 0x34
				h[2] = 0x56
				h[3] = 0x78
				h[4] = 0x9a
				h[5] = byte(n)
				h[6] = 0xde
				h[7] = byte(n + 0x10)
				h[8] = 0x7b
				h[9] = 0xa5
				h[31] = byte(n + 1)
				return h
			}
			buildV3Run := func(start, end uint64) TransactionIndexBuildResult {
				t.Helper()
				res, err := BuildTransactionIndexRun(TransactionIndexRunPath(dir, start, end), TransactionIndexBuildOptions{
					PrefixBits: tc.prefixBits,
					StartBlock: start,
					EndBlock:   end,
					Iterate: func(yield func(TransactionIndexEntry) error) error {
						for n := start; n < end; n++ {
							if err := yield(TransactionIndexEntry{
								Hash:     makeRealHash(n),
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

			left := buildV3Run(0, 8)
			right := buildV3Run(8, 16)
			if err := PublishTransactionIndexRun(dir, left); err != nil {
				t.Fatalf("publish left: %v", err)
			}
			if err := PublishTransactionIndexRun(dir, right); err != nil {
				t.Fatalf("publish right: %v", err)
			}

			// Pre-plant a valid legacy merged run at [0,16) built from the V3 merge
			// iterator (carrying zero-filled lower fingerprint bits).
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
			mergedPath := TransactionIndexRunPath(dir, 0, 16)
			if _, err := buildTransactionIndexRunWithVersion(mergedPath, TransactionIndexBuildOptions{
				PrefixBits: mergedBits,
				StartBlock: 0,
				EndBlock:   16,
				Iterate:    mergeTransactionIndexIterator(leftRun, rightRun),
			}, transactionIndexVersionV2); err != nil {
				_ = leftRun.Close()
				_ = rightRun.Close()
				t.Fatalf("plant legacy merged run: %v", err)
			}
			_ = leftRun.Close()
			_ = rightRun.Close()
			if tc.legacyVer == 1 {
				convertV2ToV1(t, mergedPath)
			}

			// Standalone compaction must refuse to recover the legacy run, replace
			// it, and publish a V3 run where every real hash resolves cleanly.
			res, _, merged, err := CompactTransactionIndexTail(dir)
			if err != nil || !merged || res.StartBlock != 0 || res.EndBlock != 16 || res.Rows != 16 {
				t.Fatalf("CompactTransactionIndexTail = res=%+v merged=%v err=%v", res, merged, err)
			}
			store, err := OpenTransactionIndexStore(dir)
			if err != nil {
				t.Fatalf("OpenTransactionIndexStore: %v", err)
			}
			defer store.Close()
			if len(store.runs) != 1 {
				t.Fatalf("merged run count=%d, want 1", len(store.runs))
			}
			if store.runs[0].Version() != transactionIndexVersion {
				t.Fatalf("merged run version=%d, want V%d (%d)", store.runs[0].Version(), transactionIndexVersion, transactionIndexVersion)
			}
			for n := uint64(0); n < 16; n++ {
				wantLoc := transactionLocationMarker | n<<transactionLocationOrdinalBits
				got, err := store.Candidates(makeRealHash(n))
				if err != nil || len(got) != 1 || got[0] != wantLoc {
					t.Fatalf("Candidates(realHash[%d])=%v err=%v, want [%d]", n, got, err, wantLoc)
				}
			}
		})
	}
}

func TestPostUnlinkDirSyncRetryForRewriteAndExpireV2(t *testing.T) {
	t.Run("rewritePostUnlinkDirSyncRetry", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2: %v", err)
		}

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()

		txInfosDir := filepath.Clean(filepath.Join(dir, "v2", "tx_infos"))
		legacyPath := filepath.Join(txInfosDir, v2SegmentName(0, 16))
		postUnlinkFail := errors.New("injected rewrite post-unlink tx_infos dir sync failure")

		// Succeed pre-unlink syncs (while legacyPath still exists), then fail
		// the post-unlink sync of v2/tx_infos AFTER legacyPath is removed.
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txInfosDir {
				if _, statErr := os.Stat(legacyPath); errors.Is(statErr, os.ErrNotExist) {
					return postUnlinkFail
				}
			}
			return origReconcile(name)
		}
		transform := func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			return append([]byte("compact-"), txInfo...), 1, nil
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, postUnlinkFail) {
			t.Fatalf("initial RewriteV2TransactionInfos err=%v, want %v", err, postUnlinkFail)
		}
		if _, statErr := os.Stat(legacyPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected legacy segment unlinked before post-unlink sync failure: stat err=%v", statErr)
		}
		if !f.v2RewriteTxInfoSyncPending {
			t.Fatal("expected v2RewriteTxInfoSyncPending=true after post-unlink sync failure")
		}

		// Retrying while post-unlink dir sync still fails MUST NOT forget the
		// obligation just because legacyPath is already gone.
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, postUnlinkFail) {
			t.Fatalf("failing retry RewriteV2TransactionInfos err=%v, want %v", err, postUnlinkFail)
		}
		if !f.v2RewriteTxInfoSyncPending {
			t.Fatal("v2RewriteTxInfoSyncPending cleared despite repeated failure")
		}

		// Clear fault: retry executes post-unlink sync on tx_infos and clears flag.
		txInfosSyncs := 0
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == txInfosDir {
				txInfosSyncs++
			}
			return origReconcile(name)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err != nil {
			t.Fatalf("clean retry RewriteV2TransactionInfos: %v", err)
		}
		if txInfosSyncs == 0 || f.v2RewriteTxInfoSyncPending {
			t.Fatalf("post-retry state: txInfosSyncs=%d pending=%v, want >0/false", txInfosSyncs, f.v2RewriteTxInfoSyncPending)
		}
	})

	t.Run("expireV2PostUnlinkDirSyncRetry", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2: %v", err)
		}

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()

		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		expiredManifest := filepath.Join(manifestsDir, v2ManifestName(0, 16))
		postUnlinkFail := errors.New("injected expireV2 post-unlink manifests dir sync failure")

		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == manifestsDir {
				if _, statErr := os.Stat(expiredManifest); errors.Is(statErr, os.ErrNotExist) {
					return postUnlinkFail
				}
			}
			return origReconcile(name)
		}
		if _, newTail, _, err := f.ExpireV2Tail(16); !errors.Is(err, postUnlinkFail) || newTail != 16 {
			t.Fatalf("ExpireV2Tail(16) = tail=%d err=%v, want 16/%v", newTail, err, postUnlinkFail)
		}
		if _, statErr := os.Stat(expiredManifest); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected expired manifest unlinked before post-unlink sync failure: stat err=%v", statErr)
		}
		if len(f.v2ExpiredSyncDirs) == 0 {
			t.Fatal("expected pending v2ExpiredSyncDirs after post-unlink dir sync failure")
		}

		// Retrying ExpireV2Tail(16) while manifests dir sync still fails MUST
		// still fail closed even though no expired manifest files remain on disk.
		if _, _, _, err := f.ExpireV2Tail(16); !errors.Is(err, postUnlinkFail) {
			t.Fatalf("failing retry ExpireV2Tail(16) err=%v, want %v", err, postUnlinkFail)
		}
		if f.TransactionIndexTail() != 0 {
			t.Fatalf("TransactionIndexTail advanced to %d before post-unlink V2 dir sync succeeded", f.TransactionIndexTail())
		}

		// Clear fault: retry syncs manifestsDir, clears pending set, and reconciles tx-index tail.
		manifestsSyncs := 0
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == manifestsDir {
				manifestsSyncs++
			}
			return origReconcile(name)
		}
		if _, newTail, _, err := f.ExpireV2Tail(16); err != nil || newTail != 16 {
			t.Fatalf("clean retry ExpireV2Tail(16) = tail=%d err=%v, want 16/nil", newTail, err)
		}
		if manifestsSyncs == 0 || len(f.v2ExpiredSyncDirs) != 0 || f.TransactionIndexTail() != 16 {
			t.Fatalf("post-retry state: manifestsSyncs=%d pending=%v txTail=%d, want >0/empty/16",
				manifestsSyncs, f.v2ExpiredSyncDirs, f.TransactionIndexTail())
		}
	})
}

func TestIncompatibleV2TableConfigRejectedNonDestructivelyAndExactFamily(t *testing.T) {
	t.Run("mixedV1V2ExtraTablePreservesV1Suffix", func(t *testing.T) {
		dir := t.TempDir()
		twoTables := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		f, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("NewFreezer(2 tables): %v", err)
		}
		distinctRoot := func(n uint64) []byte {
			var root [32]byte
			binary.BigEndian.PutUint64(root[:8], n)
			binary.BigEndian.PutUint64(root[24:], ^n)
			return root[:]
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 32; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed 32 V1 rows: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 [0,16): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopen writable with an extra tx_infos table: MUST fail BEFORE opening/
		// creating tx_infos V1 files or running cross-table repair()!
		if bad, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("expected NewFreezer with extra tx_infos table to fail")
		} else if !strings.Contains(err.Error(), "missing configured table tx_infos") {
			t.Fatalf("unexpected error for extra table: %v", err)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "tx_infos.cidx")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("incompatible open created tx_infos.cidx before rejecting V2 mismatch: err=%v", statErr)
		}

		// Reopening with the original 2-table config MUST retain all 32 rows
		// including the entire V1-only suffix [16,32) intact!
		reopened, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("reopen original 2 tables: %v", err)
		}
		defer reopened.Close()
		if head, err := reopened.Ancients(); err != nil || head != 32 {
			t.Fatalf("reopened head=%d err=%v, want 32", head, err)
		}
		for n := uint64(0); n < 32; n++ {
			gotBody, err := reopened.Ancient("bodies", n)
			if err != nil || !bytes.Equal(gotBody, auditBodyPayload(n)) {
				t.Fatalf("bodies[%d] err=%v match=%v", n, err, bytes.Equal(gotBody, auditBodyPayload(n)))
			}
			gotRoot, err := reopened.Ancient("state_roots", n)
			if err != nil || !bytes.Equal(gotRoot, distinctRoot(n)) {
				t.Fatalf("state_roots[%d] err=%v match=%v", n, err, bytes.Equal(gotRoot, distinctRoot(n)))
			}
		}
	})

	t.Run("fewerConfiguredTablesRejectedBeforeIncompatibleManifestPublish", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer(3 tables): %v", err)
		}
		directSrc := func(kind string, n uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				return auditBodyPayload(n), nil
			case "tx_infos":
				return []byte(fmt.Sprintf("tx-%d", n)), nil
			default:
				var root [32]byte
				binary.BigEndian.PutUint64(root[:8], n)
				return root[:], nil
			}
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			SourceHead:    16,
			Source:        directSrc,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("direct MigrateV2 [0,16): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Reopening with fewer configured tables (omitting tx_infos) MUST fail
		// in both writable and readonly modes so no 2-table manifest can ever be published.
		twoTables := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 2049, twoTables); err == nil {
				_ = bad.Close()
				t.Fatalf("expected NewFreezer(readonly=%v, 2 tables) to reject unconfigured V2 table tx_infos", ro)
			} else if !strings.Contains(err.Error(), "unconfigured table tx_infos") {
				t.Fatalf("unexpected error for readonly=%v fewer tables: %v", ro, err)
			}
		}

		// Original 3-table store remains intact and usable; fully expired
		// tail == coverage exception remains valid for any table set.
		reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("reopen original 3 tables: %v", err)
		}
		if _, newTail, _, err := reopened.ExpireV2Tail(16); err != nil || newTail != 16 {
			_ = reopened.Close()
			t.Fatalf("ExpireV2Tail(16) = %d err=%v, want 16/nil", newTail, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		expiredTwo, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("fully expired tail==coverage store should accept 2 tables: %v", err)
		}
		_ = expiredTwo.Close()
	})
}

func TestTruncateTailSyncsFlushOffsetBeforePersistingVirtualTail(t *testing.T) {
	copyDirWithoutFlock := func(t *testing.T, src, dst string) {
		t.Helper()
		entries, err := os.ReadDir(src)
		if err != nil {
			t.Fatalf("ReadDir(%s): %v", src, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || entry.Name() == "FLOCK" {
				continue
			}
			data, err := os.ReadFile(filepath.Join(src, entry.Name()))
			if err != nil {
				t.Fatalf("ReadFile(%s): %v", entry.Name(), err)
			}
			if err := os.WriteFile(filepath.Join(dst, entry.Name()), data, 0644); err != nil {
				t.Fatalf("WriteFile(%s): %v", entry.Name(), err)
			}
		}
	}

	dir := t.TempDir()
	// Large shard (2049B) so all 20 small rows fit in shard 0 without rollover.
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	for name, tbl := range f.tables {
		if tbl.metadata.flushOffset != indexEntrySize {
			t.Fatalf("initial table %s flushOffset=%d, want %d", name, tbl.metadata.flushOffset, indexEntrySize)
		}
	}

	// Append 20 rows WITHOUT calling Sync() (flushOffset remains 6B).
	distinctRoot := func(n uint64) []byte {
		var root [32]byte
		binary.BigEndian.PutUint64(root[:8], n)
		binary.BigEndian.PutUint64(root[24:], ^n)
		return root[:]
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 20; n++ {
			if err := op.AppendRaw("bodies", n, []byte(fmt.Sprintf("b-%02d", n))); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("t-%02d", n))); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("ModifyAncients(20): %v", err)
	}
	for name, tbl := range f.tables {
		if tbl.metadata.flushOffset != indexEntrySize {
			t.Fatalf("pre-TruncateTail table %s flushOffset=%d, want 6", name, tbl.metadata.flushOffset)
		}
	}

	// Preflight sync failure must reject TruncateTail(16) without mutating any
	// table's virtualTail or latching recoveryErr.
	origSync := freezerMetaSyncHook
	defer func() { freezerMetaSyncHook = origSync }()
	preflightFail := errors.New("injected TruncateTail preflight flushOffset sync failure")
	srMetaPath := filepath.Clean(filepath.Join(dir, "state_roots.meta"))
	freezerMetaSyncHook = func(file *os.File) error {
		if filepath.Clean(file.Name()) == srMetaPath {
			return preflightFail
		}
		return nil
	}
	if _, err := f.TruncateTail(16); !errors.Is(err, preflightFail) {
		t.Fatalf("TruncateTail(16) with failing preflight sync err=%v, want %v", err, preflightFail)
	}
	if f.checkRecoveryErr() != nil {
		t.Fatalf("preflight sync failure unexpectedly latched recoveryErr: %v", f.checkRecoveryErr())
	}
	for name, tbl := range f.tables {
		if tbl.itemHidden.Load() != 0 || tbl.metadata.virtualTail != 0 {
			t.Fatalf("preflight failure advanced table %s tail: hidden=%d meta=%d",
				name, tbl.itemHidden.Load(), tbl.metadata.virtualTail)
		}
	}

	// Clear fault: TruncateTail(16) MUST establish durable flushOffset >= 102B
	// (126B for all 20 rows) BEFORE persisting virtualTail=16.
	freezerMetaSyncHook = origSync
	if _, err := f.TruncateTail(16); err != nil {
		t.Fatalf("TruncateTail(16): %v", err)
	}
	for name, tbl := range f.tables {
		if tbl.metadata.flushOffset != int64(21*indexEntrySize) {
			t.Fatalf("post-TruncateTail table %s flushOffset=%d, want %d", name, tbl.metadata.flushOffset, 21*indexEntrySize)
		}
	}
	if removed, err := f.PruneTailFiles(); err != nil || removed != 0 {
		t.Fatalf("PruneTailFiles() = %d err=%v, want 0/nil (single shard)", removed, err)
	}

	// Simulate an abrupt crash WITHOUT calling Close() or Sync() by copying the
	// live on-disk files to a fresh directory and opening a new writable Freezer.
	crashDir := t.TempDir()
	copyDirWithoutFlock(t, dir, crashDir)
	reopened, err := NewFreezer(crashDir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("crash-style reopen after TruncateTail(16) failed: %v", err)
	}
	defer reopened.Close()
	if head, err := reopened.Ancients(); err != nil || head != 20 {
		t.Fatalf("crash-reopened head=%d err=%v, want 20", head, err)
	}
	if tail, err := reopened.Tail(); err != nil || tail != 16 {
		t.Fatalf("crash-reopened tail=%d err=%v, want 16", tail, err)
	}
	for n := uint64(16); n < 20; n++ {
		got, err := reopened.Ancient("state_roots", n)
		if err != nil || !bytes.Equal(got, distinctRoot(n)) {
			t.Fatalf("crash-reopened state_roots[%d] err=%v match=%v", n, err, bytes.Equal(got, distinctRoot(n)))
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

func TestTruncateTailOnDirectV2RejectsWithoutLatchingRecoveryErr(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("tx-%d", n)), nil
		default:
			var root [32]byte
			binary.BigEndian.PutUint64(root[:8], n)
			return root[:], nil
		}
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    16,
		Source:        directSrc,
	}); err != nil {
		t.Fatalf("direct MigrateV2 [0,16): %v", err)
	}

	// Direct V2 store has logical head=16 while every V1 table has items=0.
	// Calling TruncateTail(1) must reject cleanly WITHOUT bumping mutationGeneration
	// or latching recoveryErr!
	genBefore := f.mutationGeneration.Load()
	if _, err := f.TruncateTail(1); err == nil || !strings.Contains(err.Error(), "tail truncation above head") {
		t.Fatalf("TruncateTail(1) on direct V2 err=%v, want tail truncation above head", err)
	}
	if genAfter := f.mutationGeneration.Load(); genAfter != genBefore {
		t.Fatalf("rejected TruncateTail(1) bumped mutationGeneration from %d to %d", genBefore, genAfter)
	}
	if err := f.checkRecoveryErr(); err != nil {
		t.Fatalf("harmless TruncateTail(1) poisoned healthy direct V2 freezer: %v", err)
	}
	// Non-direct MigrateV2(KeepV1: false) reconciliation must likewise fail closed
	// with a clean V1-head rejection without poisoning the store.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        false,
	}); err == nil || !strings.Contains(err.Error(), "tail truncation above head") {
		t.Fatalf("non-direct MigrateV2 on empty V1 err=%v, want tail truncation above head", err)
	}
	if err := f.checkRecoveryErr(); err != nil {
		t.Fatalf("non-direct MigrateV2 on direct V2 poisoned freezer: %v", err)
	}

	// Reads and further direct V2 publication continue working normally.
	if got, err := f.Ancient("bodies", 0); err != nil || !bytes.Equal(got, auditBodyPayload(0)) {
		t.Fatalf("Ancient(bodies, 0) after rejected TruncateTail: err=%v match=%v", err, bytes.Equal(got, auditBodyPayload(0)))
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    32,
		Source:        directSrc,
	}); err != nil {
		t.Fatalf("subsequent direct MigrateV2 [16,32): %v", err)
	}
}

func TestWritableStartupPreservesFailedPostUnlinkV2DirSyncAndFullyExpiredRestart(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}
	// Persist v2/tail.json at 16 while leaving segment [0,16) files and manifest
	// on disk to simulate a crash before expired file cleanup.
	if err := writeV2TailState(filepath.Join(dir, "v2"), v2TailState{
		Version: v2TailVersion,
		Tail:    16,
		Head:    32,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("writeV2TailState: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	origReconcile := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origReconcile }()

	manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
	expiredManifest := filepath.Join(manifestsDir, v2ManifestName(0, 16))
	postUnlinkFail := errors.New("injected startup post-unlink manifests dir sync failure")

	// Startup prerequisite sync succeeds (while expiredManifest still exists),
	// startup unlinks expiredManifest, then post-unlink sync of v2/manifests fails!
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			if _, statErr := os.Stat(expiredManifest); errors.Is(statErr, os.ErrNotExist) {
				return postUnlinkFail
			}
		}
		return origReconcile(name)
	}
	reopened, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("writable NewFreezer with post-unlink dir sync failure: %v", err)
	}
	if _, statErr := os.Stat(expiredManifest); !errors.Is(statErr, os.ErrNotExist) {
		_ = reopened.Close()
		t.Fatalf("expected startup to unlink expired manifest before failing post-unlink dir sync: err=%v", statErr)
	}
	if !reopened.HasPendingV2ExpiryCleanup() || len(reopened.v2ExpiredSyncDirs) == 0 {
		_ = reopened.Close()
		t.Fatalf("startup lost post-unlink obligation: HasPending=%v dirs=%v",
			reopened.HasPendingV2ExpiryCleanup(), reopened.v2ExpiredSyncDirs)
	}

	// Same-tail ExpireV2Tail(16) while fault still active MUST fail closed.
	if _, _, _, err := reopened.ExpireV2Tail(16); !errors.Is(err, postUnlinkFail) {
		_ = reopened.Close()
		t.Fatalf("ExpireV2Tail(16) while startup post-unlink fault active err=%v, want %v", err, postUnlinkFail)
	}

	// Clear fault: ExpireV2Tail(16) retries v2/manifests sync and clears obligation.
	manifestsSyncs := 0
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			manifestsSyncs++
		}
		return origReconcile(name)
	}
	if _, _, _, err := reopened.ExpireV2Tail(16); err != nil {
		_ = reopened.Close()
		t.Fatalf("clean ExpireV2Tail(16) after startup fault cleared: %v", err)
	}
	if manifestsSyncs == 0 || reopened.HasPendingV2ExpiryCleanup() {
		_ = reopened.Close()
		t.Fatalf("post-retry state: manifestsSyncs=%d pending=%v, want >0/false",
			manifestsSyncs, reopened.HasPendingV2ExpiryCleanup())
	}

	// Fully expire [16,32) so tail == coverage == 32 with zero remaining manifests,
	// while empty v2/<kind> directories remain on disk.
	v2ReconcileSyncDir = origReconcile
	if _, newTail, _, err := reopened.ExpireV2Tail(32); err != nil || newTail != 32 {
		_ = reopened.Close()
		t.Fatalf("ExpireV2Tail(32) = %d err=%v, want 32/nil", newTail, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Restarting a fully expired store MUST still sync existing empty v2/<kind>
	// directories and fail closed if one of their syncs fails.
	bodiesDir := filepath.Clean(filepath.Join(dir, "v2", "bodies"))
	emptyDirFail := errors.New("injected fully-expired empty v2/bodies dir sync failure")
	v2ReconcileSyncDir = func(name string) error {
		if filepath.Clean(name) == bodiesDir {
			return emptyDirFail
		}
		return origReconcile(name)
	}
	if bad, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); !errors.Is(err, emptyDirFail) {
		if bad != nil {
			_ = bad.Close()
		}
		t.Fatalf("fully expired writable restart with failing v2/bodies sync err=%v, want %v", err, emptyDirFail)
	}

	syncedSet := make(map[string]int)
	v2ReconcileSyncDir = func(name string) error {
		syncedSet[filepath.Clean(name)]++
		return origReconcile(name)
	}
	finalOpen, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("clean restart of fully expired store: %v", err)
	}
	defer finalOpen.Close()
	for _, rel := range []string{"v2/bodies", "v2/tx_infos", "v2/state_roots", "v2/manifests", "v2"} {
		wantDir := filepath.Clean(filepath.Join(dir, rel))
		if syncedSet[wantDir] == 0 {
			t.Fatalf("fully expired writable restart skipped syncing existing dir %s (synced=%v)", wantDir, syncedSet)
		}
	}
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

func TestFailedEagerBatchRollbackPersistsBoundaryAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	uncompressedTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	// 128-byte shards with 32-byte payloads: rows 0..3 fill shard 0 (128B), and
	// row 4 forces an eager commit + advanceHead() (doSync) of rows 0..3 across
	// ALL THREE tables inside ModifyAncients!
	f, err := NewFreezer(dir, "", false, 128, uncompressedTables)
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}

	origAtomicSync := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomicSync }()

	cbFail := errors.New("injected callback failure after all-table eager commit")
	rbSyncFail := errors.New("injected rollback failure before index truncation across all tables")
	payload := func(tag byte, n uint64) []byte {
		var b [32]byte
		b[0] = tag
		binary.BigEndian.PutUint64(b[1:9], n)
		return b[:]
	}

	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 5; n++ {
			if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
				return err
			}
		}
		// All three tables have now eagerly committed & synced rows 0..3
		// (30B index, flushOffset=30B). Fail rollback BEFORE truncateHead(0)
		// touches any index file so all 3 tables genuinely retain durable 4-row
		// prefixes on disk!
		for name, tbl := range f.tables {
			if got := tbl.items.Load(); got != 4 {
				t.Fatalf("table %s expected eager commit to 4, got %d", name, got)
			}
			tbl.tailDirSyncPending = true
		}
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				return rbSyncFail
			}
			return origAtomicSync(name)
		}
		return cbFail
	}); !errors.Is(err, cbFail) {
		_ = f.Close()
		t.Fatalf("ModifyAncients err=%v, want %v", err, cbFail)
	}
	if !errors.Is(f.checkRecoveryErr(), rbSyncFail) {
		_ = f.Close()
		t.Fatalf("recoveryErr=%v, want %v", f.checkRecoveryErr(), rbSyncFail)
	}
	for name, tbl := range f.tables {
		if got := tbl.items.Load(); got != 4 {
			_ = f.Close()
			t.Fatalf("table %s items=%d after failed rollback, want 4", name, got)
		}
	}
	if marker, ok, err := f.readPendingBatchMarker(); err != nil || !ok || marker.PrevItem == nil || *marker.PrevItem != 0 {
		_ = f.Close()
		t.Fatalf("pending batch marker = %+v ok=%v err=%v, want PrevItem=0", marker, ok, err)
	}

	// Clear fault and Close: poisoned Close must return rbSyncFail without
	// calling doSync(), while still releasing FLOCK and preserving the 4 eager
	// rows + batch-pending.json on disk for restart repair.
	atomicRenameSyncDir = origAtomicSync
	if err := f.Close(); !errors.Is(err, rbSyncFail) {
		t.Fatalf("Close after rollback failure err=%v, want %v", err, rbSyncFail)
	}
	for _, idxFile := range []string{"bodies.ridx", "tx_infos.ridx", "state_roots.ridx"} {
		st, statErr := os.Stat(filepath.Join(dir, idxFile))
		if statErr != nil || st.Size() != int64(5*indexEntrySize) {
			t.Fatalf("post-Close %s size=%v err=%v, want 30B (all 4 eager rows intact on disk)", idxFile, st, statErr)
		}
	}
	if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); statErr != nil {
		t.Fatalf("expected %s to remain on disk after Close: %v", batchPendingFilename, statErr)
	}

	// Readonly open MUST reject the uncommitted eager batch.
	if ro, err := NewFreezer(dir, "", true, 128, uncompressedTables); err == nil {
		_ = ro.Close()
		t.Fatal("expected readonly NewFreezer to reject uncommitted eager batch marker")
	} else if !strings.Contains(err.Error(), "uncommitted eager batch") {
		t.Fatalf("unexpected readonly error: %v", err)
	}

	// Writable reopen MUST roll back all 3 tables to PrevItem=0 (discarding the
	// failed batch prefix), remove batch-pending.json, and accept clean writes!
	reopened, err := NewFreezer(dir, "", false, 128, uncompressedTables)
	if err != nil {
		t.Fatalf("writable reopen NewFreezer: %v", err)
	}
	defer reopened.Close()
	if head, err := reopened.Ancients(); err != nil || head != 0 {
		t.Fatalf("reopened head=%d err=%v, want 0 (failed eager batch discarded)", head, err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected %s cleared after writable repair: stat err=%v", batchPendingFilename, statErr)
	}
	// Fresh batch [0, 5) with eager rollover succeeds cleanly and removes marker.
	if _, err := reopened.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 5; n++ {
			if err := op.AppendRaw("bodies", n, payload('X', n)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, payload('Y', n)); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, payload('Z', n)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("fresh ModifyAncients(0..5) after repair: %v", err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected %s removed after successful eager batch: stat err=%v", batchPendingFilename, statErr)
	}
	for n := uint64(0); n < 5; n++ {
		got, err := reopened.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, payload('X', n)) {
			t.Fatalf("post-repair bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, payload('X', n)))
		}
	}

	t.Run("markerPostRenameSyncFailureNeverStrandsStaleMarker", func(t *testing.T) {
		dir2 := t.TempDir()
		f2, err := NewFreezer(dir2, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		// One-shot post-rename syncDir failure while writing batch-pending.json:
		// rollback must unlink the renamed marker and sync dir cleanly so a
		// subsequent non-eager batch [0,4) survives reopen untouched!
		oneShotFail := errors.New("injected one-shot marker post-rename dir sync failure")
		failedOnce := false
		atomicRenameSyncDir = func(name string) error {
			if !failedOnce && filepath.Clean(name) == filepath.Clean(dir2) {
				if _, statErr := os.Stat(filepath.Join(dir2, batchPendingFilename)); statErr == nil {
					failedOnce = true
					return oneShotFail
				}
			}
			return origSync(name)
		}
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, payload('A', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('C', n)); err != nil {
					return err
				}
			}
			return nil
		}); !errors.Is(err, oneShotFail) {
			_ = f2.Close()
			t.Fatalf("ModifyAncients with one-shot marker sync failure err=%v, want %v", err, oneShotFail)
		}
		if !failedOnce || f2.checkRecoveryErr() != nil {
			_ = f2.Close()
			t.Fatalf("post-one-shot state: failedOnce=%v recoveryErr=%v, want true/nil", failedOnce, f2.checkRecoveryErr())
		}
		if _, statErr := os.Stat(filepath.Join(dir2, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
			_ = f2.Close()
			t.Fatalf("stale %s left after post-rename marker sync failure: err=%v", batchPendingFilename, statErr)
		}
		// Non-eager batch [0,4) must survive Close + reopen without being rolled back!
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 4; n++ {
				if err := op.AppendRaw("bodies", n, payload('K', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('L', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('M', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("subsequent non-eager ModifyAncients(0..4): %v", err)
		}
		if err := f2.Sync(); err != nil {
			_ = f2.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f2.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		re2, err := NewFreezer(dir2, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		defer re2.Close()
		if head, err := re2.Ancients(); err != nil || head != 4 {
			t.Fatalf("reopened head=%d err=%v, want 4", head, err)
		}
		// Persistent dir sync failure on marker write+cleanup must latch recoveryErr.
		persistFail := errors.New("injected persistent marker dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir2) {
				return persistFail
			}
			return origSync(name)
		}
		if _, err := re2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(4); n < 9; n++ {
				if err := op.AppendRaw("bodies", n, payload('P', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('Q', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('R', n)); err != nil {
					return err
				}
			}
			return nil
		}); !errors.Is(err, persistFail) {
			t.Fatalf("ModifyAncients with persistent marker dir sync failure err=%v, want %v", err, persistFail)
		}
		if !errors.Is(re2.checkRecoveryErr(), persistFail) {
			t.Fatalf("expected persistent marker cleanup sync failure to latch recoveryErr=%v, got %v", persistFail, re2.checkRecoveryErr())
		}
	})
}

func TestEagerBatchMarkerFailureMatrixAndBounds(t *testing.T) {
	uncompressedTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	payload := func(tag byte, n uint64) []byte {
		var b [32]byte
		b[0] = tag
		binary.BigEndian.PutUint64(b[1:9], n)
		return b[:]
	}

	t.Run("postUnlinkDirSyncFailureBlocksSubsequentWritesAndSync", func(t *testing.T) {
		// 2PC commit-point invariant: buffer-limit eager flush (>2 MiB) writes
		// batch-pending.json (PrevItem=0), commit() + pre-unlink table.Sync()
		// durably sync ALL tables through complete item=5 (flushOffset=36B),
		// os.Remove(batch-pending.json) succeeds, then post-unlink dir sync fails.
		// Live instance must latch recoveryErr without rolling back (avoiding a
		// partial batch), block all subsequent writes/Sync, and reopen cleanly
		// at complete atomic item=5 (never partial 4).
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		postUnlinkFail := errors.New("injected persistent post-unlink marker dir sync failure")
		markerPath := filepath.Join(dir, batchPendingFilename)
		sawMarkerExist := false
		postUnlinkSyncAttempts := 0
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				if _, statErr := os.Stat(markerPath); statErr == nil {
					sawMarkerExist = true
					return origSync(name)
				}
				if sawMarkerExist {
					postUnlinkSyncAttempts++
					return postUnlinkFail
				}
			}
			return origSync(name)
		}

		bigBody := bytes.Repeat([]byte{0xAB}, 512*1024)
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		})
		if !errors.Is(err, postUnlinkFail) {
			_ = f.Close()
			t.Fatalf("ModifyAncients post-unlink sync failure err=%v, want %v", err, postUnlinkFail)
		}
		if postUnlinkSyncAttempts != 1 {
			_ = f.Close()
			t.Fatalf("expected exactly 1 post-unlink dir sync attempt (commit point passed, no rollback), got %d", postUnlinkSyncAttempts)
		}
		if !errors.Is(f.checkRecoveryErr(), postUnlinkFail) {
			_ = f.Close()
			t.Fatalf("recoveryErr=%v, want %v", f.checkRecoveryErr(), postUnlinkFail)
		}
		if !f.pendingBatchDirSync {
			_ = f.Close()
			t.Fatal("expected pendingBatchDirSync=true while post-unlink sync remains unresolved")
		}
		// Subsequent small non-eager ModifyAncients and Sync MUST fail closed!
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 0, payload('X', 0)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 0, payload('Y', 0)); err != nil {
				return err
			}
			return op.AppendRaw("state_roots", 0, payload('Z', 0))
		}); !errors.Is(err, postUnlinkFail) {
			_ = f.Close()
			t.Fatalf("subsequent ModifyAncients err=%v, want %v", err, postUnlinkFail)
		}
		if err := f.Sync(); !errors.Is(err, postUnlinkFail) {
			_ = f.Close()
			t.Fatalf("subsequent Sync() err=%v, want %v", err, postUnlinkFail)
		}
		atomicRenameSyncDir = origSync
		if closeErr := f.Close(); !errors.Is(closeErr, postUnlinkFail) {
			t.Fatalf("poisoned Close err=%v, want %v", closeErr, postUnlinkFail)
		}
		re, err := NewFreezer(dir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen dir after post-unlink sync failure: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 5 {
			t.Fatalf("reopened dir head=%d err=%v, want atomic complete 5/nil", head, err)
		}

		// Also verify rollback-path post-unlink dir sync failure after an aborted
		// eager batch latches recoveryErr while reopen recovers complete prevItem=0
		// and accepts fresh writes cleanly.
		dir2 := t.TempDir()
		f2, err := NewFreezer(dir2, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer(dir2): %v", err)
		}
		markerPath2 := filepath.Join(dir2, batchPendingFilename)
		saw2 := false
		postSyncs2 := 0
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir2) {
				if _, statErr := os.Stat(markerPath2); statErr == nil {
					saw2 = true
					return origSync(name)
				}
				if saw2 {
					postSyncs2++
					return postUnlinkFail
				}
			}
			return origSync(name)
		}
		abortErr := errors.New("abort eager batch before commit point")
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return abortErr
		}); !errors.Is(err, abortErr) {
			_ = f2.Close()
			t.Fatalf("aborted eager ModifyAncients err=%v, want %v", err, abortErr)
		}
		if postSyncs2 != 1 || !f2.pendingBatchDirSync || !errors.Is(f2.checkRecoveryErr(), postUnlinkFail) {
			_ = f2.Close()
			t.Fatalf("rollback post-unlink state: postSyncs=%d pending=%v recoveryErr=%v, want 1/true/%v",
				postSyncs2, f2.pendingBatchDirSync, f2.checkRecoveryErr(), postUnlinkFail)
		}
		atomicRenameSyncDir = origSync
		if closeErr := f2.Close(); !errors.Is(closeErr, postUnlinkFail) {
			t.Fatalf("Close(dir2) err=%v, want %v", closeErr, postUnlinkFail)
		}
		re2, err := NewFreezer(dir2, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen dir2: %v", err)
		}
		defer re2.Close()
		if head, err := re2.Ancients(); err != nil || head != 0 {
			t.Fatalf("reopened dir2 head=%d err=%v, want 0/nil", head, err)
		}
		if _, err := re2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 4; n++ {
				if err := op.AppendRaw("bodies", n, payload('A', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('C', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("subsequent ModifyAncients after reopen: %v", err)
		}
		if err := re2.Sync(); err != nil {
			t.Fatalf("Sync: %v", err)
		}
		if head, err := re2.Ancients(); err != nil || head != 4 {
			t.Fatalf("dir2 head=%d err=%v, want 4/nil", head, err)
		}
	})

	t.Run("preRenameWriteFailureAndPostCommitUnlinkFailure", func(t *testing.T) {
		// 1. Pre-rename marker write failure: deterministically fail inside
		// writePendingBatchMarker BEFORE temp file creation/rename (works even
		// under root and proves the marker hook itself rejected the eager commit
		// before any shard rollover occurred).
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		preRenameErr := errors.New("injected pre-rename pending marker write failure")
		f.testBeforePendingBatchMarkerSave = func() error {
			return preRenameErr
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		}); !errors.Is(err, preRenameErr) {
			t.Fatalf("pre-rename marker failure err=%v, want %v", err, preRenameErr)
		}
		f.testBeforePendingBatchMarkerSave = nil
		if f.checkRecoveryErr() != nil {
			t.Fatalf("pre-rename failure should not latch recoveryErr: %v", f.checkRecoveryErr())
		}
		if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("pre-rename failure stranded marker: %v", statErr)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "bodies.0001.rdat")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("pre-rename marker failure allowed shard rollover to bodies.0001.rdat: %v", statErr)
		}

		// 2. Successful batch commit followed by marker unlink failure (dir becomes
		// read-only right before returning from callback after buffer-limit eager flush).
		if os.Geteuid() == 0 {
			t.Skip("chmod 0555 does not block root")
		}
		dir2 := t.TempDir()
		f2, err := NewFreezer(dir2, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer(dir2): %v", err)
		}
		defer func() {
			_ = os.Chmod(dir2, 0755)
			_ = f2.Close()
		}()
		bigBody := bytes.Repeat([]byte{0xCD}, 512*1024)
		_, err = f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			// Marker is now on disk; block os.Remove(batch-pending.json) while open
			// table FDs still allow writeBatch.commit() to succeed.
			return os.Chmod(dir2, 0555)
		})
		_ = os.Chmod(dir2, 0755)
		if err == nil {
			t.Fatal("expected post-commit marker unlink failure on read-only dir")
		}
		if f2.checkRecoveryErr() == nil {
			t.Fatal("expected failed rollback marker cleanup on read-only dir to latch recoveryErr")
		}
		if f2.head.Load() != 0 {
			t.Fatalf("f2.head=%d after unlink failure, want 0", f2.head.Load())
		}
		for name, tbl := range f2.tables {
			if got := tbl.items.Load(); got != 0 {
				t.Fatalf("table %s items=%d after rollback on unlink failure, want 0", name, got)
			}
		}
		if err := f2.Close(); err == nil {
			t.Fatal("expected poisoned Close(dir2) to return recovery error")
		}
		re2, err := NewFreezer(dir2, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen dir2 after unlink failure: %v", err)
		}
		defer re2.Close()
		if head, err := re2.Ancients(); err != nil || head != 0 {
			t.Fatalf("reopened dir2 head=%d err=%v, want 0/nil", head, err)
		}
		if _, statErr := os.Stat(filepath.Join(dir2, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected marker cleared on reopen: %v", statErr)
		}
	})

	t.Run("failedRollbackBeforeCommitPointPreservesDurableMarker", func(t *testing.T) {
		// Under 2PC, pre-unlink table.Sync() runs BEFORE clearPendingBatchMarker.
		// Use a 2 MiB shard limit and 512 KiB payloads across ALL 3 tables so ALL 3
		// tables roll over shard 0 -> shard 1 and persist flushOffset=30B (> 6B)
		// BEFORE pre-unlink Sync fails and all 3 tables fail rollback!
		// A marker-removed copy MUST reopen at >= 4 while the marked dir reopens at 0,
		// independently proving rollback to 0 is strictly marker-driven!
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		markerPath := filepath.Join(dir, batchPendingFilename)
		sawInitialMarker := false
		preUnlinkErr := errors.New("injected pre-unlink table.Sync + rollback dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				if _, statErr := os.Stat(markerPath); statErr == nil {
					if !sawInitialMarker {
						sawInitialMarker = true
						return origSync(name)
					}
					return preUnlinkErr
				}
			}
			return origSync(name)
		}
		bigBody := bytes.Repeat([]byte{0xEF}, 512*1024)
		bigTx := bytes.Repeat([]byte{0xCD}, 512*1024)
		bigRoot := bytes.Repeat([]byte{0xAB}, 512*1024)
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, bigTx); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, bigRoot); err != nil {
					return err
				}
			}
			for _, tbl := range f.tables {
				tbl.tailDirSyncPending = true
			}
			f.testBeforePendingBatchMarkerSave = func() error {
				return errors.New("replacement marker write must not be needed")
			}
			return nil
		})
		f.testBeforePendingBatchMarkerSave = nil
		if !errors.Is(err, preUnlinkErr) {
			_ = f.Close()
			t.Fatalf("ModifyAncients err=%v, want %v", err, preUnlinkErr)
		}
		if !errors.Is(f.checkRecoveryErr(), preUnlinkErr) {
			_ = f.Close()
			t.Fatalf("recoveryErr=%v, want %v", f.checkRecoveryErr(), preUnlinkErr)
		}
		// Verify ALL 3 tables persisted flushOffset > 6B from shard rollover!
		for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
			mf, openErr := os.Open(filepath.Join(dir, kind+".meta"))
			if openErr != nil {
				_ = f.Close()
				t.Fatalf("open %s.meta: %v", kind, openErr)
			}
			meta := decodeV2(mf)
			_ = mf.Close()
			if meta == nil || meta.flushOffset <= indexEntrySize {
				_ = f.Close()
				t.Fatalf("expected %s.meta persisted flushOffset > %d from shard rollover, got %+v", kind, indexEntrySize, meta)
			}
		}
		for name, tbl := range f.tables {
			if got := tbl.items.Load(); got != 5 {
				_ = f.Close()
				t.Fatalf("table %s items=%d after all-table rollback failure, want 5", name, got)
			}
		}
		m, ok, readErr := f.readPendingBatchMarker()
		if readErr != nil || !ok || m.PrevItem == nil || *m.PrevItem != 0 || len(m.Tables) != 3 {
			_ = f.Close()
			t.Fatalf("preserved pending marker = %+v ok=%v err=%v, want valid PrevItem=0 Tables=3", m, ok, readErr)
		}
		atomicRenameSyncDir = origSync
		if err := f.Close(); !errors.Is(err, preUnlinkErr) {
			t.Fatalf("poisoned Close err=%v, want %v", err, preUnlinkErr)
		}

		// Marker-free control: removing batch-pending.json from a copy MUST reopen
		// with positive durable head (>= 4), proving rollback to 0 is strictly marker-driven!
		controlDir := t.TempDir()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.IsDir() || e.Name() == "FLOCK" || e.Name() == batchPendingFilename {
				continue
			}
			data, rErr := os.ReadFile(filepath.Join(dir, e.Name()))
			if rErr != nil {
				t.Fatal(rErr)
			}
			if wErr := os.WriteFile(filepath.Join(controlDir, e.Name()), data, 0644); wErr != nil {
				t.Fatal(wErr)
			}
		}
		ctrl, err := NewFreezer(controlDir, "", false, 2*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("control reopen without marker: %v", err)
		}
		ctrlHead, ctrlErr := ctrl.Ancients()
		_ = ctrl.Close()
		if ctrlErr != nil || ctrlHead < 4 {
			t.Fatalf("marker-free control reopened head=%d err=%v, want >= 4/nil", ctrlHead, ctrlErr)
		}

		// Marked reopen MUST roll back all 3 tables cleanly to 0!
		re, err := NewFreezer(dir, "", false, 2*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen after preserved marker: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 0 {
			t.Fatalf("reopened head=%d err=%v, want 0/nil", head, err)
		}
	})

	t.Run("failedRollbackPeriodicSyncBeforeCommitPointPreservesDurableMarker", func(t *testing.T) {
		// Periodic-sync variant (no shard rollover): age lastSync > 30s on ALL 3
		// tables and append 513 items so ALL 3 tables persist flushOffset > 6B
		// during ModifyAncients BEFORE arming tailDirSyncPending to fail pre-unlink
		// Sync and all-table rollback!
		// Marker-free control MUST reopen at 513 while marked dir rolls back to 0!
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		for _, tbl := range f.tables {
			tbl.lastSync = time.Now().Add(-2 * time.Minute)
		}
		origSync := atomicRenameSyncDir
		origMetaSync := freezerMetaSyncHook
		defer func() {
			atomicRenameSyncDir = origSync
			freezerMetaSyncHook = origMetaSync
		}()

		markerPath := filepath.Join(dir, batchPendingFilename)
		sawInitialMarker := false
		preUnlinkErr := errors.New("injected periodic-sync pre-unlink + rollback failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				if _, statErr := os.Stat(markerPath); statErr == nil {
					if !sawInitialMarker {
						sawInitialMarker = true
						f.testBeforePendingBatchMarkerSave = func() error {
							return errors.New("replacement marker write must not be needed")
						}
						return origSync(name)
					}
					return preUnlinkErr
				}
			}
			return origSync(name)
		}
		syncedMeta := make(map[string]bool)
		var armPendingOnce sync.Once
		freezerMetaSyncHook = func(file *os.File) error {
			if err := file.Sync(); err != nil {
				return err
			}
			syncedMeta[filepath.Base(file.Name())] = true
			// Arm tailDirSyncPending on all 3 tables ONLY after ALL 3 tables have
			// persisted flushOffset > 6B!
			if syncedMeta["bodies.meta"] && syncedMeta["tx_infos.meta"] && syncedMeta["state_roots.meta"] {
				armPendingOnce.Do(func() {
					for _, tbl := range f.tables {
						tbl.tailDirSyncPending = true
					}
				})
			}
			return nil
		}
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 513; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		})
		f.testBeforePendingBatchMarkerSave = nil
		freezerMetaSyncHook = origMetaSync
		if !errors.Is(err, preUnlinkErr) {
			_ = f.Close()
			t.Fatalf("ModifyAncients periodic-sync err=%v, want %v", err, preUnlinkErr)
		}
		for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
			mf, openErr := os.Open(filepath.Join(dir, kind+".meta"))
			if openErr != nil {
				_ = f.Close()
				t.Fatalf("open %s.meta: %v", kind, openErr)
			}
			meta := decodeV2(mf)
			_ = mf.Close()
			if meta == nil || meta.flushOffset <= indexEntrySize {
				_ = f.Close()
				t.Fatalf("expected %s.meta persisted flushOffset > %d from periodic sync, got %+v", kind, indexEntrySize, meta)
			}
		}
		m, ok, readErr := f.readPendingBatchMarker()
		if readErr != nil || !ok || m.PrevItem == nil || *m.PrevItem != 0 || len(m.Tables) != 3 {
			_ = f.Close()
			t.Fatalf("preserved pending marker = %+v ok=%v err=%v, want valid PrevItem=0 Tables=3", m, ok, readErr)
		}
		atomicRenameSyncDir = origSync
		if err := f.Close(); !errors.Is(err, preUnlinkErr) {
			t.Fatalf("poisoned Close err=%v, want %v", err, preUnlinkErr)
		}

		// Marker-free control MUST reopen at 513, proving rollback to 0 is strictly marker-driven!
		controlDir := t.TempDir()
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range entries {
			if e.IsDir() || e.Name() == "FLOCK" || e.Name() == batchPendingFilename {
				continue
			}
			data, rErr := os.ReadFile(filepath.Join(dir, e.Name()))
			if rErr != nil {
				t.Fatal(rErr)
			}
			if wErr := os.WriteFile(filepath.Join(controlDir, e.Name()), data, 0644); wErr != nil {
				t.Fatal(wErr)
			}
		}
		ctrl, err := NewFreezer(controlDir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("periodic control reopen without marker: %v", err)
		}
		ctrlHead, ctrlErr := ctrl.Ancients()
		_ = ctrl.Close()
		if ctrlErr != nil || ctrlHead != 513 {
			t.Fatalf("periodic marker-free control reopened head=%d err=%v, want 513/nil", ctrlHead, ctrlErr)
		}

		re, err := NewFreezer(dir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("reopen after periodic-sync preserved marker: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 0 {
			t.Fatalf("reopened head=%d err=%v, want 0/nil", head, err)
		}
	})

	t.Run("nonzeroPrevItemMultipleEagerFlushesRollbackAcrossRestart", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		// Commit & sync initial rows [0, 8) cleanly.
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, payload('0', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('1', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('2', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed [0,8): %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync [0,8): %v", err)
		}

		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()
		cbFail := errors.New("injected fail after multiple eager flushes from head 8")
		rbFail := errors.New("injected rollback fail at head 8")
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			// Appending rows [8, 20) forces multiple shard rollovers (at 12 and 16).
			for n := uint64(8); n < 20; n++ {
				if err := op.AppendRaw("bodies", n, payload('A', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('C', n)); err != nil {
					return err
				}
			}
			for name, tbl := range f.tables {
				if got := tbl.items.Load(); got < 16 {
					t.Fatalf("table %s expected >=16 eager items across multiple rollovers, got %d", name, got)
				}
				tbl.tailDirSyncPending = true
			}
			atomicRenameSyncDir = func(name string) error {
				if filepath.Clean(name) == filepath.Clean(dir) {
					return rbFail
				}
				return origSync(name)
			}
			return cbFail
		}); !errors.Is(err, cbFail) {
			_ = f.Close()
			t.Fatalf("ModifyAncients [8,20) err=%v, want %v", err, cbFail)
		}
		m, ok, mErr := f.readPendingBatchMarker()
		if mErr != nil || !ok || m.PrevItem == nil || *m.PrevItem != 8 {
			_ = f.Close()
			t.Fatalf("marker=%+v ok=%v err=%v, want PrevItem=8", m, ok, mErr)
		}
		atomicRenameSyncDir = origSync
		if err := f.Close(); !errors.Is(err, rbFail) {
			t.Fatalf("poisoned Close err=%v, want %v", err, rbFail)
		}
		if ro, err := NewFreezer(dir, "", true, 128, uncompressedTables); err == nil {
			_ = ro.Close()
			t.Fatal("expected readonly open to reject pending marker at prevItem=8")
		}
		re, err := NewFreezer(dir, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("writable reopen: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 8 {
			t.Fatalf("reopened head=%d err=%v, want 8/nil", head, err)
		}
		for n := uint64(0); n < 8; n++ {
			got, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, payload('0', n)) {
				t.Fatalf("bodies[%d] after rollback to 8: err=%v match=%v", n, err, bytes.Equal(got, payload('0', n)))
			}
		}
	})

	t.Run("markerSchemaTableFamilyAndBoundsParity", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed [0,8): %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if _, err := f.TruncateTail(4); err != nil {
			_ = f.Close()
			t.Fatalf("TruncateTail(4): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		markerPath := filepath.Join(dir, batchPendingFilename)
		badMarkers := []struct {
			name    string
			body    string
			wantErr string
		}{
			{"missingPrevItemAndTables", `{"version":1}`, "missing prevItem"},
			{"nullPrevItem", `{"version":1,"prevItem":null,"tables":["bodies","state_roots","tx_infos"]}`, "unsigned integer"},
			{"unknownField", `{"version":1,"prevItem":4,"tables":["bodies","state_roots","tx_infos"],"extra":1}`, "unknown field"},
			{"caseInsensitiveFieldAlias", `{"version":1,"PrevItem":4,"tables":["bodies","state_roots","tx_infos"]}`, "unknown field"},
			{"duplicatePrevItemField", `{"version":1,"prevItem":8,"prevItem":4,"tables":["bodies","state_roots","tx_infos"]}`, "duplicate field"},
			{"trailingJSON", `{"version":1,"prevItem":4,"tables":["bodies","state_roots","tx_infos"]} {}`, "trailing data"},
			{"emptyTables", `{"version":1,"prevItem":4,"tables":[]}`, "must not be empty"},
			{"duplicateTable", `{"version":1,"prevItem":4,"tables":["bodies","bodies","state_roots"]}`, "duplicate table"},
			{"mismatchedTableSet", `{"version":1,"prevItem":4,"tables":["bodies","state_roots"]}`, "does not match configured tables"},
			{"belowPrunedTail", `{"version":1,"prevItem":2,"tables":["bodies","state_roots","tx_infos"]}`, "below tail"},
		}
		for _, tc := range badMarkers {
			if err := os.WriteFile(markerPath, []byte(tc.body), 0644); err != nil {
				t.Fatal(err)
			}
			for _, ro := range []bool{true, false} {
				if bad, err := NewFreezer(dir, "", ro, 2049, uncompressedTables); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					if bad != nil {
						_ = bad.Close()
					}
					t.Fatalf("case %s (readonly=%v): err=%v, want substring %q", tc.name, ro, err, tc.wantErr)
				}
			}
		}

		// Independent zero-history fixture (no v1-tables.json and no non-empty V1
		// tables) proves marker validation itself rejects empty configured table
		// set map[string]TableConfig{} without deleting batch-pending.json!
		zeroDir := t.TempDir()
		zeroMarker := filepath.Join(zeroDir, batchPendingFilename)
		if err := os.WriteFile(zeroMarker, []byte(`{"version":1,"prevItem":0,"tables":["bodies","state_roots","tx_infos"]}`), 0644); err != nil {
			t.Fatal(err)
		}
		for _, ro := range []bool{true, false} {
			if bad, err := NewFreezer(zeroDir, "", ro, 2049, map[string]TableConfig{}); err == nil || !strings.Contains(err.Error(), "does not match configured tables") {
				if bad != nil {
					_ = bad.Close()
				}
				t.Fatalf("zero-history empty table config (readonly=%v) err=%v, want table-set mismatch", ro, err)
			}
			if _, statErr := os.Stat(zeroMarker); statErr != nil {
				t.Fatalf("empty table config (readonly=%v) deleted pending marker: %v", ro, statErr)
			}
		}

		// Valid pending marker at prevItem=6 on the populated dir rolls back cleanly to 6.
		if err := os.WriteFile(markerPath, []byte(`{"version":1,"prevItem":6,"tables":["bodies","state_roots","tx_infos"]}`), 0644); err != nil {
			t.Fatal(err)
		}
		re, err := NewFreezer(dir, "", false, 2049, uncompressedTables)
		if err != nil {
			t.Fatalf("3-table reopen with valid prevItem=6 marker: %v", err)
		}
		if head, err := re.Ancients(); err != nil || head != 6 {
			_ = re.Close()
			t.Fatalf("reopened head=%d err=%v, want 6/nil", head, err)
		}
		if err := re.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// Direct V2 parity: V1 head=0, V2 coverage=16, marker prevItem=0 MUST fail
		// on BOTH readonly and writable opens!
		v2Dir := t.TempDir()
		fv2, err := NewFreezer(v2Dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer(v2Dir): %v", err)
		}
		if _, err := fv2.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			SourceHead:    16,
			Source: func(kind string, n uint64) ([]byte, error) {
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
			},
		}); err != nil {
			_ = fv2.Close()
			t.Fatalf("direct MigrateV2: %v", err)
		}
		if err := fv2.Close(); err != nil {
			t.Fatalf("Close(v2Dir): %v", err)
		}
		if err := os.WriteFile(filepath.Join(v2Dir, batchPendingFilename),
			[]byte(`{"version":1,"prevItem":0,"tables":["bodies","state_roots","tx_infos"]}`), 0644); err != nil {
			t.Fatal(err)
		}
		for _, ro := range []bool{true, false} {
			if bad, err := NewFreezer(v2Dir, "", ro, 2049, auditTableConfigs()); err == nil || !strings.Contains(err.Error(), "below immutable V2 coverage") {
				if bad != nil {
					_ = bad.Close()
				}
				t.Fatalf("direct V2 (readonly=%v) marker prevItem=0 err=%v, want below immutable V2 coverage", ro, err)
			}
		}
	})

	t.Run("periodicSyncSingleDecisionNoTOCTOU", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 8*1024*1024, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()

		origIdxWrite := freezerBatchIndexWrite
		defer func() { freezerBatchIndexWrite = origIdxWrite }()

		// 1. Pre-write check is false (lastSync = 20s ago), then mid-write inside
		// freezerBatchIndexWrite we age ONLY the table currently committing past 30s
		// on >512 rows: commit() MUST reuse the pre-write decision (false) and NOT
		// invoke table.Sync() on any table!
		beforeOffsets := make(map[string]int64, len(f.tables))
		for name, tbl := range f.tables {
			tbl.lastSync = time.Now().Add(-20 * time.Second)
			beforeOffsets[name] = tbl.metadata.flushOffset
		}
		origMetaSync := freezerMetaSyncHook
		defer func() { freezerMetaSyncHook = origMetaSync }()
		metaSyncCount := 0
		freezerMetaSyncHook = func(file *os.File) error {
			metaSyncCount++
			return file.Sync()
		}
		shiftedTables := 0
		freezerBatchIndexWrite = func(file *os.File, buf []byte) (int, error) {
			for _, tbl := range f.tables {
				if tbl.index == file {
					tbl.lastSync = time.Now().Add(-60 * time.Second)
					shiftedTables++
					break
				}
			}
			return origIdxWrite(file, buf)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < freezerTableFlushThreshold+1; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ModifyAncients(513 rows): %v", err)
		}
		if shiftedTables != 3 {
			t.Fatalf("expected freezerBatchIndexWrite hook to fire for all 3 tables, got %d", shiftedTables)
		}
		if metaSyncCount != 0 {
			t.Fatalf("mid-write 30s crossing triggered %d unguarded table Syncs, want 0", metaSyncCount)
		}
		for name, tbl := range f.tables {
			if got := tbl.metadata.flushOffset; got != beforeOffsets[name] {
				t.Fatalf("table %s flushOffset=%d after mid-write 30s crossing, want unchanged %d", name, got, beforeOffsets[name])
			}
		}

		// 2. Positive control: when lastSync is ALREADY >30s ago before commit,
		// beforeEagerCommit writes batch-pending.json BEFORE Sync(), and commit
		// advances flushOffset and clears the marker.
		freezerBatchIndexWrite = origIdxWrite
		for _, tbl := range f.tables {
			tbl.lastSync = time.Now().Add(-60 * time.Second)
		}
		markerSeenBeforeSync := false
		freezerMetaSyncHook = func(file *os.File) error {
			if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); statErr == nil {
				markerSeenBeforeSync = true
			}
			return file.Sync()
		}
		start := uint64(freezerTableFlushThreshold + 1)
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := start; n < start+freezerTableFlushThreshold+1; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("ModifyAncients(second 513 rows): %v", err)
		}
		if !markerSeenBeforeSync {
			t.Fatal("expected batch-pending.json on disk before periodic Sync()")
		}
		if _, statErr := os.Stat(filepath.Join(dir, batchPendingFilename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected batch-pending.json removed after periodic Sync batch: %v", statErr)
		}
	})

	t.Run("concurrentReadersNeverObserveUncommittedEagerPrefix", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, uncompressedTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()

		abortErr := errors.New("intentional abort after eager prefix visibility check")
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			// Append 5 rows (128B shard, 32B payloads -> rows 0..3 eagerly committed
			// into every table so table.items == 4 while committed f.head == 0!).
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, payload('B', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, payload('T', n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, payload('S', n)); err != nil {
					return err
				}
			}
			for name, tbl := range f.tables {
				if got := tbl.items.Load(); got != 4 {
					return fmt.Errorf("table %s expected eager items=4, got %d", name, got)
				}
			}

			// Concurrent reader goroutine MUST NOT observe ANY uncommitted row [0, 4).
			errCh := make(chan error, 1)
			go func() {
				if head, err := f.Ancients(); err != nil || head != 0 {
					errCh <- fmt.Errorf("concurrent Ancients()=%d err=%v, want 0/nil", head, err)
					return
				}
				if cnt, err := f.AncientCount("bodies"); err != nil || cnt != 0 {
					errCh <- fmt.Errorf("concurrent AncientCount(bodies)=%d err=%v, want 0/nil", cnt, err)
					return
				}
				if has, err := f.HasAncient("bodies", 0); err != nil || has {
					errCh <- fmt.Errorf("concurrent HasAncient(bodies, 0)=%v err=%v, want false/nil", has, err)
					return
				}
				if _, err := f.Ancient("bodies", 0); !errors.Is(err, errOutOfBounds) {
					errCh <- fmt.Errorf("concurrent Ancient(bodies, 0) err=%v, want errOutOfBounds", err)
					return
				}
				if _, err := f.AncientNoCopy("bodies", 0); !errors.Is(err, errOutOfBounds) {
					errCh <- fmt.Errorf("concurrent AncientNoCopy(bodies, 0) err=%v, want errOutOfBounds", err)
					return
				}
				if _, err := f.AncientRange("bodies", 0, 4, 0); !errors.Is(err, errOutOfBounds) {
					errCh <- fmt.Errorf("concurrent AncientRange(bodies, 0, 4) err=%v, want errOutOfBounds", err)
					return
				}
				errCh <- nil
			}()
			if readerErr := <-errCh; readerErr != nil {
				return readerErr
			}
			return abortErr
		})
		if !errors.Is(err, abortErr) {
			t.Fatalf("ModifyAncients err=%v, want %v", err, abortErr)
		}
		if head, err := f.Ancients(); err != nil || head != 0 {
			t.Fatalf("post-abort Ancients()=%d err=%v, want 0/nil", head, err)
		}
	})
}

func TestValidatePersistedV1TablesProtectsSuffixAndCompression(t *testing.T) {
	twoTables := map[string]TableConfig{
		"bodies":      {NoSnappy: false, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	distinctRoot := func(n uint64) []byte {
		var r [32]byte
		binary.BigEndian.PutUint64(r[:8], n)
		binary.BigEndian.PutUint64(r[24:], ^n)
		return r[:]
	}

	t.Run("fullyExpiredV2WithLiveV1SuffixProtectsAgainstExtraAndMissingTables", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("NewFreezer(2 tables): %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 32; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed 32 rows: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 [0,16): %v", err)
		}
		if _, newTail, _, err := f.ExpireV2Tail(16); err != nil || newTail != 16 {
			_ = f.Close()
			t.Fatalf("ExpireV2Tail(16)=%d err=%v, want 16/nil", newTail, err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		// 1. Reopen writable with extra tx_infos table when V2 is fully expired
		// (16/16) and V1 holds live suffix [16,32): MUST fail BEFORE creating
		// tx_infos.cidx or truncating [16,32)!
		if bad, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("expected NewFreezer(3 tables) to reject missing tx_infos on live V1 suffix")
		}
		if _, statErr := os.Stat(filepath.Join(dir, "tx_infos.cidx")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rejected extra-table open created tx_infos.cidx: %v", statErr)
		}

		// 2. Reopen omitting state_roots (both writable & readonly): MUST fail!
		oneTable := map[string]TableConfig{
			"bodies": {NoSnappy: false, Prunable: true},
		}
		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 2049, oneTable); err == nil {
				_ = bad.Close()
				t.Fatalf("expected NewFreezer(readonly=%v, 1 table) to reject omitted live V1 state_roots", ro)
			}
		}

		// 3. Reopen original 2-table config: entire V1 suffix [16,32) MUST be intact!
		re, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("reopen original 2 tables: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 32 {
			t.Fatalf("reopened head=%d err=%v, want 32/nil", head, err)
		}
		for n := uint64(16); n < 32; n++ {
			gotBody, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(gotBody, auditBodyPayload(n)) {
				t.Fatalf("bodies[%d] err=%v match=%v", n, err, bytes.Equal(gotBody, auditBodyPayload(n)))
			}
			gotRoot, err := re.Ancient("state_roots", n)
			if err != nil || !bytes.Equal(gotRoot, distinctRoot(n)) {
				t.Fatalf("state_roots[%d] err=%v match=%v", n, err, bytes.Equal(gotRoot, distinctRoot(n)))
			}
		}
	})

	t.Run("compressionMismatchRejectedNonDestructively", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed [0,8): %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		flippedBodies := map[string]TableConfig{
			"bodies":      {NoSnappy: true, Prunable: true}, // persisted .cidx
			"state_roots": {NoSnappy: true, Prunable: true},
		}
		flippedRoots := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: false, Prunable: true}, // persisted .ridx
		}
		for _, cfg := range []map[string]TableConfig{flippedBodies, flippedRoots} {
			for _, ro := range []bool{false, true} {
				if bad, err := NewFreezer(dir, "", ro, 2049, cfg); err == nil || !strings.Contains(err.Error(), "compression mismatch") {
					if bad != nil {
						_ = bad.Close()
					}
					t.Fatalf("compression mismatch (readonly=%v) err=%v, want compression mismatch", ro, err)
				}
			}
		}
		// Must NOT have created opposite index files.
		if _, err := os.Stat(filepath.Join(dir, "bodies.ridx")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("compression mismatch created bodies.ridx: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, "state_roots.cidx")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("compression mismatch created state_roots.cidx: %v", err)
		}

		re, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("reopen original config after compression rejection: %v", err)
		}
		defer re.Close()
		for n := uint64(0); n < 8; n++ {
			gotBody, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(gotBody, auditBodyPayload(n)) {
				t.Fatalf("bodies[%d] err=%v match=%v", n, err, bytes.Equal(gotBody, auditBodyPayload(n)))
			}
		}
	})
}

func TestNonDirectMigrateV2SyncsV1FlushOffsetBeforeManifestPublish(t *testing.T) {
	copyDirExcludingFlock := func(t *testing.T, src, dst string) {
		t.Helper()
		if err := filepath.WalkDir(src, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(src, path)
			if err != nil {
				return err
			}
			if rel == "." {
				return nil
			}
			if rel == "FLOCK" {
				return nil
			}
			target := filepath.Join(dst, rel)
			if d.IsDir() {
				return os.MkdirAll(target, 0755)
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			return os.WriteFile(target, data, 0644)
		}); err != nil {
			t.Fatalf("copyDirExcludingFlock: %v", err)
		}
	}

	for _, keepV1 := range []bool{false, true} {
		t.Run(fmt.Sprintf("keepV1=%v", keepV1), func(t *testing.T) {
			dir := t.TempDir()
			// Use a 1 MiB shard limit so appending [8,16) never triggers shard
			// rollover and persisted flushOffset genuinely stays at 54B (9*6)
			// until MigrateV2's own V1 durability barrier runs!
			f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			defer f.Close()

			// Sync rows [0,8) so persisted flushOffset=54 (9*6), then append [8,16)
			// WITHOUT calling f.Sync() so persisted flushOffset stays 54!
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 8; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
						return err
					}
					var r [32]byte
					binary.BigEndian.PutUint64(r[:8], n)
					if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("append [0,8): %v", err)
			}
			if err := f.Sync(); err != nil {
				t.Fatalf("Sync [0,8): %v", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(8); n < 16; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
						return err
					}
					var r [32]byte
					binary.BigEndian.PutUint64(r[:8], n)
					if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("append unsynced [8,16): %v", err)
			}
			// Explicitly assert every table's persisted .meta flushOffset is STILL
			// exactly 54B (9*6) before invoking MigrateV2!
			preMigrationFlushOffset := int64(9 * indexEntrySize)
			for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
				mf, openErr := os.Open(filepath.Join(dir, kind+".meta"))
				if openErr != nil {
					t.Fatalf("open %s.meta before MigrateV2: %v", kind, openErr)
				}
				meta := decodeV2(mf)
				_ = mf.Close()
				if meta == nil || meta.flushOffset != preMigrationFlushOffset {
					t.Fatalf("precondition failed: table %s persisted flushOffset=%+v before MigrateV2, want %d", kind, meta, preMigrationFlushOffset)
				}
			}

			origReconcile := v2ReconcileSyncDir
			origAtomic := atomicRenameSyncDir
			defer func() {
				v2ReconcileSyncDir = origReconcile
				atomicRenameSyncDir = origAtomic
			}()

			v2Base := filepath.Clean(filepath.Join(dir, "v2"))
			manifestsDir := filepath.Clean(filepath.Join(v2Base, "manifests"))
			manifestPath := filepath.Join(manifestsDir, v2ManifestName(0, 16))
			checkedPreManifest := false
			crashCopyDir := t.TempDir()
			capturedCrashCopy := false
			wantFlushOffset := int64(17 * indexEntrySize) // header + 16 items

			v2ReconcileSyncDir = func(name string) error {
				if !checkedPreManifest && filepath.Clean(name) == v2Base {
					checkedPreManifest = true
					for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
						mf, openErr := os.Open(filepath.Join(dir, kind+".meta"))
						if openErr != nil {
							return fmt.Errorf("open %s.meta before manifest publish: %w", kind, openErr)
						}
						meta := decodeV2(mf)
						_ = mf.Close()
						if meta == nil || meta.flushOffset < wantFlushOffset {
							return fmt.Errorf("table %s flushOffset=%v before V2 manifest publish, want >= %d", kind, meta, wantFlushOffset)
						}
					}
				}
				return origReconcile(name)
			}
			atomicRenameSyncDir = func(name string) error {
				err := origAtomic(name)
				if err == nil && !capturedCrashCopy && filepath.Clean(name) == manifestsDir {
					if _, statErr := os.Stat(manifestPath); statErr == nil {
						capturedCrashCopy = true
						copyDirExcludingFlock(t, dir, crashCopyDir)
					}
				}
				return err
			}

			if _, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 16,
				FrameBlocks:   8,
				Online:        true,
				KeepV1:        keepV1,
			}); err != nil {
				t.Fatalf("MigrateV2(keepV1=%v): %v", keepV1, err)
			}
			if !checkedPreManifest || !capturedCrashCopy {
				t.Fatalf("hooks did not fire: preManifest=%v crashCopy=%v", checkedPreManifest, capturedCrashCopy)
			}

			// Reopening the crash-style copy (captured right after manifest rename,
			// before f.Close() or V1 tail reclamation) MUST succeed cleanly!
			crashedReopen, err := NewFreezer(crashCopyDir, "", false, 2049, auditTableConfigs())
			if err != nil {
				t.Fatalf("reopen crash-copy after V2 manifest publish (keepV1=%v): %v", keepV1, err)
			}
			defer crashedReopen.Close()
			if head, err := crashedReopen.Ancients(); err != nil || head != 16 {
				t.Fatalf("crash-copy Ancients()=%d err=%v, want 16/nil", head, err)
			}
			for n := uint64(0); n < 16; n++ {
				got, err := crashedReopen.Ancient("bodies", n)
				if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
					t.Fatalf("crash-copy bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
				}
			}
		})
	}
}

func TestTruncateTailRejectsExceedingV2CoverageWithoutCorruptingStore(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 128)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 64,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2 [0,64): %v", err)
	}

	genBefore := f.mutationGeneration.Load()
	if _, err := f.TruncateTail(80); err == nil || !strings.Contains(err.Error(), "exceeds immutable V2 coverage") {
		_ = f.Close()
		t.Fatalf("TruncateTail(80) err=%v, want exceeds immutable V2 coverage", err)
	}
	if gotGen := f.mutationGeneration.Load(); gotGen != genBefore {
		_ = f.Close()
		t.Fatalf("rejected TruncateTail(80) bumped mutationGeneration from %d to %d", genBefore, gotGen)
	}
	if err := f.checkRecoveryErr(); err != nil {
		_ = f.Close()
		t.Fatalf("rejected TruncateTail(80) latched recoveryErr: %v", err)
	}
	if tail, err := f.Tail(); err != nil || tail != 0 {
		_ = f.Close()
		t.Fatalf("Tail()=%d err=%v, want 0/nil", tail, err)
	}
	if v1Tail := f.V1Tail(); v1Tail != 0 {
		_ = f.Close()
		t.Fatalf("V1Tail()=%d after rejected TruncateTail(80), want 0", v1Tail)
	}
	for name, tbl := range f.tables {
		if hidden := tbl.itemHidden.Load(); hidden != 0 {
			_ = f.Close()
			t.Fatalf("table %s itemHidden=%d after rejected TruncateTail(80), want 0", name, hidden)
		}
	}
	// TruncateTail(64) (within V2 coverage) succeeds cleanly and reopens cleanly!
	if _, err := f.TruncateTail(64); err != nil {
		_ = f.Close()
		t.Fatalf("TruncateTail(64): %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen after TruncateTail(80) reject + TruncateTail(64): %v", err)
	}
	defer re.Close()
	if head, err := re.Ancients(); err != nil || head != 128 {
		t.Fatalf("reopened head=%d err=%v, want 128/nil", head, err)
	}
	for _, idx := range []uint64{0, 63, 64, 127} {
		got, err := re.Ancient("bodies", idx)
		if err != nil || !bytes.Equal(got, auditBodyPayload(idx)) {
			t.Fatalf("reopened bodies[%d] err=%v match=%v", idx, err, bytes.Equal(got, auditBodyPayload(idx)))
		}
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
		auditSeedFreezerV1(t, f, 32)
		tablesArg := []string{"bodies", "tx_infos", "state_roots"}
		mutated := false
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        tablesArg,
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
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

func TestV2ExpiryPreUnlinkPendingAndTwoPhaseSegmentBeforeManifestSync(t *testing.T) {
	t.Run("startupPreUnlinkFailureSetsPendingAndRetries", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2: %v", err)
		}
		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		if err := writeV2TailState(v2Base, v2TailState{
			Version: v2TailVersion,
			Tail:    16,
			Head:    32,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("writeV2TailState: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()

		// Fail v2Base sync on startup cleanup (AFTER startup syncPublishedV2Dirs
		// completes and BEFORE any expired segment or manifest is unlinked!).
		// syncPublishedV2Dirs syncs v2Base once; fail on call #2 (cleanupExpiredV2FilesWithPending).
		preUnlinkFail := errors.New("injected pre-unlink v2Base sync failure")
		v2BaseCalls := 0
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == v2Base {
				v2BaseCalls++
				if v2BaseCalls >= 2 {
					return preUnlinkFail
				}
			}
			return origReconcile(name)
		}
		re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("writable NewFreezer with pre-unlink cleanup failure: %v", err)
		}
		defer re.Close()
		if !re.HasPendingV2ExpiryCleanup() {
			t.Fatal("expected HasPendingV2ExpiryCleanup=true after pre-unlink startup failure")
		}
		if len(re.v2ExpiredSyncDirs) != 0 {
			t.Fatalf("expected 0 touched dirs on pre-unlink failure, got %v", re.v2ExpiredSyncDirs)
		}
		// Retry while fault active MUST fail closed!
		if _, _, _, err := re.ExpireV2Tail(16); !errors.Is(err, preUnlinkFail) {
			t.Fatalf("ExpireV2Tail(16) while pre-unlink fault active err=%v, want %v", err, preUnlinkFail)
		}
		// Clear fault: retry cleans up expired segment + manifest and clears pending flag.
		v2ReconcileSyncDir = origReconcile
		if _, _, _, err := re.ExpireV2Tail(16); err != nil {
			t.Fatalf("clean retry ExpireV2Tail(16): %v", err)
		}
		if re.HasPendingV2ExpiryCleanup() {
			t.Fatal("expected HasPendingV2ExpiryCleanup=false after clean retry")
		}
		if _, statErr := os.Stat(filepath.Join(v2Base, "manifests", v2ManifestName(0, 16))); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expired manifest survived clean retry: %v", statErr)
		}
	})

	t.Run("twoPhaseSyncsAllSegmentDirsBeforeManifestUnlinkAndSync", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("MigrateV2: %v", err)
		}

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()

		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		manifestsDir := filepath.Clean(filepath.Join(v2Base, "manifests"))
		rootsDir := filepath.Clean(filepath.Join(v2Base, "state_roots"))
		expiredManifest := filepath.Join(manifestsDir, v2ManifestName(0, 16))
		segDirFail := errors.New("injected v2/state_roots post-unlink dir sync failure")

		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == rootsDir {
				return segDirFail
			}
			return origReconcile(name)
		}
		if _, newTail, _, err := f.ExpireV2Tail(16); !errors.Is(err, segDirFail) || newTail != 16 {
			t.Fatalf("ExpireV2Tail(16) with segment dir sync fail = (%d, %v), want (16, %v)", newTail, err, segDirFail)
		}
		// Crucial P2-4 invariant: expired manifest MUST STILL EXIST on disk because
		// Phase 1 segment dir syncs have not all completed yet!
		if _, statErr := os.Stat(expiredManifest); statErr != nil {
			t.Fatalf("expired manifest unlinked before segment dir sync completed: %v", statErr)
		}
		if !f.HasPendingV2ExpiryCleanup() {
			t.Fatal("expected HasPendingV2ExpiryCleanup=true after segment dir sync failure")
		}

		// Clear fault and record exact sync order on retry: ALL 3 segment dirs must
		// sync strictly BEFORE v2/manifests is synced (and every expired segment
		// file must already be absent BEFORE expiredManifest is unlinked).
		bodiesDir := filepath.Clean(filepath.Join(v2Base, "bodies"))
		txInfosDir := filepath.Clean(filepath.Join(v2Base, "tx_infos"))
		expectedSegDirs := map[string]int{bodiesDir: -1, rootsDir: -1, txInfosDir: -1}
		expiredSegFiles := []string{
			filepath.Join(bodiesDir, v2SegmentName(0, 16)),
			filepath.Join(rootsDir, v2SegmentName(0, 16)),
			filepath.Join(txInfosDir, v2SegmentName(0, 16)),
		}
		var syncOrder []string
		manifestExistedDuringSegSync := true
		segFilesGoneBeforeSegSync := true
		v2ReconcileSyncDir = func(name string) error {
			clean := filepath.Clean(name)
			idx := len(syncOrder)
			syncOrder = append(syncOrder, clean)
			if _, isSeg := expectedSegDirs[clean]; isSeg {
				expectedSegDirs[clean] = idx
				if _, statErr := os.Stat(expiredManifest); statErr != nil {
					manifestExistedDuringSegSync = false
				}
				for _, sf := range expiredSegFiles {
					if _, statErr := os.Stat(sf); !errors.Is(statErr, os.ErrNotExist) {
						segFilesGoneBeforeSegSync = false
					}
				}
			}
			return origReconcile(name)
		}
		if _, _, _, err := f.ExpireV2Tail(16); err != nil {
			t.Fatalf("clean retry ExpireV2Tail(16): %v", err)
		}
		if !manifestExistedDuringSegSync {
			t.Fatal("expired manifest was removed BEFORE segment directory syncs finished")
		}
		if !segFilesGoneBeforeSegSync {
			t.Fatal("expired segment files still existed when segment directory syncs ran")
		}
		manifestsIdx := -1
		for i, d := range syncOrder {
			if d == manifestsDir {
				manifestsIdx = i
			}
		}
		if manifestsIdx < 0 {
			t.Fatalf("manifests dir never synced, got order=%v", syncOrder)
		}
		for segDir, segIdx := range expectedSegDirs {
			if segIdx < 0 || manifestsIdx <= segIdx {
				t.Fatalf("expected segment dir %s synced before manifestsDir (%d), got segIdx=%d order=%v",
					segDir, manifestsIdx, segIdx, syncOrder)
			}
		}
		if _, statErr := os.Stat(expiredManifest); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expired manifest still exists after clean retry: %v", statErr)
		}
		if f.HasPendingV2ExpiryCleanup() {
			t.Fatal("expected HasPendingV2ExpiryCleanup=false after clean retry")
		}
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

func TestRound17_StaleEmptyV1TableFamilyRejectedNonDestructively(t *testing.T) {
	twoTables := map[string]TableConfig{
		"bodies":      {NoSnappy: false, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	distinctRoot := func(n uint64) []byte {
		var r [32]byte
		binary.BigEndian.PutUint64(r[:8], n)
		binary.BigEndian.PutUint64(r[24:], ^n)
		return r[:]
	}

	t.Run("pureV1StaleEmptyThirdTable", func(t *testing.T) {
		// Exact P1-1 counterexample:
		// 1. Open fresh 3-table freezer & close empty (creates tx_infos.cidx 6B).
		// 2. Reopen with 2 tables, append 32 rows, Sync & Close.
		// 3. Reopen writable/readonly with all 3 tables -> MUST reject non-destructively!
		dir := t.TempDir()
		f3, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer(3 tables empty): %v", err)
		}
		if err := f3.Close(); err != nil {
			t.Fatalf("Close(3 tables empty): %v", err)
		}
		f2, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("NewFreezer(2 tables): %v", err)
		}
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 32; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("append 32 rows (2 tables): %v", err)
		}
		if err := f2.Sync(); err != nil {
			_ = f2.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f2.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 2049, auditTableConfigs()); err == nil || !strings.Contains(err.Error(), "table family") {
				if bad != nil {
					_ = bad.Close()
				}
				t.Fatalf("NewFreezer(3 tables, readonly=%v) err=%v, want table family mismatch", ro, err)
			}
		}
		// Original 2-table store MUST retain all 32 synchronized rows intact!
		re, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("reopen 2 tables: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 32 {
			t.Fatalf("reopened head=%d err=%v, want 32/nil", head, err)
		}
		for n := uint64(0); n < 32; n++ {
			got, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				t.Fatalf("bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
			}
		}
	})

	t.Run("fullyExpiredV2WithStaleEmptyThirdTable", func(t *testing.T) {
		dir := t.TempDir()
		f3, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer(3 tables empty): %v", err)
		}
		if err := f3.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		f2, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("NewFreezer(2 tables): %v", err)
		}
		if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 32; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("state_roots", n, distinctRoot(n)); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("append 32 rows: %v", err)
		}
		if err := f2.Sync(); err != nil {
			_ = f2.Close()
			t.Fatalf("Sync: %v", err)
		}
		if _, err := f2.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f2.Close()
			t.Fatalf("MigrateV2 [0,16): %v", err)
		}
		if _, newTail, _, err := f2.ExpireV2Tail(16); err != nil || newTail != 16 {
			_ = f2.Close()
			t.Fatalf("ExpireV2Tail(16)=%d err=%v, want 16/nil", newTail, err)
		}
		if err := f2.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		if bad, err := NewFreezer(dir, "", false, 2049, auditTableConfigs()); err == nil || !strings.Contains(err.Error(), "table family") {
			if bad != nil {
				_ = bad.Close()
			}
			t.Fatalf("NewFreezer(3 tables over expired V2 + V1 suffix) err=%v, want table family mismatch", err)
		}
		re, err := NewFreezer(dir, "", false, 2049, twoTables)
		if err != nil {
			t.Fatalf("reopen 2 tables: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 32 {
			t.Fatalf("reopened head=%d err=%v, want 32/nil", head, err)
		}
		for n := uint64(16); n < 32; n++ {
			got, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
				t.Fatalf("bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
			}
		}
	})
}

func TestRound17_ShortV1IndexAndEmptyMetaRejectedWithoutUnderflow(t *testing.T) {
	rawTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	seedRaw := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, rawTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatalf("seed 8 rows: %v", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("Sync: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return dir
	}

	t.Run("zeroByteIndexWithSurvivingMetaAndData", func(t *testing.T) {
		dir := seedRaw(t)
		if err := os.Truncate(filepath.Join(dir, "bodies.ridx"), 0); err != nil {
			t.Fatal(err)
		}
		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 2049, rawTables); err == nil {
				_ = bad.Close()
				t.Fatalf("zero-byte bodies.ridx (readonly=%v) unexpectedly opened", ro)
			}
		}
		// Direct newTable must also reject without overwriting metadata!
		if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 2049, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
			_ = tab.Close()
			t.Fatal("newTable accepted zero-byte index with surviving metadata")
		}
		// Sibling state_roots.ridx must remain completely untouched (9*6 = 54B).
		st, err := os.Stat(filepath.Join(dir, "state_roots.ridx"))
		if err != nil || st.Size() != int64(9*indexEntrySize) {
			t.Fatalf("state_roots.ridx mutated by failed open: stat=%v err=%v", st, err)
		}
	})

	t.Run("shortOneToFiveByteIndexNeverUnderflows", func(t *testing.T) {
		for shortLen := int64(1); shortLen < indexEntrySize; shortLen++ {
			dir := seedRaw(t)
			if err := os.Truncate(filepath.Join(dir, "bodies.ridx"), shortLen); err != nil {
				t.Fatal(err)
			}
			for _, ro := range []bool{false, true} {
				if bad, err := NewFreezer(dir, "", ro, 2049, rawTables); err == nil {
					_ = bad.Close()
					t.Fatalf("%d-byte bodies.ridx (readonly=%v) unexpectedly opened", shortLen, ro)
				}
			}
			if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 2049, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
				_ = tab.Close()
				t.Fatalf("newTable accepted %d-byte truncated index", shortLen)
			}
		}
	})

	t.Run("emptyMetaWithNonEmptyIndexNeverUnderflows", func(t *testing.T) {
		dir := seedRaw(t)
		if err := os.Truncate(filepath.Join(dir, "bodies.meta"), 0); err != nil {
			t.Fatal(err)
		}
		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 2049, rawTables); err == nil {
				_ = bad.Close()
				t.Fatalf("0-byte bodies.meta with non-empty index (readonly=%v) unexpectedly opened", ro)
			}
		}
		if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 2049, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
			_ = tab.Close()
			t.Fatal("newTable accepted 0-byte meta over non-empty index")
		}
	})
}

func TestRound17_DirectRecoveryRejectedOverLiveV1Suffix(t *testing.T) {
	// Exact P1-3 counterexample: V1 [0,32) synced -> non-direct online MigrateV2
	// [0,16) fails in BeforeTransactionIndexPublish -> direct MigrateV2(16, 16)
	// MUST be rejected BEFORE recoverPublishedDirectV2 can lower f.head to 16!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 32)

	txEntries := func(n uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		h[0] = 0x33
		binary.BigEndian.PutUint64(h[24:], n)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
		}}, nil
	}
	txFail := errors.New("injected BeforeTransactionIndexPublish failure")
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
		KeepV1:                  true,
		TransactionIndexEntries: txEntries,
		BeforeTransactionIndexPublish: func() error {
			return txFail
		},
	}); !errors.Is(err, txFail) {
		t.Fatalf("non-direct MigrateV2 err=%v, want %v", err, txFail)
	}

	directSrc := func(kind string, n uint64) ([]byte, error) {
		return auditBodyPayload(n), nil
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		SourceHead:    16,
		Source:        directSrc,
	}); err == nil || !strings.Contains(err.Error(), "fully reclaimed V1 suffix") {
		t.Fatalf("direct MigrateV2 over live V1 [0,32) err=%v, want fully reclaimed V1 suffix", err)
	}
	// Logical head MUST still be 32 (never lowered to 16), and a failed
	// ModifyAncients callback MUST preserve all 32 rows intact!
	if head, err := f.Ancients(); err != nil || head != 32 {
		t.Fatalf("Ancients()=%d err=%v, want 32/nil", head, err)
	}
	cbErr := errors.New("intentional callback abort")
	if _, err := f.ModifyAncients(func(AncientWriteOp) error { return cbErr }); !errors.Is(err, cbErr) {
		t.Fatalf("ModifyAncients abort err=%v, want %v", err, cbErr)
	}
	for n := uint64(0); n < 32; n++ {
		got, err := f.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("bodies[%d] after rejected direct recovery: err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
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

func TestRound17_TruncateTailRejectsUninstalledOrUnsyncedDiskAheadV2(t *testing.T) {
	// Exact P1-5 counterexample: V1 [0,32), migrate [0,16) cleanly, then begin
	// migrating [16,32) and fail atomicRenameSyncDir(v2/manifests) AFTER manifest
	// rename. TruncateTail(32) MUST NOT use unsynced disk coverage 32 to hide V1 [16,32)!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		t.Fatalf("MigrateV2 [0,16): %v", err)
	}

	origAtomic := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomic }()
	manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
	manifest2 := filepath.Join(manifestsDir, v2ManifestName(16, 16))
	dirSyncFail := errors.New("injected second manifest dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			if _, statErr := os.Stat(manifest2); statErr == nil {
				return dirSyncFail
			}
		}
		return origAtomic(name)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        true,
	}); !errors.Is(err, dirSyncFail) {
		t.Fatalf("MigrateV2 [16,32) err=%v, want %v", err, dirSyncFail)
	}
	atomicRenameSyncDir = origAtomic

	if f.V2Coverage() != 16 {
		t.Fatalf("installed V2Coverage=%d, want 16", f.V2Coverage())
	}
	genBefore := f.mutationGeneration.Load()
	if _, err := f.TruncateTail(32); err == nil || !strings.Contains(err.Error(), "exceeds installed V2 coverage") {
		t.Fatalf("TruncateTail(32) over un-installed manifest [16,32) err=%v, want exceeds installed V2 coverage", err)
	}
	if f.mutationGeneration.Load() != genBefore || f.V1Tail() != 0 {
		t.Fatalf("rejected TruncateTail(32) mutated store: gen %d->%d v1Tail=%d",
			genBefore, f.mutationGeneration.Load(), f.V1Tail())
	}
	for name, tbl := range f.tables {
		if hidden := tbl.itemHidden.Load(); hidden != 0 {
			t.Fatalf("rejected TruncateTail(32) advanced table %s itemHidden=%d, want 0", name, hidden)
		}
	}
	// Live reads across [16,32) MUST still succeed without any read gap!
	for n := uint64(16); n < 32; n++ {
		got, err := f.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("live bodies[%d] after rejected TruncateTail(32): err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
	}
}

func TestRound17_PoisonedCloseSkipsDoSyncAndPreventsFailedBatchCommit(t *testing.T) {
	singleTable := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}

	t.Run("shardRollover2MiBPreUnlinkFailureAndFailedRollbackRollsBackToZero", func(t *testing.T) {
		// Exact P1-3 counterexample: 2 MiB shard limit with 5 x 512 KiB rows.
		// Row 4 triggers rollover (advanceHead syncs rows 0..3 -> flushOffset=30B).
		// Failing pre-unlink Sync + failing rollback + failing replacement marker
		// MUST still leave the original durable batch-pending.json intact on disk
		// so poisoned Close + reopen rolls back cleanly to 0 (NEVER partial 4)!
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		markerPath := filepath.Join(dir, batchPendingFilename)
		sawMarker := false
		preUnlinkErr := errors.New("injected 2MiB rollover pre-unlink + rollback dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				if _, statErr := os.Stat(markerPath); statErr == nil {
					if !sawMarker {
						sawMarker = true
						return origSync(name)
					}
					// Allow advanceHead's shardDirSync during fn, then fail once
					// tailDirSyncPending is armed right before returning from fn!
					if f.tables["bodies"].tailDirSyncPending {
						return preUnlinkErr
					}
				}
			}
			return origSync(name)
		}
		bigBody := bytes.Repeat([]byte{0x5A}, 512*1024)
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
			}
			// Verify shard rollover genuinely advanced flushOffset to 30B (rows 0..3)!
			if got := f.tables["bodies"].metadata.flushOffset; got != 5*indexEntrySize {
				return fmt.Errorf("expected 2MiB rollover flushOffset=%d, got %d", 5*indexEntrySize, got)
			}
			f.tables["bodies"].tailDirSyncPending = true
			f.testBeforePendingBatchMarkerSave = func() error {
				return errors.New("injected pre-rename marker restore failure")
			}
			return nil
		})
		atomicRenameSyncDir = origSync
		f.testBeforePendingBatchMarkerSave = nil
		if !errors.Is(err, preUnlinkErr) {
			_ = f.Close()
			t.Fatalf("ModifyAncients err=%v, want %v", err, preUnlinkErr)
		}
		// Original durable marker MUST still exist on disk (never unlinked).
		if _, statErr := os.Stat(markerPath); statErr != nil {
			_ = f.Close()
			t.Fatalf("expected original batch-pending.json intact on disk: %v", statErr)
		}
		// Poisoned Close MUST return recoveryErr AND skip doSync (flushOffset stays 30B, not 36B).
		if closeErr := f.Close(); !errors.Is(closeErr, preUnlinkErr) {
			t.Fatalf("poisoned Close err=%v, want %v", closeErr, preUnlinkErr)
		}
		mf, openErr := os.Open(filepath.Join(dir, "bodies.meta"))
		if openErr != nil {
			t.Fatal(openErr)
		}
		meta := decodeV2(mf)
		_ = mf.Close()
		if meta == nil || meta.flushOffset != 5*indexEntrySize {
			t.Fatalf("poisoned Close changed bodies.meta flushOffset to %+v, want %d", meta, 5*indexEntrySize)
		}
		re, err := NewFreezer(dir, "", false, 2*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("reopen after 2MiB rollover failure: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 0 {
			t.Fatalf("failed 2MiB rollover batch became partial history: head=%d err=%v, want 0/nil", head, err)
		}
	})

	t.Run("shardRollover2MiBPostUnlinkDirSyncFailureRecoversAtomicCompleteBatch", func(t *testing.T) {
		// Exact P1-3 second half: 2 MiB shard rollover with 5 x 512 KiB rows.
		// Pre-unlink 2PC Sync advances flushOffset from 30B to complete 36B BEFORE
		// os.Remove(batch-pending.json). When post-unlink dir sync fails, live
		// instance fails closed without rolling back, and reopen recovers COMPLETE
		// atomic 5 rows (NEVER partial 4!).
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()

		markerPath := filepath.Join(dir, batchPendingFilename)
		sawMarker := false
		postUnlinkErr := errors.New("injected 2MiB rollover post-unlink dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				if _, statErr := os.Stat(markerPath); statErr == nil {
					sawMarker = true
					return origSync(name)
				}
				if sawMarker {
					return postUnlinkErr
				}
			}
			return origSync(name)
		}
		bigBody := bytes.Repeat([]byte{0x6B}, 512*1024)
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 5; n++ {
				if err := op.AppendRaw("bodies", n, bigBody); err != nil {
					return err
				}
			}
			return nil
		})
		atomicRenameSyncDir = origSync
		if !errors.Is(err, postUnlinkErr) {
			_ = f.Close()
			t.Fatalf("ModifyAncients err=%v, want %v", err, postUnlinkErr)
		}
		if closeErr := f.Close(); !errors.Is(closeErr, postUnlinkErr) {
			t.Fatalf("poisoned Close err=%v, want %v", closeErr, postUnlinkErr)
		}
		mf, openErr := os.Open(filepath.Join(dir, "bodies.meta"))
		if openErr != nil {
			t.Fatal(openErr)
		}
		meta := decodeV2(mf)
		_ = mf.Close()
		if meta == nil || meta.flushOffset != 6*indexEntrySize {
			t.Fatalf("expected 2PC pre-unlink Sync flushOffset=%d, got %+v", 6*indexEntrySize, meta)
		}
		re, err := NewFreezer(dir, "", false, 2*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("reopen after 2MiB post-unlink failure: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 5 {
			t.Fatalf("reopened head=%d err=%v, want atomic complete 5/nil (never partial 4)", head, err)
		}
		for n := uint64(0); n < 5; n++ {
			got, err := re.Ancient("bodies", n)
			if err != nil || !bytes.Equal(got, bigBody) {
				t.Fatalf("reopened bodies[%d] err=%v match=%v", n, err, bytes.Equal(got, bigBody))
			}
		}
	})

	t.Run("nonEagerPartialIndexWriteAndFailedRestoreNeverCommittedOnClose", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 8*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		origIdxWrite := freezerBatchIndexWrite
		defer func() { freezerBatchIndexWrite = origIdxWrite }()

		partialErr := errors.New("injected partial index write failure")
		var (
			wroteBytes int
			writeErr   error
		)
		freezerBatchIndexWrite = func(file *os.File, buf []byte) (int, error) {
			// Write 1 complete 6-byte entry, verify the write succeeded, then fail!
			wroteBytes, writeErr = file.Write(buf[:indexEntrySize])
			roFD, roErr := os.Open(filepath.Join(dir, "bodies.ridx"))
			if roErr == nil {
				_ = file.Close()
				f.tables["bodies"].index = roFD
			}
			return wroteBytes, partialErr
		}
		_, err = f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 0, auditBodyPayload(0)); err != nil {
				return err
			}
			return op.AppendRaw("bodies", 1, auditBodyPayload(1))
		})
		freezerBatchIndexWrite = origIdxWrite
		if writeErr != nil || wroteBytes != indexEntrySize {
			_ = f.Close()
			t.Fatalf("partial index write precondition failed: n=%d err=%v, want %d/nil", wroteBytes, writeErr, indexEntrySize)
		}
		if !errors.Is(err, partialErr) {
			_ = f.Close()
			t.Fatalf("ModifyAncients err=%v, want %v", err, partialErr)
		}
		if st, sErr := os.Stat(filepath.Join(dir, "bodies.ridx")); sErr != nil || st.Size() != 2*indexEntrySize {
			_ = f.Close()
			t.Fatalf("expected 12-byte partial index on disk before Close: stat=%v err=%v", st, sErr)
		}
		if f.checkRecoveryErr() == nil {
			_ = f.Close()
			t.Fatal("expected failed restoreWritePositions to latch recoveryErr")
		}
		// Poisoned Close MUST NOT advance flushOffset to include the partial 6B entry!
		if closeErr := f.Close(); closeErr == nil {
			t.Fatal("expected poisoned Close to return recovery error")
		}
		re, err := NewFreezer(dir, "", false, 8*1024*1024, singleTable)
		if err != nil {
			t.Fatalf("reopen after partial non-eager index write: %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 0 {
			t.Fatalf("partial non-eager batch became committed history: head=%d err=%v, want 0/nil", head, err)
		}
	})
}

func TestRound17_ConcurrentTruncateHeadAndEagerReplacementIsolatesReaders(t *testing.T) {
	// Exact P2-1 deterministic counterexample:
	// Reader passes f.head=8 and pauses at testBeforeV1Retrieve.
	// Writer completes TruncateHead(0) + eager replacement ModifyAncients (items=4, head=0)
	// and pauses inside callback before aborting.
	// Reader resumes table.Retrieve(0): v1TruncateGen MUST catch replacement and
	// return errOutOfBounds (never returning the uncommitted replacement payload)!
	rawTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	payload := func(tag byte, n uint64) []byte {
		var b [32]byte
		b[0] = tag
		binary.BigEndian.PutUint64(b[1:9], n)
		return b[:]
	}

	for _, opKind := range []string{"Ancient", "AncientRange"} {
		t.Run(opKind, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 128, rawTables)
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			defer f.Close()

			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 8; n++ {
					if err := op.AppendRaw("bodies", n, payload('O', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, payload('O', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, payload('O', n)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed [0,8): %v", err)
			}

			readerPaused := make(chan struct{})
			releaseReader := make(chan struct{})
			var fired atomic.Bool
			f.testBeforeV1Retrieve = func() {
				if fired.CompareAndSwap(false, true) {
					close(readerPaused)
					<-releaseReader
				}
			}

			type readResult struct {
				data []byte
				err  error
			}
			readerDone := make(chan readResult, 1)
			go func() {
				if opKind == "Ancient" {
					d, err := f.Ancient("bodies", 0)
					readerDone <- readResult{data: d, err: err}
					return
				}
				items, err := f.AncientRange("bodies", 0, 2, 0)
				var first []byte
				if len(items) > 0 {
					first = items[0]
				}
				readerDone <- readResult{data: first, err: err}
			}()

			<-readerPaused

			// Writer truncates head to 0 and writes an eager uncommitted replacement batch!
			if _, err := f.TruncateHead(0); err != nil {
				close(releaseReader)
				t.Fatalf("TruncateHead(0): %v", err)
			}
			abortErr := errors.New("abort replacement batch")
			_, err = f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 5; n++ {
					if err := op.AppendRaw("bodies", n, payload('R', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, payload('R', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, payload('R', n)); err != nil {
						return err
					}
				}
				if got := f.tables["bodies"].items.Load(); got != 4 {
					return fmt.Errorf("expected eager replacement items=4, got %d", got)
				}
				// Release paused reader WHILE uncommitted replacement rows 0..3 are
				// physically in bodies.items (and f.head == 0)!
				close(releaseReader)
				res := <-readerDone
				if !errors.Is(res.err, errOutOfBounds) {
					return fmt.Errorf("reader observed uncommitted replacement payload (data=%x err=%v), want errOutOfBounds", res.data, res.err)
				}
				return abortErr
			})
			if !errors.Is(err, abortErr) {
				t.Fatalf("ModifyAncients replacement err=%v, want %v", err, abortErr)
			}
		})
	}

	// ABA case: writer truncates head to 0 AND commits a DIFFERENT 8-row
	// replacement batch restoring f.head == 8 BEFORE the paused reader resumes.
	// The post-read f.head check alone would pass, so ONLY v1TruncateGen catches
	// the ABA and forces a clean retry returning the consistent committed 'R' data.
	for _, opKind := range []string{"Ancient_ABA", "AncientRange_ABA"} {
		t.Run(opKind, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 128, rawTables)
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			defer f.Close()

			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 8; n++ {
					if err := op.AppendRaw("bodies", n, payload('O', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, payload('O', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, payload('O', n)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed [0,8): %v", err)
			}

			readerPaused := make(chan struct{})
			releaseReader := make(chan struct{})
			var hookCalls atomic.Int32
			f.testBeforeV1Retrieve = func() {
				if hookCalls.Add(1) == 1 {
					close(readerPaused)
					<-releaseReader
				}
			}

			type abaRes struct {
				items [][]byte
				err   error
			}
			done := make(chan abaRes, 1)
			go func() {
				if opKind == "Ancient_ABA" {
					d, err := f.Ancient("bodies", 0)
					done <- abaRes{items: [][]byte{d}, err: err}
					return
				}
				items, err := f.AncientRange("bodies", 0, 2, 0)
				done <- abaRes{items: items, err: err}
			}()

			<-readerPaused
			if _, err := f.TruncateHead(0); err != nil {
				close(releaseReader)
				t.Fatalf("TruncateHead(0): %v", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 8; n++ {
					if err := op.AppendRaw("bodies", n, payload('R', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("tx_infos", n, payload('R', n)); err != nil {
						return err
					}
					if err := op.AppendRaw("state_roots", n, payload('R', n)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				close(releaseReader)
				t.Fatalf("commit replacement [0,8): %v", err)
			}
			close(releaseReader)
			res := <-done
			if res.err != nil {
				t.Fatalf("ABA read err=%v", res.err)
			}
			// v1TruncateGen MUST have caused at least 2 hook entries (initial + retry)!
			if got := hookCalls.Load(); got < 2 {
				t.Fatalf("expected v1TruncateGen ABA retry (>=2 retrieve attempts), got %d", got)
			}
			wantCount := 1
			if opKind == "AncientRange_ABA" {
				wantCount = 2
			}
			if len(res.items) != wantCount {
				t.Fatalf("%s returned %d items, want %d", opKind, len(res.items), wantCount)
			}
			for i, got := range res.items {
				want := payload('R', uint64(i))
				if !bytes.Equal(got, want) {
					t.Fatalf("ABA item[%d]=%x, want committed replacement %x", i, got, want)
				}
			}
		})
	}
}

func TestRound17_ExpiredV2HistoryHiddenEvenWhenKeepV1RetainsCopies(t *testing.T) {
	// Exact P2-2 counterexample: V1 [0,32), MigrateV2 [0,16) with KeepV1=true,
	// ExpireV2Tail(16) -> all public readers MUST hide expired rows < 16!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		t.Fatalf("MigrateV2 [0,16) KeepV1=true: %v", err)
	}
	if _, newTail, _, err := f.ExpireV2Tail(16); err != nil || newTail != 16 {
		t.Fatalf("ExpireV2Tail(16)=%d err=%v, want 16/nil", newTail, err)
	}
	if f.V1Tail() != 0 {
		t.Fatalf("expected retained V1Tail=0, got %d", f.V1Tail())
	}
	for n := uint64(0); n < 16; n++ {
		if has, err := f.HasAncient("bodies", n); err != nil || has {
			t.Fatalf("HasAncient(bodies, %d)=%v err=%v, want false/nil", n, has, err)
		}
		if _, err := f.Ancient("bodies", n); !errors.Is(err, errOutOfBounds) {
			t.Fatalf("Ancient(bodies, %d) err=%v, want errOutOfBounds", n, err)
		}
		if _, err := f.AncientNoCopy("bodies", n); !errors.Is(err, errOutOfBounds) {
			t.Fatalf("AncientNoCopy(bodies, %d) err=%v, want errOutOfBounds", n, err)
		}
	}
	if _, err := f.AncientRange("bodies", 0, 4, 0); !errors.Is(err, errOutOfBounds) {
		t.Fatalf("AncientRange(bodies, 0, 4) err=%v, want errOutOfBounds", err)
	}
	// Unexpired suffix [16,32) MUST remain readable!
	for n := uint64(16); n < 32; n++ {
		if has, err := f.HasAncient("bodies", n); err != nil || !has {
			t.Fatalf("HasAncient(bodies, %d)=%v err=%v, want true/nil", n, has, err)
		}
		got, err := f.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("Ancient(bodies, %d) err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
	}
}

func TestRound17_V2ExpiryCleansSupersededRewrittenTxInfoFile(t *testing.T) {
	// Exact P2-4 counterexample: rewrite tx_infos [0,16) to -txidless.gtv2,
	// leave original .gtv2 on disk (interrupted unlink), reopen writable, and
	// ExpireV2Tail(16) -> BOTH files must be removed before manifest unlink!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2: %v", err)
	}
	origTxPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 16))
	origBytes, err := os.ReadFile(origTxPath)
	if err != nil {
		_ = f.Close()
		t.Fatalf("read original tx_infos segment: %v", err)
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		MaxSegments: 1,
		Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
			return append([]byte("compact:"), txInfo...), 1, nil
		},
	}); err != nil {
		_ = f.Close()
		t.Fatalf("RewriteV2TransactionInfos: %v", err)
	}
	// Restore the superseded original .gtv2 alongside -txidless.gtv2 to simulate
	// crash/unlink failure after replacement manifest publication.
	if err := os.WriteFile(origTxPath, origBytes, 0644); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	compactedTxPath := filepath.Join(dir, "v2", "tx_infos", strings.TrimSuffix(v2SegmentName(0, 16), ".gtv2")+"-txidless.gtv2")
	if _, err := os.Stat(compactedTxPath); err != nil {
		_ = f.Close()
		t.Fatalf("expected compacted tx_infos segment on disk: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	re, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer re.Close()

	// Verify BOTH -txidless.gtv2 AND original .gtv2 are already unlinked when
	// v2/tx_infos is synced, AND that v2/tx_infos sync happens strictly BEFORE
	// the manifest is unlinked!
	origSync := v2ReconcileSyncDir
	defer func() { v2ReconcileSyncDir = origSync }()
	manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 16))
	txInfosDir := filepath.Clean(filepath.Join(dir, "v2", "tx_infos"))
	manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
	txDirSyncedBeforeManifestUnlink := false
	manifestsDirSyncedAfterTxDir := false
	v2ReconcileSyncDir = func(name string) error {
		clean := filepath.Clean(name)
		if clean == txInfosDir {
			_, compErr := os.Stat(compactedTxPath)
			_, origErr := os.Stat(origTxPath)
			_, manErr := os.Stat(manifestPath)
			if errors.Is(compErr, os.ErrNotExist) && errors.Is(origErr, os.ErrNotExist) && manErr == nil {
				txDirSyncedBeforeManifestUnlink = true
			}
		} else if clean == manifestsDir && txDirSyncedBeforeManifestUnlink {
			if _, manErr := os.Stat(manifestPath); errors.Is(manErr, os.ErrNotExist) {
				manifestsDirSyncedAfterTxDir = true
			}
		}
		return origSync(name)
	}
	if _, newTail, _, err := re.ExpireV2Tail(16); err != nil || newTail != 16 {
		t.Fatalf("ExpireV2Tail(16)=%d err=%v, want 16/nil", newTail, err)
	}
	if !txDirSyncedBeforeManifestUnlink {
		t.Fatal("expected v2/tx_infos dir sync AFTER unlinking both sibling tx_infos files and BEFORE unlinking manifest")
	}
	if !manifestsDirSyncedAfterTxDir {
		t.Fatal("expected v2/manifests dir sync AFTER manifest unlink following v2/tx_infos sync")
	}
	if _, err := os.Stat(compactedTxPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("compacted tx_infos segment survived expiry: %v", err)
	}
	if _, err := os.Stat(origTxPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("superseded original tx_infos segment permanently orphaned after expiry: %v", err)
	}
}

func TestRound17_HealthyDirectPublishAndReclaimAvoidFullManifestScans(t *testing.T) {
	// P2-5: healthy direct V2 publications and healthy TruncateTail must execute
	// O(1) work independent of retained segment count:
	//   - ZERO full-manifest scans (durableV2CoverageOnDisk)
	//   - ZERO repeat orphan-temp WalkDir sweeps after initial post-open sweep
	//   - ZERO per-segment Stat() loops inside v2Store.size()
	//   - O(1) segment opens per published segment (not linear in retained count)
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()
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
	beforeScans := durableV2CoverageScanCount.Load()
	beforeSizeStats := v2SizeStatCount.Load()
	var (
		walksAfterFirst uint64
		opensPerSeg     []uint64
	)
	for i, end := range []uint64{16, 32, 48, 64} {
		if i == 1 {
			walksAfterFirst = v2OrphanTempWalkCount.Load()
		}
		opensBefore := v2OpenSegmentCount.Load()
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			SourceHead:    end,
			Source:        directSrc,
		}); err != nil {
			t.Fatalf("healthy direct MigrateV2 -> %d: %v", end, err)
		}
		opensPerSeg = append(opensPerSeg, v2OpenSegmentCount.Load()-opensBefore)
	}
	if scans := durableV2CoverageScanCount.Load() - beforeScans; scans != 0 {
		t.Fatalf("healthy 4-segment direct publication ran %d full manifest scans, want 0", scans)
	}
	if walks := v2OrphanTempWalkCount.Load() - walksAfterFirst; walks != 0 {
		t.Fatalf("healthy direct publications 2..4 ran %d orphan-temp WalkDir sweeps, want 0", walks)
	}
	if stats := v2SizeStatCount.Load() - beforeSizeStats; stats != 0 {
		t.Fatalf("healthy 4-segment direct publication ran %d v2Store.size Stat() calls, want 0", stats)
	}
	// Each segment opens 3 tables during verify + 3 tables during install = 6 opens
	// (constant O(1) independent of retained segment count 1..4!).
	for i, opens := range opensPerSeg {
		if opens != opensPerSeg[0] {
			t.Fatalf("segment %d open count=%d differs from segment 0 (%d); expected constant O(1) per segment: %v",
				i, opens, opensPerSeg[0], opensPerSeg)
		}
	}
	// Verify cached V2 sizes match exact on-disk file sizes across all 3 tables.
	for _, kind := range []string{"bodies", "tx_infos", "state_roots"} {
		var diskTotal uint64
		entries, err := os.ReadDir(filepath.Join(dir, "v2", kind))
		if err != nil {
			t.Fatalf("ReadDir v2/%s: %v", kind, err)
		}
		for _, e := range entries {
			if strings.HasSuffix(e.Name(), ".gtv2") {
				fi, err := e.Info()
				if err != nil {
					t.Fatal(err)
				}
				diskTotal += uint64(fi.Size())
			}
		}
		if got := f.v2TableSize(kind); got != diskTotal {
			t.Fatalf("cached v2TableSize(%s)=%d, want exact on-disk %d", kind, got, diskTotal)
		}
	}

	// Also verify healthy non-direct migration + TruncateTail runs 0 full scans.
	dir2 := t.TempDir()
	f2, err := NewFreezer(dir2, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer(dir2): %v", err)
	}
	defer f2.Close()
	auditSeedFreezerV1(t, f2, 64)
	before2 := durableV2CoverageScanCount.Load()
	if _, err := f2.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		Online:        true,
		KeepV1:        false,
	}); err != nil {
		t.Fatalf("healthy non-direct MigrateV2(KeepV1=false): %v", err)
	}
	if scans := durableV2CoverageScanCount.Load() - before2; scans != 0 {
		t.Fatalf("healthy non-direct MigrateV2 + V1 tail reclaim ran %d full manifest scans, want 0", scans)
	}
}

func TestRound17_NonPrunableHiddenTailAndHugeMaxBytesAndEmptyTables(t *testing.T) {
	t.Run("nonPrunableWithHiddenTailReturnsErrorWithoutPanic", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		auditSeedFreezerV1(t, f, 8)
		if _, err := f.TruncateTail(4); err != nil {
			_ = f.Close()
			t.Fatalf("TruncateTail(4): %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		nonPrunable := map[string]TableConfig{
			"bodies":      {NoSnappy: false, Prunable: true},
			"tx_infos":    {NoSnappy: false, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: false}, // hidden tail = 4!
		}
		for _, ro := range []bool{false, true} {
			bad, err := NewFreezer(dir, "", ro, 2049, nonPrunable)
			if err == nil {
				_ = bad.Close()
				t.Fatalf("expected non-prunable table with hidden tail 4 (readonly=%v) to return error", ro)
			}
			if !strings.Contains(err.Error(), "non-prunable") {
				t.Fatalf("non-prunable table error (readonly=%v) = %q, want substring \"non-prunable\"", ro, err.Error())
			}
		}
	})

	t.Run("ancientRangeHugeMaxBytesDoesNotPanic", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, map[string]TableConfig{
			"bodies": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			return op.AppendRaw("bodies", 0, auditBodyPayload(0))
		}); err != nil {
			t.Fatalf("ModifyAncients: %v", err)
		}
		items, err := f.AncientRange("bodies", 0, 1, math.MaxUint64)
		if err != nil || len(items) != 1 || !bytes.Equal(items[0], auditBodyPayload(0)) {
			t.Fatalf("AncientRange(math.MaxUint64) len=%d err=%v", len(items), err)
		}
	})

	t.Run("emptyTableMapModifyAncientsDoesNotCommitMaxUint64", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, map[string]TableConfig{})
		if err != nil {
			t.Fatalf("NewFreezer(empty): %v", err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(AncientWriteOp) error { return nil }); err == nil {
			t.Fatal("expected ModifyAncients on empty table map to fail")
		}
		if head, err := f.Ancients(); err != nil || head != 0 {
			t.Fatalf("empty-table freezer head=%d err=%v, want 0/nil (never math.MaxUint64)", head, err)
		}
	})

	t.Run("preExistingFreshRootWithExistingFlockStillSyncsAncestors", func(t *testing.T) {
		parent := t.TempDir()
		ancient := filepath.Join(parent, "ancient")
		if err := os.MkdirAll(ancient, 0755); err != nil {
			t.Fatal(err)
		}
		// Pre-create an unlocked FLOCK file before the first writable open:
		// ensureFreezerDir MUST still sync parent and ancient!
		if err := os.WriteFile(filepath.Join(ancient, "FLOCK"), nil, 0644); err != nil {
			t.Fatal(err)
		}
		origSync := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSync }()
		var synced []string
		atomicRenameSyncDir = func(name string) error {
			synced = append(synced, filepath.Clean(name))
			return origSync(name)
		}
		f, err := NewFreezer(ancient, "", false, 2049, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer with pre-existing FLOCK: %v", err)
		}
		defer f.Close()
		wantOrder := []string{filepath.Clean(parent), filepath.Clean(ancient)}
		pos := 0
		for _, d := range synced {
			if pos < len(wantOrder) && d == wantOrder[pos] {
				pos++
			}
		}
		if pos != len(wantOrder) {
			t.Fatalf("expected parent->ancient sync order %v despite pre-existing FLOCK, got %v", wantOrder, synced)
		}
	})
}

func TestRound18_MarkerlessLegacyUpgradeRejectsStaleEmptyTable(t *testing.T) {
	// Exact P1-1 counterexample across a legacy markerless upgrade:
	//   1. Initialize 3 tables and close without appending.
	//   2. Reopen with 2 tables, append 32 rows, sync, and close.
	//   3. Remove v1-tables.json to simulate a pre-R17 markerless legacy store
	//      where bodies=32, state_roots=32, and tx_infos=0 (empty 6-byte index).
	//   4. Reopen writable with all 3 tables: MUST fail closed non-destructively
	//      BEFORE global repair can truncate healthy tables to 0!
	//   5. Reopen with the real 2 tables: MUST preserve all 32 rows AND persist
	//      v1-tables.json for future opens.
	dir := t.TempDir()
	threeTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
	}
	twoTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}

	f3, err := NewFreezer(dir, "", false, 2049, threeTables)
	if err != nil {
		t.Fatalf("init 3 tables: %v", err)
	}
	if err := f3.Close(); err != nil {
		t.Fatalf("close empty 3 tables: %v", err)
	}
	_ = os.Remove(filepath.Join(dir, v1TableFamilyFilename))

	f2, err := NewFreezer(dir, "", false, 2049, twoTables)
	if err != nil {
		t.Fatalf("open 2 tables: %v", err)
	}
	if _, err := f2.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 32; n++ {
			if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
				return err
			}
			var sr [32]byte
			binary.BigEndian.PutUint64(sr[:8], n)
			if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f2.Close()
		t.Fatalf("seed 2 tables: %v", err)
	}
	if err := f2.Sync(); err != nil {
		_ = f2.Close()
		t.Fatalf("Sync 2 tables: %v", err)
	}
	if err := f2.Close(); err != nil {
		t.Fatalf("Close 2 tables: %v", err)
	}
	// Simulate pre-R17 legacy store with no v1-tables.json family marker.
	if err := os.Remove(filepath.Join(dir, v1TableFamilyFilename)); err != nil {
		t.Fatalf("remove v1-tables.json: %v", err)
	}

	for _, ro := range []bool{false, true} {
		bad, err := NewFreezer(dir, "", ro, 2049, threeTables)
		if err == nil {
			_ = bad.Close()
			t.Fatalf("markerless legacy store with stale empty tx_infos unexpectedly opened with 3 tables (readonly=%v)", ro)
		}
		if !strings.Contains(err.Error(), "markerless legacy freezer table") {
			t.Fatalf("unexpected error (readonly=%v): %v", ro, err)
		}
	}
	// Original 2 tables MUST still hold all 32 synchronized rows intact, and
	// writable reopen with the real 2-table family must persist v1-tables.json.
	ok2, err := NewFreezer(dir, "", false, 2049, twoTables)
	if err != nil {
		t.Fatalf("reopen original 2 tables after rejected 3-table open: %v", err)
	}
	defer ok2.Close()
	if head, err := ok2.Ancients(); err != nil || head != 32 {
		t.Fatalf("reopened 2-table head=%d err=%v, want 32/nil", head, err)
	}
	for n := uint64(0); n < 32; n++ {
		got, err := ok2.Ancient("bodies", n)
		if err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("bodies[%d] after rejected 3-table upgrade: err=%v match=%v", n, err, bytes.Equal(got, auditBodyPayload(n)))
		}
	}
	if _, statErr := os.Stat(filepath.Join(dir, v1TableFamilyFilename)); statErr != nil {
		t.Fatalf("expected v1-tables.json persisted after clean 2-table legacy upgrade: %v", statErr)
	}
}

func TestRound18_MalformedFlushOffsetAndSentinelOnlyCorruptionNonDestructive(t *testing.T) {
	rawTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	seedEight := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 2049, rawTables)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				var sr [32]byte
				binary.BigEndian.PutUint64(sr[:8], n)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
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
			t.Fatalf("Sync: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return dir
	}

	t.Run("misalignedFlushOffset7Leaves54ByteIndexUntouched", func(t *testing.T) {
		dir := seedEight(t)
		metaPath := filepath.Join(dir, "bodies.meta")
		mf, err := os.OpenFile(metaPath, os.O_RDWR|os.O_TRUNC, 0644)
		if err != nil {
			t.Fatal(err)
		}
		mMis := &freezerTableMeta{file: mf, version: freezerTableV2}
		if _, err := mMis.writeValues(0, 7, true); err != nil {
			_ = mMis.file.Close()
			t.Fatal(err)
		}
		_ = mMis.file.Close()

		// Two consecutive writable opens + readonly open + direct newTable MUST
		// all reject misaligned flushOffset=7 WITHOUT ever truncating the 54B index!
		for attempt := 0; attempt < 2; attempt++ {
			if bad, err := NewFreezer(dir, "", false, 2049, rawTables); err == nil {
				_ = bad.Close()
				t.Fatalf("attempt %d: writable NewFreezer accepted misaligned flushOffset=7", attempt)
			}
		}
		if bad, err := NewFreezer(dir, "", true, 2049, rawTables); err == nil {
			_ = bad.Close()
			t.Fatal("readonly NewFreezer accepted misaligned flushOffset=7")
		}
		if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 2049, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
			_ = tab.Close()
			t.Fatal("direct newTable accepted misaligned flushOffset=7")
		}
		for _, idx := range []string{"bodies.ridx", "state_roots.ridx"} {
			st, err := os.Stat(filepath.Join(dir, idx))
			if err != nil || st.Size() != int64(9*indexEntrySize) {
				t.Fatalf("%s damaged by failed open with flushOffset=7: stat=%v err=%v, want 54B", idx, st, err)
			}
		}
	})

	t.Run("sentinelOnlyIndexWithLargerFlushOffsetRejectedNonDestructively", func(t *testing.T) {
		for _, truncSize := range []int64{indexEntrySize, indexEntrySize + 4} {
			dir := seedEight(t)
			dataPath := filepath.Join(dir, "bodies.0000.rdat")
			origDataStat, err := os.Stat(dataPath)
			if err != nil || origDataStat.Size() == 0 {
				t.Fatalf("stat bodies.0000.rdat: stat=%v err=%v", origDataStat, err)
			}
			// Truncate bodies.ridx down to 6B (sentinel-only) or 10B (rounds to 6B)
			// while bodies.meta still records flushOffset=54, virtualTail=0.
			if err := os.Truncate(filepath.Join(dir, "bodies.ridx"), truncSize); err != nil {
				t.Fatal(err)
			}
			for _, ro := range []bool{false, true} {
				if bad, err := NewFreezer(dir, "", ro, 2049, rawTables); err == nil {
					_ = bad.Close()
					t.Fatalf("truncSize=%d readonly=%v: NewFreezer accepted sentinel-only index with flushOffset=54", truncSize, ro)
				}
			}
			if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 2049, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
				_ = tab.Close()
				t.Fatalf("truncSize=%d: direct newTable accepted sentinel-only index with flushOffset=54", truncSize)
			}
			// Verify non-destructive rejection: index size, metadata flushOffset=54,
			// bodies.0000.rdat size, and sibling state_roots.ridx (54B) ALL untouched!
			if st, err := os.Stat(filepath.Join(dir, "bodies.ridx")); err != nil || st.Size() != truncSize {
				t.Fatalf("truncSize=%d: bodies.ridx mutated to %v (err=%v)", truncSize, st, err)
			}
			if st, err := os.Stat(dataPath); err != nil || st.Size() != origDataStat.Size() {
				t.Fatalf("truncSize=%d: bodies.0000.rdat mutated %d -> %v (err=%v)", truncSize, origDataStat.Size(), st, err)
			}
			if st, err := os.Stat(filepath.Join(dir, "state_roots.ridx")); err != nil || st.Size() != int64(9*indexEntrySize) {
				t.Fatalf("truncSize=%d: sibling state_roots.ridx mutated to %v (err=%v)", truncSize, st, err)
			}
			mf, err := os.Open(filepath.Join(dir, "bodies.meta"))
			if err != nil {
				t.Fatal(err)
			}
			meta := decodeV2(mf)
			_ = mf.Close()
			if meta == nil || meta.flushOffset != int64(9*indexEntrySize) {
				t.Fatalf("truncSize=%d: bodies.meta flushOffset rewound to %+v, want 54", truncSize, meta)
			}
		}
	})

	t.Run("legitimateTruncateHeadToZeroLowersFlushOffsetBeforeIndexTruncate", func(t *testing.T) {
		dir := seedEight(t)
		f, err := NewFreezer(dir, "", false, 2049, rawTables)
		if err != nil {
			t.Fatalf("reopen: %v", err)
		}
		origMetaHook := freezerMetaWriteHook
		defer func() { freezerMetaWriteHook = origMetaHook }()

		var idxSizeWhenFlushSetToSix int64
		freezerMetaWriteHook = func(file *os.File, tail uint64, offset int64, sync bool) error {
			if filepath.Base(file.Name()) == "bodies.meta" && offset == indexEntrySize {
				if st, err := os.Stat(filepath.Join(dir, "bodies.ridx")); err == nil {
					idxSizeWhenFlushSetToSix = st.Size()
				}
			}
			return nil
		}
		if _, err := f.TruncateHead(0); err != nil {
			_ = f.Close()
			t.Fatalf("TruncateHead(0): %v", err)
		}
		freezerMetaWriteHook = origMetaHook
		// flushOffset MUST have been lowered to 6 BEFORE bodies.ridx was shortened from 54B!
		if idxSizeWhenFlushSetToSix != int64(9*indexEntrySize) {
			_ = f.Close()
			t.Fatalf("bodies.ridx size when flushOffset set to 6 was %d, want %d (must lower flushOffset before index truncate)",
				idxSizeWhenFlushSetToSix, 9*indexEntrySize)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		re, err := NewFreezer(dir, "", false, 2049, rawTables)
		if err != nil {
			t.Fatalf("reopen after TruncateHead(0): %v", err)
		}
		defer re.Close()
		if head, err := re.Ancients(); err != nil || head != 0 {
			t.Fatalf("reopened head=%d err=%v, want 0/nil", head, err)
		}
	})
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

func TestRound18_RewriteV2TxInfosFencedDuringPendingDirectPublish(t *testing.T) {
	// Exact P1-5 counterexample:
	//   1. Publish direct [0,16) cleanly with tx-index.
	//   2. Publish direct [16,32) and fail BeforeTransactionIndexPublish.
	//      Live state: V2Coverage=16, Ancients=16, txIndex=16, unresolved=true.
	//   3. Call RewriteV2TransactionInfos(MaxSegments: 1, Transform: ...).
	//      MUST fail closed WITHOUT loading [16,32) into live f.v2 or clearing
	//      v2PublishPending!
	//   4. Retry direct MigrateV2 -> cleanly adopts [16,32); afterwards
	//      RewriteV2TransactionInfos succeeds cleanly.
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("txinfo-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	txEntries := func(n uint64, body []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		binary.BigEndian.PutUint64(h[:8], n+1)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | n<<transactionLocationOrdinalBits,
		}}, nil
	}

	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              16,
		Source:                  directSrc,
		TransactionIndexEntries: txEntries,
	}); err != nil {
		t.Fatalf("direct MigrateV2 [0,16): %v", err)
	}

	failErr := errors.New("injected second segment BeforeTransactionIndexPublish failure")
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:                 16,
		FrameBlocks:                   8,
		Online:                        true,
		SourceHead:                    32,
		Source:                        directSrc,
		TransactionIndexEntries:       txEntries,
		BeforeTransactionIndexPublish: func() error { return failErr },
	}); !errors.Is(err, failErr) {
		t.Fatalf("direct MigrateV2 [16,32) err=%v, want %v", err, failErr)
	}

	// RewriteV2TransactionInfos MUST reject while [16,32) is unresolved!
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		MaxSegments: 1,
		Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
			return append([]byte("rewritten:"), txInfo...), 1, nil
		},
	}); err == nil || !strings.Contains(err.Error(), "unresolved V2 publication") {
		t.Fatalf("RewriteV2TransactionInfos during pending direct publish err=%v, want unresolved V2 publication", err)
	}

	// Verify live state remained strictly consistent (never promoted V2Coverage to 32).
	if head, err := f.Ancients(); err != nil || head != 16 {
		t.Fatalf("Ancients()=%d err=%v, want 16/nil", head, err)
	}
	if cnt, err := f.AncientCount("bodies"); err != nil || cnt != 16 {
		t.Fatalf("AncientCount(bodies)=%d err=%v, want 16/nil", cnt, err)
	}
	if f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 16 || !f.HasUnresolvedV2Publication() {
		t.Fatalf("live state cov=%d txCov=%d unresolved=%v, want 16/16/true",
			f.V2Coverage(), f.TransactionIndexCoverage(), f.HasUnresolvedV2Publication())
	}
	if got, err := f.Ancient("tx_infos", 0); err != nil || string(got) != "txinfo-0" {
		t.Fatalf("tx_infos[0] unexpectedly modified: %q err=%v", got, err)
	}
	if _, err := f.Ancient("bodies", 16); !errors.Is(err, errOutOfBounds) {
		t.Fatalf("uninstalled block 16 became readable: err=%v, want errOutOfBounds", err)
	}

	// Resolve pending [16,32), then verify RewriteV2TransactionInfos succeeds cleanly.
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		Online:                  true,
		SourceHead:              32,
		Source:                  directSrc,
		TransactionIndexEntries: txEntries,
	}); err != nil {
		t.Fatalf("recover direct [16,32): %v", err)
	}
	res, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		MaxSegments: 1,
		Transform: func(number uint64, txInfo, body []byte) ([]byte, uint64, error) {
			return append([]byte("rewritten:"), txInfo...), 1, nil
		},
	})
	if err != nil || res.RewrittenSegments != 1 {
		t.Fatalf("post-recovery RewriteV2TransactionInfos res=%+v err=%v", res, err)
	}
	if got, err := f.Ancient("tx_infos", 0); err != nil || string(got) != "rewritten:txinfo-0" {
		t.Fatalf("post-rewrite tx_infos[0]=%q err=%v", got, err)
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

func TestRound18_FiveDigitShardNumberDetected(t *testing.T) {
	// P2-3 unit tests for parseV1TableShardName across 4-digit, 5+ digit, max uint32, and invalid forms.
	cases := []struct {
		file string
		name string
		comp bool
		ok   bool
	}{
		{"bodies.0000.rdat", "bodies", false, true},
		{"bodies.9999.cdat", "bodies", true, true},
		{"bodies.10000.rdat", "bodies", false, true},
		{"bodies.65535.cdat", "bodies", true, true},
		{"bodies.4294967295.rdat", "bodies", false, true},
		{"bodies.4294967296.rdat", "", false, false}, // overflows uint32
		{"bodies.00001.rdat", "", false, false},      // non-canonical leading zero
		{"bodies.001.rdat", "", false, false},        // < 4 digits
		{"bodies.abcd.rdat", "", false, false},       // non-digits
	}
	for _, tc := range cases {
		gotName, gotComp, gotOK := parseV1TableShardName(tc.file)
		if gotName != tc.name || gotComp != tc.comp || gotOK != tc.ok {
			t.Fatalf("parseV1TableShardName(%q) = (%q, %v, %v), want (%q, %v, %v)",
				tc.file, gotName, gotComp, gotOK, tc.name, tc.comp, tc.ok)
		}
	}

	// Integration 1: surviving 5-digit shard bodies.10000.rdat with missing index/meta
	// MUST NOT be misclassified as a fresh empty table!
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "bodies.10000.rdat"), []byte("surviving-shard-10000"), 0644); err != nil {
		t.Fatal(err)
	}
	cfgRaw := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}
	if bad, err := NewFreezer(dir, "", false, 2049, cfgRaw); err == nil {
		_ = bad.Close()
		t.Fatal("NewFreezer misclassified surviving bodies.10000.rdat with missing index as fresh")
	}

	// Integration 2: valid compressed index/meta + 5-digit raw shard bodies.10000.rdat
	// MUST trigger the exact "compression mismatch" rejection (not missing-index)!
	compDir := t.TempDir()
	seedF, err := NewFreezer(compDir, "", false, 2049, map[string]TableConfig{
		"bodies": {NoSnappy: false, Prunable: true},
	})
	if err != nil {
		t.Fatalf("seed compressed freezer: %v", err)
	}
	if _, err := seedF.ModifyAncients(func(op AncientWriteOp) error {
		return op.AppendRaw("bodies", 0, auditBodyPayload(0))
	}); err != nil {
		_ = seedF.Close()
		t.Fatalf("append compressed row 0: %v", err)
	}
	if err := seedF.Close(); err != nil {
		t.Fatalf("close seed compressed freezer: %v", err)
	}
	if err := os.WriteFile(filepath.Join(compDir, "bodies.10000.rdat"), []byte("opposite-compression-5digit"), 0644); err != nil {
		t.Fatal(err)
	}
	cfgComp := map[string]TableConfig{
		"bodies": {NoSnappy: false, Prunable: true},
	}
	if bad, err := NewFreezer(compDir, "", false, 2049, cfgComp); err == nil {
		_ = bad.Close()
		t.Fatal("NewFreezer missed compression mismatch on 5-digit shard bodies.10000.rdat")
	} else if !strings.Contains(err.Error(), "compression mismatch") {
		t.Fatalf("expected explicit compression mismatch error for 5-digit raw shard, got: %v", err)
	}
}

func TestRound18_ClosePreservesV2TailAndRejectsClosedReads(t *testing.T) {
	// Exact P2-4 counterexample: KeepV1=true with V2 [0,16) expired.
	// Hold Close() deterministically right AFTER f.v2 = nil and BEFORE V1 tables
	// close (while V1 tables still retain open [0,32) shards!). Inside that exact
	// detachment window, V2Tail() MUST remain 16, and HasAncient / Ancient /
	// AncientNoCopy / AncientRange on expired rows (0, 15) and live row 20 — plus
	// a reader paused right before table.Retrieve(20) — MUST all return errClosed!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 2049, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 16,
		FrameBlocks:   8,
		MaxSegments:   1,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("MigrateV2(KeepV1=true): %v", err)
	}
	if _, newTail, _, err := f.ExpireV2Tail(16); err != nil || newTail != 16 {
		_ = f.Close()
		t.Fatalf("ExpireV2Tail(16)=%d err=%v, want 16/nil", newTail, err)
	}

	pausedReader := make(chan struct{})
	releaseReader := make(chan struct{})
	var readerFired atomic.Bool
	f.testBeforeV1Retrieve = func() {
		if readerFired.CompareAndSwap(false, true) {
			close(pausedReader)
			<-releaseReader
		}
	}
	read20Done := make(chan error, 1)
	go func() {
		_, err := f.Ancient("bodies", 20)
		read20Done <- err
	}()
	<-pausedReader

	// Deterministic detachment barrier inside Close() after f.v2 = nil and before
	// closing any V1 table!
	v2Detached := make(chan struct{})
	releaseClose := make(chan struct{})
	f.testAfterCloseDetachV2 = func() {
		close(v2Detached)
		<-releaseClose
	}
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- f.Close()
	}()
	<-v2Detached

	// Confirm we are strictly inside the detachment window: f.v2 == nil while V1
	// tables are still open with retained [0,32) rows!
	f.v2Mu.RLock()
	v2IsNil := f.v2 == nil
	f.v2Mu.RUnlock()
	if !v2IsNil {
		close(releaseReader)
		close(releaseClose)
		t.Fatal("expected f.v2 == nil at testAfterCloseDetachV2 barrier")
	}
	if got := f.V2Tail(); got != 16 {
		close(releaseReader)
		close(releaseClose)
		t.Fatalf("in-window V2Tail()=%d, want 16", got)
	}
	// Release the paused row-20 reader WHILE V1 tables are STILL open!
	close(releaseReader)
	if err := <-read20Done; !errors.Is(err, errClosed) {
		close(releaseClose)
		t.Fatalf("paused Ancient(bodies, 20) released during V2-detached window err=%v, want errClosed", err)
	}
	// Probe every public read API on expired rows (0, 15) and retained rows (16, 20)
	// strictly inside the V2-detached / V1-still-open window!
	for _, n := range []uint64{0, 15, 16, 20} {
		if has, err := f.HasAncient("bodies", n); has || !errors.Is(err, errClosed) {
			close(releaseClose)
			t.Fatalf("in-window HasAncient(bodies, %d) = (%v, %v), want (false, errClosed)", n, has, err)
		}
		if _, err := f.Ancient("bodies", n); !errors.Is(err, errClosed) {
			close(releaseClose)
			t.Fatalf("in-window Ancient(bodies, %d) err=%v, want errClosed", n, err)
		}
		if _, err := f.AncientNoCopy("bodies", n); !errors.Is(err, errClosed) {
			close(releaseClose)
			t.Fatalf("in-window AncientNoCopy(bodies, %d) err=%v, want errClosed", n, err)
		}
		if _, err := f.AncientRange("bodies", n, 2, 0); !errors.Is(err, errClosed) {
			close(releaseClose)
			t.Fatalf("in-window AncientRange(bodies, %d, 2) err=%v, want errClosed", n, err)
		}
	}

	// Finish Close() and re-verify post-Close invariants.
	close(releaseClose)
	if closeErr := <-closeDone; closeErr != nil {
		t.Fatalf("Close(): %v", closeErr)
	}
	if got := f.V2Tail(); got != 16 {
		t.Fatalf("post-Close V2Tail()=%d, want 16", got)
	}
	for _, n := range []uint64{0, 15, 16, 20} {
		if has, err := f.HasAncient("bodies", n); has || !errors.Is(err, errClosed) {
			t.Fatalf("post-Close HasAncient(bodies, %d) = (%v, %v), want (false, errClosed)", n, has, err)
		}
		if _, err := f.Ancient("bodies", n); !errors.Is(err, errClosed) {
			t.Fatalf("post-Close Ancient(bodies, %d) err=%v, want errClosed", n, err)
		}
		if _, err := f.AncientNoCopy("bodies", n); !errors.Is(err, errClosed) {
			t.Fatalf("post-Close AncientNoCopy(bodies, %d) err=%v, want errClosed", n, err)
		}
		if _, err := f.AncientRange("bodies", n, 2, 0); !errors.Is(err, errClosed) {
			t.Fatalf("post-Close AncientRange(bodies, %d, 2) err=%v, want errClosed", n, err)
		}
	}
}

func TestRound19_MarkerlessRejectsStalePhysicalBytesAndUnsyncedIndex(t *testing.T) {
	// Exact P1-1 counterexample: markerless legacy store with bodies=32 and
	// state_roots=32, plus stale tx_infos having:
	//   (a) 6B sentinel index + flushOffset=6 + non-empty tx_infos.0000.rdat
	//   (b) 12B index (1 unsynced entry) + flushOffset=6
	// Both MUST reject 3-table open non-destructively, preserving all 32 rows
	// when reopened with the original 2-table configuration!
	twoTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	threeTables := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
	}

	for _, mode := range []string{
		"staleShardBytesWithSentinelIndex",
		"unsyncedIndexEntryBeyondFlushOffset",
		"syncedIndexEntryWithShortDataShard",
	} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 2049, twoTables)
			if err != nil {
				t.Fatalf("NewFreezer(2 tables): %v", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 32; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
					var root [32]byte
					binary.BigEndian.PutUint64(root[:8], n)
					if err := op.AppendRaw("state_roots", n, root[:]); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				_ = f.Close()
				t.Fatalf("seed 2-table store: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close 2-table store: %v", err)
			}
			// Simulate markerless legacy store (no v1-tables.json).
			if err := os.Remove(filepath.Join(dir, v1TableFamilyFilename)); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("remove %s: %v", v1TableFamilyFilename, err)
			}

			// Plant stale tx_infos files with zero payload-backed recoverable head.
			var sentinel [indexEntrySize]byte
			idxBytes := sentinel[:]
			shardBytes := []byte("stale")
			metaFlush := int64(indexEntrySize)
			switch mode {
			case "unsyncedIndexEntryBeyondFlushOffset":
				entry := indexEntry{filenum: 0, offset: 4}
				idxBytes = append(append([]byte{}, sentinel[:]...), entry.append(nil)...)
			case "syncedIndexEntryWithShortDataShard":
				// Exact R19-P1-1 counterexample: flushOffset=12, index=(0,4), 1-byte shard!
				entry := indexEntry{filenum: 0, offset: 4}
				idxBytes = append(append([]byte{}, sentinel[:]...), entry.append(nil)...)
				shardBytes = []byte{0x42}
				metaFlush = 2 * indexEntrySize
			}
			if err := os.WriteFile(filepath.Join(dir, "tx_infos.ridx"), idxBytes, 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "tx_infos.0000.rdat"), shardBytes, 0644); err != nil {
				t.Fatal(err)
			}
			metaFile, err := os.Create(filepath.Join(dir, "tx_infos.meta"))
			if err != nil {
				t.Fatal(err)
			}
			mObj := &freezerTableMeta{file: metaFile, version: freezerTableV2}
			if _, err := mObj.writeValues(0, metaFlush, true); err != nil {
				_ = mObj.file.Close()
				t.Fatal(err)
			}
			_ = mObj.file.Close()

			// 3-table open MUST fail closed without truncating bodies or state_roots!
			if bad, err := NewFreezer(dir, "", false, 2049, threeTables); err == nil {
				_ = bad.Close()
				t.Fatalf("%s: expected 3-table markerless open to fail closed", mode)
			} else if !strings.Contains(err.Error(), "zero recoverable head") {
				t.Fatalf("%s: unexpected error %v, want zero recoverable head rejection", mode, err)
			}

			// Remove stale tx_infos files and reopen with original 2 tables:
			// ALL 32 bodies AND ALL 32 state_roots must remain byte-for-byte intact!
			for _, name := range []string{"tx_infos.ridx", "tx_infos.0000.rdat", "tx_infos.meta"} {
				_ = os.Remove(filepath.Join(dir, name))
			}
			re, err := NewFreezer(dir, "", false, 2049, twoTables)
			if err != nil {
				t.Fatalf("%s: reopen 2-table store failed: %v", mode, err)
			}
			defer re.Close()
			if head, err := re.Ancients(); err != nil || head != 32 {
				t.Fatalf("%s: reopened 2-table head=%d err=%v, want 32/nil", mode, head, err)
			}
			for n := uint64(0); n < 32; n++ {
				gotBody, err := re.Ancient("bodies", n)
				if err != nil || !bytes.Equal(gotBody, auditBodyPayload(n)) {
					t.Fatalf("%s: bodies[%d] corrupted after rejected 3-table open: err=%v", mode, n, err)
				}
				var wantRoot [32]byte
				binary.BigEndian.PutUint64(wantRoot[:8], n)
				gotRoot, err := re.Ancient("state_roots", n)
				if err != nil || !bytes.Equal(gotRoot, wantRoot[:]) {
					t.Fatalf("%s: state_roots[%d] corrupted after rejected 3-table open: err=%v", mode, n, err)
				}
			}
		})
	}
}

func TestRound19_PositiveVirtualTailTruncatedIndexRejectedNonDestructively(t *testing.T) {
	// Exact P1-2 counterexample: raw table with items [0,8), virtualTail=4
	// (itemOffset=0, flushOffset=54). Truncating index to 6B (sentinel-only),
	// 10B (partial), or 18B (head 2 < virtualTail 4) MUST fail closed in BOTH
	// NewFreezer (rw & ro) and direct newTable WITHOUT rewinding bodies.meta or
	// truncating bodies.0000.rdat!
	rawCfg := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}
	for _, truncSize := range []int64{6, 10, 18} {
		t.Run(fmt.Sprintf("idxBytes=%d", truncSize), func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, rawCfg)
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 8; n++ {
					if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				_ = f.Close()
				t.Fatalf("seed 8 items: %v", err)
			}
			if _, err := f.TruncateTail(4); err != nil {
				_ = f.Close()
				t.Fatalf("TruncateTail(4): %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			metaPath := filepath.Join(dir, "bodies.meta")
			dataPath := filepath.Join(dir, "bodies.0000.rdat")
			idxPath := filepath.Join(dir, "bodies.ridx")
			metaBefore, err := os.ReadFile(metaPath)
			if err != nil {
				t.Fatal(err)
			}
			dataBefore, err := os.ReadFile(dataPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Truncate(idxPath, truncSize); err != nil {
				t.Fatal(err)
			}
			idxBefore, err := os.ReadFile(idxPath)
			if err != nil {
				t.Fatal(err)
			}

			for _, ro := range []bool{false, true} {
				if bad, err := NewFreezer(dir, "", ro, 1024*1024, rawCfg); err == nil {
					_ = bad.Close()
					t.Fatalf("NewFreezer(ro=%v) accepted truncated %dB index with virtualTail=4", ro, truncSize)
				}
			}
			// Direct newTable must also reject non-destructively!
			for _, ro := range []bool{false, true} {
				if badTbl, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024*1024, freezerTableConfig{noSnappy: true, prunable: true}, ro); err == nil {
					_ = badTbl.Close()
					t.Fatalf("newTable(ro=%v) accepted truncated %dB index with virtualTail=4", ro, truncSize)
				}
			}
			metaAfter, err := os.ReadFile(metaPath)
			if err != nil {
				t.Fatal(err)
			}
			dataAfter, err := os.ReadFile(dataPath)
			if err != nil {
				t.Fatal(err)
			}
			idxAfter, err := os.ReadFile(idxPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(metaBefore, metaAfter) {
				t.Fatalf("bodies.meta mutated on rejected open (idxBytes=%d)", truncSize)
			}
			if !bytes.Equal(dataBefore, dataAfter) {
				t.Fatalf("bodies.0000.rdat mutated on rejected open (idxBytes=%d)", truncSize)
			}
			if !bytes.Equal(idxBefore, idxAfter) {
				t.Fatalf("bodies.ridx mutated on rejected open (idxBytes=%d)", truncSize)
			}
		})
	}

	// Explicit negative/overflowing flushOffset rejection both on disk (RLP uint64 > MaxInt64)
	// and inside checkIndex/repairIndex.
	t.Run("negativeFlushOffsetRejected", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, rawCfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			return op.AppendRaw("bodies", 0, auditBodyPayload(0))
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// Write an on-disk RLP V2 metadata whose Offset overflows int64 (MaxUint64).
		type metaObj struct {
			Version uint16
			Tail    uint64
			Offset  uint64
		}
		enc, err := rlp.EncodeToBytes(metaObj{Version: freezerTableV2, Tail: 0, Offset: math.MaxUint64})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "bodies.meta"), enc, 0644); err != nil {
			t.Fatal(err)
		}
		idxBefore, err := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
		if err != nil {
			t.Fatal(err)
		}
		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 1024*1024, rawCfg); err == nil {
				_ = bad.Close()
				t.Fatalf("NewFreezer(ro=%v) accepted int64-overflowing flushOffset on disk", ro)
			}
		}
		idxAfter, err := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(idxBefore, idxAfter) {
			t.Fatal("bodies.ridx mutated on rejected overflowing flushOffset")
		}

		dir2 := t.TempDir()
		tbl, err := newTable(dir2, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024*1024, freezerTableConfig{noSnappy: true, prunable: true}, false)
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Close()
		tbl.metadata.flushOffset = -indexEntrySize
		if err := tbl.repairIndex(); err == nil {
			t.Fatal("repairIndex accepted negative flushOffset")
		}
		if _, err := tbl.checkIndex(indexEntrySize); err == nil {
			t.Fatal("checkIndex accepted negative flushOffset")
		}
	})
}

func TestRound19_EagerRollbackAfterUncertainMetaSyncWritesConservativeFlushOffset(t *testing.T) {
	// Exact P1-3 counterexample: empty 8 MiB raw table, append 5 x 512 KiB rows
	// (2.5 MiB -> eager flush path!). Inject freezerMetaSyncHook that syncs the
	// encoded flushOffset=36 to disk and returns an injected error.
	// Case A: rollback metadata sync succeeds -> rollback truncateHead(0) MUST
	//   persist conservative flushOffset=6 BEFORE shortening index to 6B, and
	//   reopen MUST succeed cleanly at 0!
	// Case B: rollback metadata sync ALSO fails -> index MUST stay >= 36B (never
	//   shortened to 6B beneath flushOffset=36!) and durable batch-pending.json
	//   remains on disk so reopen cleanly rolls back to 0!
	rawCfg := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}
	for _, failRollbackMeta := range []bool{false, true} {
		t.Run(fmt.Sprintf("failRollbackMeta=%v", failRollbackMeta), func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 8*1024*1024, rawCfg)
			if err != nil {
				t.Fatalf("NewFreezer: %v", err)
			}
			origMetaSync := freezerMetaSyncHook
			origMetaWrite := freezerMetaWriteHook
			defer func() {
				freezerMetaSyncHook = origMetaSync
				freezerMetaWriteHook = origMetaWrite
			}()

			injectedSyncErr := errors.New("injected uncertain metadata fsync error after bytes reached disk")
			rollbackWriteErr := errors.New("injected rollback metadata pre-rename write failure")
			syncCalls := 0
			freezerMetaSyncHook = func(file *os.File) error {
				syncCalls++
				if err := file.Sync(); err != nil {
					return err
				}
				if syncCalls == 1 {
					if failRollbackMeta {
						// Fail rollback metadata rewind BEFORE rename so persisted
						// bodies.meta genuinely stays at flushOffset=36!
						freezerMetaWriteHook = func(_ *os.File, _ uint64, offset int64, _ bool) error {
							if offset == indexEntrySize {
								return rollbackWriteErr
							}
							return nil
						}
					}
					return injectedSyncErr
				}
				return nil
			}
			bigBody := bytes.Repeat([]byte{0xAB}, 512*1024)
			_, err = f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 5; n++ {
					if err := op.AppendRaw("bodies", n, bigBody); err != nil {
						return err
					}
				}
				return nil
			})
			freezerMetaSyncHook = origMetaSync
			freezerMetaWriteHook = origMetaWrite
			if !errors.Is(err, injectedSyncErr) {
				_ = f.Close()
				t.Fatalf("ModifyAncients err=%v, want %v", err, injectedSyncErr)
			}
			if failRollbackMeta {
				// Rollback metadata rewind failed pre-rename: persisted bodies.meta
				// MUST still have flushOffset=36, index MUST still be 36B, AND
				// durable batch-pending.json MUST remain intact with PrevItem=0!
				mf, openErr := os.Open(filepath.Join(dir, "bodies.meta"))
				if openErr != nil {
					_ = f.Close()
					t.Fatal(openErr)
				}
				meta := decodeV2(mf)
				_ = mf.Close()
				if meta == nil || meta.flushOffset != 6*indexEntrySize {
					_ = f.Close()
					t.Fatalf("failed rollback bodies.meta flushOffset=%+v, want %d", meta, 6*indexEntrySize)
				}
				idxStat, statErr := os.Stat(filepath.Join(dir, "bodies.ridx"))
				if statErr != nil {
					_ = f.Close()
					t.Fatal(statErr)
				}
				if idxStat.Size() != 6*indexEntrySize {
					_ = f.Close()
					t.Fatalf("rollback altered index to %dB despite failed metadata rewind, want %dB", idxStat.Size(), 6*indexEntrySize)
				}
				m, ok, readErr := f.readPendingBatchMarker()
				if readErr != nil || !ok || m.PrevItem == nil || *m.PrevItem != 0 || len(m.Tables) != 1 || m.Tables[0] != "bodies" {
					_ = f.Close()
					t.Fatalf("preserved marker after failed rollback = %+v ok=%v err=%v", m, ok, readErr)
				}
				_ = f.Close()
			} else {
				// Rollback succeeded -> persisted flushOffset MUST be 6B (NOT 36B)!
				mf, openErr := os.Open(filepath.Join(dir, "bodies.meta"))
				if openErr != nil {
					_ = f.Close()
					t.Fatal(openErr)
				}
				meta := decodeV2(mf)
				_ = mf.Close()
				if meta == nil || meta.flushOffset != indexEntrySize {
					_ = f.Close()
					t.Fatalf("after rollback bodies.meta flushOffset=%+v, want %d", meta, indexEntrySize)
				}
				if err := f.Close(); err != nil {
					t.Fatalf("Close after clean rollback: %v", err)
				}
			}

			// Reopen MUST succeed cleanly at head 0 in BOTH cases!
			re, err := NewFreezer(dir, "", false, 8*1024*1024, rawCfg)
			if err != nil {
				t.Fatalf("reopen failed (failRollbackMeta=%v): %v", failRollbackMeta, err)
			}
			defer re.Close()
			if head, err := re.Ancients(); err != nil || head != 0 {
				t.Fatalf("reopened head=%d err=%v, want 0/nil", head, err)
			}
		})
	}
}

func TestRound19_UnresolvedRetainedTailPreservedAcrossMigrateAndDirectExpiry(t *testing.T) {
	// Exact P1-4, P1-5, and P2-2b counterexamples:
	//   1. Direct V2 [0,24) (3 segments of 8).
	//   2. ExpireV2Tail(16) renames tail.json={16,24} then fails post-rename v2/ sync.
	//      Live: V2Tail=0, V2Coverage=24, HasUnresolvedV2Publication()=true.
	//   3. Direct MigrateV2([24,32)) MUST reject without clearing pending state!
	//   4. Mismatched AdvanceExpiredV2Range(0,8) MUST reject without clearing pending state!
	//   5. ExpireV2Tail(8) and CanExpireV2Tail(8) MUST reject below unresolved tail 16!
	//   6. BOTH changed-payload and unchanged-payload RewriteV2TransactionInfos MUST
	//      reject at entry without mutating manifests!
	//   7. CanExpireV2Tail(16) returns nil, and ExpireV2Tail(16) completes cleanly!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatalf("NewFreezer: %v", err)
	}
	defer f.Close()

	directSource := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(num), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("txinfo-%d", num)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], num)
			return r[:], nil
		}
	}
	for seg := uint64(0); seg < 3; seg++ {
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    (seg + 1) * 8,
			Source:        directSource,
		}); err != nil {
			t.Fatalf("direct MigrateV2 seg %d: %v", seg, err)
		}
	}
	if f.V2Coverage() != 24 || f.V2Tail() != 0 {
		t.Fatalf("precondition cov=%d tail=%d, want 24/0", f.V2Coverage(), f.V2Tail())
	}

	origAtomic := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomic }()
	v2Base := filepath.Clean(filepath.Join(dir, "v2"))
	tailPath := filepath.Join(v2Base, v2TailFilename)
	dirFail := errors.New("injected retained ExpireV2Tail(16) post-rename dir sync failure")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == v2Base {
			if _, statErr := os.Stat(tailPath); statErr == nil {
				return dirFail
			}
		}
		return origAtomic(name)
	}
	if _, _, _, err := f.ExpireV2Tail(16); !errors.Is(err, dirFail) {
		t.Fatalf("ExpireV2Tail(16) err=%v, want %v", err, dirFail)
	}
	atomicRenameSyncDir = origAtomic

	if f.V2Tail() != 0 || f.V2Coverage() != 24 || !f.HasUnresolvedV2Publication() {
		t.Fatalf("post-fail state tail=%d cov=%d unresolved=%v, want 0/24/true",
			f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}

	// (a) Direct MigrateV2([24,32)) MUST reject AND preserve HasUnresolvedV2Publication()=true!
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    32,
		Source:        directSource,
	}); !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("direct MigrateV2([24,32)) err=%v, want ErrUnresolvedV2Publication", err)
	}
	if !f.HasUnresolvedV2Publication() {
		t.Fatal("rejected direct MigrateV2 cleared HasUnresolvedV2Publication()")
	}

	// (b) Mismatched AdvanceExpiredV2Range(0,8) MUST reject AND preserve pending state!
	if err := f.AdvanceExpiredV2Range(0, 8); !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("mismatched AdvanceExpiredV2Range(0,8) err=%v, want ErrUnresolvedV2Publication", err)
	}
	if !f.HasUnresolvedV2Publication() {
		t.Fatal("rejected AdvanceExpiredV2Range(0,8) cleared HasUnresolvedV2Publication()")
	}

	// (c) CanExpireV2Tail(8) and ExpireV2Tail(8) MUST reject below unresolved disk tail 16!
	if err := f.CanExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("CanExpireV2Tail(8) err=%v, want ErrUnresolvedV2Publication", err)
	}
	if _, _, _, err := f.ExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
		t.Fatalf("ExpireV2Tail(8) err=%v, want ErrUnresolvedV2Publication", err)
	}

	// (d) BOTH unchanged-payload and changed-payload RewriteV2TransactionInfos MUST
	//     fail closed at entry WITHOUT mutating ANY manifest ([0,8), [8,16), [16,24))!
	manifestStarts := []uint64{0, 8, 16}
	manifestsBefore := make(map[uint64][]byte, len(manifestStarts))
	for _, start := range manifestStarts {
		data, readErr := os.ReadFile(filepath.Join(v2Base, "manifests", v2ManifestName(start, 8)))
		if readErr != nil {
			t.Fatal(readErr)
		}
		manifestsBefore[start] = data
	}
	for _, changed := range []bool{false, true} {
		_, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
				if !changed {
					return txInfo, 0, nil
				}
				return append([]byte("rewritten:"), txInfo...), 1, nil
			},
		})
		if !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("RewriteV2TransactionInfos(changed=%v) err=%v, want ErrUnresolvedV2Publication", changed, err)
		}
		for _, start := range manifestStarts {
			after, readErr := os.ReadFile(filepath.Join(v2Base, "manifests", v2ManifestName(start, 8)))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !bytes.Equal(manifestsBefore[start], after) {
				t.Fatalf("RewriteV2TransactionInfos(changed=%v) mutated manifest [%d,%d) despite unresolved tail!", changed, start, start+8)
			}
		}
	}

	// (e) CanExpireV2Tail(16) MUST succeed, and ExpireV2Tail(16) completes cleanly!
	if err := f.CanExpireV2Tail(16); err != nil {
		t.Fatalf("CanExpireV2Tail(16) err=%v, want nil", err)
	}
	if _, newTail, _, err := f.ExpireV2Tail(16); err != nil || newTail != 16 {
		t.Fatalf("ExpireV2Tail(16) newTail=%d err=%v, want 16/nil", newTail, err)
	}
	if f.V2Tail() != 16 || f.V2Coverage() != 24 || f.HasUnresolvedV2Publication() {
		t.Fatalf("post-recovery state tail=%d cov=%d unresolved=%v, want 16/24/false",
			f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
	}

	// Non-direct V2 reconciliation variant: V1 [0,24) -> MigrateV2 [0,16) ->
	// failed post-rename ExpireV2Tail(8) -> non-direct MigrateV2([16,24)) MUST
	// reject with ErrUnresolvedV2Publication WITHOUT clearing pending state!
	t.Run("nonDirectMigrateRejectsAndPreservesUnresolvedRetainedTail", func(t *testing.T) {
		dirND := t.TempDir()
		fND, err := NewFreezer(dirND, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer fND.Close()
		auditSeedFreezerV1(t, fND, 24)
		if _, err := fND.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   2,
			Online:        true,
		}); err != nil {
			t.Fatalf("non-direct seed [0,16): %v", err)
		}
		origAtomicND := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomicND }()
		v2BaseND := filepath.Clean(filepath.Join(dirND, "v2"))
		tailPathND := filepath.Join(v2BaseND, v2TailFilename)
		dirFailND := errors.New("injected non-direct ExpireV2Tail(8) post-rename dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == v2BaseND {
				if _, statErr := os.Stat(tailPathND); statErr == nil {
					return dirFailND
				}
			}
			return origAtomicND(name)
		}
		if _, _, _, err := fND.ExpireV2Tail(8); !errors.Is(err, dirFailND) {
			t.Fatalf("ExpireV2Tail(8) err=%v, want %v", err, dirFailND)
		}
		atomicRenameSyncDir = origAtomicND
		if _, err := fND.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
		}); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("non-direct MigrateV2([16,24)) err=%v, want ErrUnresolvedV2Publication", err)
		}
		if !fND.HasUnresolvedV2Publication() {
			t.Fatal("rejected non-direct MigrateV2 cleared HasUnresolvedV2Publication()")
		}
		if _, newTail, _, err := fND.ExpireV2Tail(8); err != nil || newTail != 8 {
			t.Fatalf("recovery ExpireV2Tail(8) newTail=%d err=%v, want 8/nil", newTail, err)
		}
	})

	// Also verify P2-4: failed pre-rename AdvanceExpiredV2Range followed by V1 append
	// + online non-direct MigrateV2 clears stale v2PendingTailAdvance cleanly so
	// subsequent changed-payload RewriteV2TransactionInfos succeeds!
	t.Run("failedPreRenameDirectTailClearedBeforeOnlineMigrationAndRewrite", func(t *testing.T) {
		dir2 := t.TempDir()
		f2, err := NewFreezer(dir2, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		defer f2.Close()

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()
		preRenameErr := errors.New("injected pre-rename root dir sync error")
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir2) {
				return preRenameErr
			}
			return origReconcile(name)
		}
		if err := f2.AdvanceExpiredV2Range(0, 8); !errors.Is(err, preRenameErr) {
			t.Fatalf("pre-rename AdvanceExpiredV2Range(0,8) err=%v, want %v", err, preRenameErr)
		}
		v2ReconcileSyncDir = origReconcile

		// V1 append reconciles disk == live and must clear BOTH v2PublishPending
		// AND v2PendingTailAdvance tuple immediately (before MigrateV2 runs)!
		auditSeedFreezerV1(t, f2, 16)
		if active, _, _ := f2.getPendingTailAdvance(); active || f2.HasUnresolvedV2Publication() {
			t.Fatalf("expected V1 append alone to clear stale pending tail tuple and flag: active=%v unresolved=%v",
				active, f2.HasUnresolvedV2Publication())
		}
		if _, err := f2.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
		}); err != nil {
			t.Fatalf("online non-direct MigrateV2: %v", err)
		}
		if f2.HasUnresolvedV2Publication() {
			t.Fatal("expected HasUnresolvedV2Publication() == false after clean V1 append + MigrateV2")
		}
		res, err := f2.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
				return append([]byte("compact:"), txInfo...), 1, nil
			},
		})
		if err != nil || res.RewrittenSegments != 1 {
			t.Fatalf("RewriteV2TransactionInfos after cleared pre-rename state: res=%+v err=%v", res, err)
		}
	})
}

func TestRound19_CallbackSafeEligibilityAndAtomicDirectTailHeadAndShardCap(t *testing.T) {
	// P2-3: CanExpireV2Tail inside RewriteV2TransactionInfos.BeforePublish and
	// MigrateV2.BeforeTransactionIndexPublish MUST NOT deadlock!
	t.Run("callbackSafeCanExpireV2TailNoDeadlock", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)

		var sawMigrateCb, sawRewriteCb bool
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			TransactionIndexEntries: func(num uint64, body []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], num+1)
				return []TransactionIndexEntry{{Hash: h, Location: num}}, nil
			},
			BeforeTransactionIndexPublish: func() error {
				sawMigrateCb = true
				_ = f.CanExpireV2Tail(8)
				return nil
			},
		}); err != nil {
			t.Fatalf("MigrateV2 with CanExpireV2Tail callback: %v", err)
		}
		if !sawMigrateCb {
			t.Fatal("expected BeforeTransactionIndexPublish callback to fire")
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			BeforePublish: func() error {
				sawRewriteCb = true
				return f.CanExpireV2Tail(8)
			},
			Transform: func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
				return append([]byte("cb:"), txInfo...), 1, nil
			},
		}); err != nil {
			t.Fatalf("RewriteV2TransactionInfos with CanExpireV2Tail BeforePublish: %v", err)
		}
		if !sawRewriteCb {
			t.Fatal("expected RewriteV2TransactionInfos BeforePublish callback to fire")
		}
	})

	// P2-5: Concurrent readers observing V2Coverage() / AncientCount() during
	// AdvanceExpiredV2Range MUST NEVER observe Ancients() lagging behind coverage!
	t.Run("directTailInstallationAtomicHeadAndCoverage", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		stop := make(chan struct{})
		raceErr := make(chan error, 1)
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						cov := f.V2Coverage()
						head, err := f.Ancients()
						if err != nil {
							select {
							case raceErr <- err:
							default:
							}
							return
						}
						if head < cov {
							select {
							case raceErr <- fmt.Errorf("inconsistent direct tail publication: V2Coverage()=%d > Ancients()=%d", cov, head):
							default:
							}
							return
						}
						cnt, err := f.AncientCount("bodies")
						if err != nil {
							select {
							case raceErr <- err:
							default:
							}
							return
						}
						head2, _ := f.Ancients()
						if head2 < cnt {
							select {
							case raceErr <- fmt.Errorf("inconsistent direct tail publication: AncientCount()=%d > Ancients()=%d", cnt, head2):
							default:
							}
							return
						}
					}
				}
			}()
		}
		for seg := uint64(0); seg < 12; seg++ {
			if err := f.AdvanceExpiredV2Range(seg*8, (seg+1)*8); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("AdvanceExpiredV2Range(%d,%d): %v", seg*8, (seg+1)*8, err)
			}
		}
		close(stop)
		wg.Wait()
		select {
		case err := <-raceErr:
			t.Fatal(err)
		default:
		}
	})

	// P2-6: advanceHead() MUST reject shard rollover past math.MaxUint16 instead
	// of wrapping 16-bit indexEntry.filenum to 0!
	t.Run("advanceHeadRejectsUint16Overflow", func(t *testing.T) {
		dir := t.TempDir()
		tbl, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024*1024, freezerTableConfig{noSnappy: true, prunable: true}, false)
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Close()
		tbl.headId = math.MaxUint16
		err = tbl.advanceHead()
		if err == nil || !strings.Contains(err.Error(), "16-bit index encoding") {
			t.Fatalf("advanceHead at MaxUint16 err=%v, want 16-bit index encoding overflow error", err)
		}
		if tbl.headId != math.MaxUint16 {
			t.Fatalf("headId mutated on rejected rollover: got %d, want %d", tbl.headId, math.MaxUint16)
		}
		if _, statErr := os.Stat(filepath.Join(dir, "bodies.65536.rdat")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("rejected rollover should not create bodies.65536.rdat: statErr=%v", statErr)
		}
	})
}

func TestRound20_PayloadReconciliationVirtualTailAndCrossTableHeadBelowTailNonDestructive(t *testing.T) {
	// Exact R19-P1-2 counterexample 1: raw table with 8 x 4-byte rows,
	// virtualTail=4 (32B shard, 54B index). Corrupt the 8 index end offsets to
	// monotonically increasing 4, 8, 12, 36, 40, 44, 48, 52. Both NewFreezer and
	// direct newTable MUST reject non-destructively without truncating the 32B
	// data shard, index, or metadata!
	t.Run("danglingIndexReconciliationBelowVirtualTailNonDestructive", func(t *testing.T) {
		rawCfg := map[string]TableConfig{
			"bodies": {NoSnappy: true, Prunable: true},
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, rawCfg)
		if err != nil {
			t.Fatalf("NewFreezer: %v", err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				var row [4]byte
				binary.BigEndian.PutUint32(row[:], uint32(n+1))
				if err := op.AppendRaw("bodies", n, row[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(4); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		idxPath := filepath.Join(dir, "bodies.ridx")
		dataPath := filepath.Join(dir, "bodies.0000.rdat")
		metaPath := filepath.Join(dir, "bodies.meta")

		// Rewrite index end offsets to 4, 8, 12, 36, 40, 44, 48, 52 (header unchanged).
		var idxBuf []byte
		var hdr indexEntry
		idxBuf = hdr.append(idxBuf)
		for _, off := range []uint32{4, 8, 12, 36, 40, 44, 48, 52} {
			e := indexEntry{filenum: 0, offset: off}
			idxBuf = e.append(idxBuf)
		}
		if err := os.WriteFile(idxPath, idxBuf, 0644); err != nil {
			t.Fatal(err)
		}
		idxBefore, err := os.ReadFile(idxPath)
		if err != nil {
			t.Fatal(err)
		}
		dataBefore, err := os.ReadFile(dataPath)
		if err != nil {
			t.Fatal(err)
		}
		metaBefore, err := os.ReadFile(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		if len(dataBefore) != 32 {
			t.Fatalf("precondition shard len=%d, want 32", len(dataBefore))
		}

		for _, ro := range []bool{false, true} {
			if bad, err := NewFreezer(dir, "", ro, 1024*1024, rawCfg); err == nil {
				_ = bad.Close()
				t.Fatalf("NewFreezer(ro=%v) accepted dangling index crossing virtualTail=4", ro)
			}
			if badTbl, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024*1024, freezerTableConfig{noSnappy: true, prunable: true}, ro); err == nil {
				_ = badTbl.Close()
				t.Fatalf("newTable(ro=%v) accepted dangling index crossing virtualTail=4", ro)
			}
		}
		dataAfter, _ := os.ReadFile(dataPath)
		idxAfter, _ := os.ReadFile(idxPath)
		metaAfter, _ := os.ReadFile(metaPath)
		if !bytes.Equal(dataBefore, dataAfter) {
			t.Fatalf("bodies.0000.rdat mutated on rejected virtualTail open (before=%d after=%d)", len(dataBefore), len(dataAfter))
		}
		if !bytes.Equal(idxBefore, idxAfter) {
			t.Fatal("bodies.ridx mutated on rejected virtualTail open")
		}
		if !bytes.Equal(metaBefore, metaAfter) {
			t.Fatal("bodies.meta mutated on rejected virtualTail open")
		}
	})

	// Exact R19-P1-2 counterexample 2: cross-table repair with bodies(head=8, tail=0),
	// state_roots(head=8, tail=4), tx_infos(head=2, tail=0). Global f.repair()
	// MUST reject head(2) < prunedTail(4) BEFORE truncating bodies!
	t.Run("crossTableRepairHeadBelowPrunedTailNonDestructive", func(t *testing.T) {
		cfgs := map[string]TableConfig{
			"bodies":      {NoSnappy: true, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
			"tx_infos":    {NoSnappy: true, Prunable: true},
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, cfgs)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				var root [32]byte
				binary.BigEndian.PutUint64(root[:8], n)
				if err := op.AppendRaw("state_roots", n, root[:]); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Advance ONLY state_roots virtualTail to 4 and truncate ONLY tx_infos head to 2.
		if err := f.tables["state_roots"].truncateTail(4); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.tables["tx_infos"].truncateHead(2); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		bodiesIdxBefore, err := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
		if err != nil {
			t.Fatal(err)
		}
		bodiesDataBefore, err := os.ReadFile(filepath.Join(dir, "bodies.0000.rdat"))
		if err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, cfgs); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer accepted impossible cross-table head(2) < prunedTail(4)")
		} else if !strings.Contains(err.Error(), "below maximum hidden tail") {
			t.Fatalf("unexpected error: %v, want below maximum hidden tail", err)
		}
		bodiesIdxAfter, _ := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
		bodiesDataAfter, _ := os.ReadFile(filepath.Join(dir, "bodies.0000.rdat"))
		if !bytes.Equal(bodiesIdxBefore, bodiesIdxAfter) || !bytes.Equal(bodiesDataBefore, bodiesDataAfter) {
			t.Fatal("global f.repair() mutated healthy bodies table before rejecting head < prunedTail!")
		}
	})
}

func TestRound20_SameBoundsTxInfoManifestReplacementPreservesUnresolvedState(t *testing.T) {
	// Exact R19-P1-3 counterexample:
	//   1. Directly publish uncompacted [0,8).
	//   2. Rewrite tx_infos payloads; allow replacement manifest rename to succeed
	//      and fail post-rename syncDir(manifests).
	//   3. Restore filesystem.
	//   4. Direct MigrateV2([8,16)), ExpireV2Tail(8), CanExpireV2Tail(8),
	//      AdvanceExpiredV2Range(8,16), CanAdvanceExpiredV2Range(8,16) MUST ALL
	//      reject with ErrUnresolvedV2Publication WITHOUT clearing pending state!
	//   5. Retrying RewriteV2TransactionInfos reconciles and installs the rewritten
	//      [0,8) segment; THEN MigrateV2([8,16)) succeeds and BOTH live and reopened
	//      instances read identical rewritten tx_infos[0]!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	directSource := func(kind string, num uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(num), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("orig-tx-%d", num)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], num)
			return r[:], nil
		}
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    8,
		Source:        directSource,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("seed direct [0,8): %v", err)
	}

	origAtomic := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomic }()
	manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
	postRenameErr := errors.New("injected post-rename manifests dir sync failure on rewrite")
	atomicRenameSyncDir = func(name string) error {
		if filepath.Clean(name) == manifestsDir {
			return postRenameErr
		}
		return origAtomic(name)
	}
	transform := func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
		return append([]byte("rewritten:"), txInfo...), 1, nil
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, postRenameErr) {
		_ = f.Close()
		t.Fatalf("RewriteV2TransactionInfos err=%v, want %v", err, postRenameErr)
	}
	atomicRenameSyncDir = origAtomic

	if !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatal("expected HasUnresolvedV2Publication() == true after post-rename rewrite sync failure")
	}

	// Direct MigrateV2([8,16)) MUST reject with ErrUnresolvedV2Publication and
	// MUST NOT clear pending state!
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    16,
		Source:        directSource,
	}); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("direct MigrateV2([8,16)) over unresolved rewrite err=%v, want ErrUnresolvedV2Publication", err)
	}
	if !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatal("rejected direct MigrateV2 cleared pending manifest rewrite state")
	}
	if err := f.CanExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("CanExpireV2Tail(8) over unresolved rewrite err=%v, want ErrUnresolvedV2Publication", err)
	}
	if _, _, _, err := f.ExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("ExpireV2Tail(8) over unresolved rewrite err=%v, want ErrUnresolvedV2Publication", err)
	}
	if err := f.CanAdvanceExpiredV2Range(8, 16); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("CanAdvanceExpiredV2Range(8,16) over unresolved rewrite err=%v, want ErrUnresolvedV2Publication", err)
	}
	if err := f.AdvanceExpiredV2Range(8, 16); !errors.Is(err, ErrUnresolvedV2Publication) {
		_ = f.Close()
		t.Fatalf("AdvanceExpiredV2Range(8,16) over unresolved rewrite err=%v, want ErrUnresolvedV2Publication", err)
	}
	if !f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatal("rejected operations cleared pending manifest rewrite state")
	}

	// Retry RewriteV2TransactionInfos -> reconciles [0,8) cleanly!
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err != nil {
		_ = f.Close()
		t.Fatalf("retry RewriteV2TransactionInfos: %v", err)
	}
	if f.HasUnresolvedV2Publication() {
		_ = f.Close()
		t.Fatal("expected HasUnresolvedV2Publication() == false after rewrite retry")
	}
	// Now MigrateV2([8,16)) succeeds cleanly and BOTH live and reopened read rewritten tx_infos[0]!
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		SourceHead:    16,
		Source:        directSource,
	}); err != nil {
		_ = f.Close()
		t.Fatalf("post-reconcile MigrateV2([8,16)): %v", err)
	}
	liveGot, err := f.Ancient("tx_infos", 0)
	if err != nil || string(liveGot) != "rewritten:orig-tx-0" {
		_ = f.Close()
		t.Fatalf("live tx_infos[0]=%q err=%v, want rewritten:orig-tx-0", liveGot, err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	re, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer re.Close()
	reGot, err := re.Ancient("tx_infos", 0)
	if err != nil || !bytes.Equal(liveGot, reGot) {
		t.Fatalf("reopened tx_infos[0]=%q err=%v != live %q", reGot, err, liveGot)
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

func TestRound20_CrashAtomicMetadataPreservesPreviousValidGenerationAndCleansOrphans(t *testing.T) {
	// Upgraded §5.3 crash-atomicity suite:
	// Injects faults at EVERY stage of crash-atomic metadata replacement
	// ("after_partial_write", "after_tmp_sync", "before_reopen", "before_dir_sync")
	// and captures the raw crash image INSIDE the fault hook BEFORE cleanupTmp,
	// rollback, or Close() runs. Reverting to in-place Truncate+Write immediately
	// fails "after_partial_write" because bodies.meta in crashDir would be torn.
	rawCfg := map[string]TableConfig{
		"bodies": {NoSnappy: true, Prunable: true},
	}
	stages := []struct {
		name               string
		expectPrevMeta     bool
		expectOrphanTmp    bool
		expectRenamedDirty bool
	}{
		{name: "after_partial_write", expectPrevMeta: true, expectOrphanTmp: true, expectRenamedDirty: false},
		{name: "after_tmp_sync", expectPrevMeta: true, expectOrphanTmp: true, expectRenamedDirty: false},
		{name: "before_reopen", expectPrevMeta: false, expectOrphanTmp: false, expectRenamedDirty: true},
		{name: "before_dir_sync", expectPrevMeta: false, expectOrphanTmp: false, expectRenamedDirty: true},
	}

	for _, tc := range stages {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 8*1024*1024, rawCfg)
			if err != nil {
				t.Fatal(err)
			}
			// Seed 2 committed rows so the previous generation has non-trivial flushOffset=18.
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(0); n < 2; n++ {
					if err := op.AppendRaw("bodies", n, []byte(fmt.Sprintf("seed-row-%d", n))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			metaBefore, err := os.ReadFile(filepath.Join(dir, "bodies.meta"))
			if err != nil {
				_ = f.Close()
				t.Fatal(err)
			}

			origFault := freezerMetaFaultHook
			defer func() { freezerMetaFaultHook = origFault }()
			injectedErr := fmt.Errorf("injected metadata fault at %s", tc.name)
			var (
				crashDir        string
				capturedTmpBase string
				triggered       bool
			)
			freezerMetaFaultHook = func(stage, metaPath, tmpPath string, tmpFile *os.File) error {
				if stage != tc.name || filepath.Base(metaPath) != "bodies.meta" || triggered {
					return nil
				}
				triggered = true
				capturedTmpBase = filepath.Base(tmpPath)
				// Snapshot crash directory IMMEDIATELY at the crash point without
				// cleanupTmp, rollback, or Close().
				crashDir = snapshotFreezerDirForCrash(t, dir)
				return injectedErr
			}

			// Append 2 rows (committed in-memory, unsynced) and call Sync() so
			// writeValues runs directly without ModifyAncients's rollback masking
			// flushOffsetRenamedDirty.
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				for n := uint64(2); n < 4; n++ {
					if err := op.AppendRaw("bodies", n, []byte(fmt.Sprintf("new-row-%d", n))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			syncErr := f.Sync()
			freezerMetaFaultHook = origFault
			if !triggered || !errors.Is(syncErr, injectedErr) {
				f.recordRecoveryErr(injectedErr)
				_ = f.Close()
				t.Fatalf("stage=%s triggered=%v err=%v, want true/%v", tc.name, triggered, syncErr, injectedErr)
			}
			if gotDirty := f.tables["bodies"].metadata.flushOffsetRenamedDirty; gotDirty != tc.expectRenamedDirty {
				f.recordRecoveryErr(injectedErr)
				_ = f.Close()
				t.Fatalf("stage=%s flushOffsetRenamedDirty=%v, want %v", tc.name, gotDirty, tc.expectRenamedDirty)
			}
			// Do NOT run a synchronizing Close() on the live freezer; inspect the
			// independently snapshotted crash image instead.
			f.recordRecoveryErr(injectedErr)
			_ = f.Close()

			crashMeta, err := os.ReadFile(filepath.Join(crashDir, "bodies.meta"))
			if err != nil {
				t.Fatalf("stage=%s read crash bodies.meta: %v", tc.name, err)
			}
			if tc.expectPrevMeta {
				if !bytes.Equal(crashMeta, metaBefore) {
					t.Fatalf("stage=%s crash bodies.meta was mutated before rename!", tc.name)
				}
			} else {
				if bytes.Equal(crashMeta, metaBefore) {
					t.Fatalf("stage=%s crash bodies.meta did not advance after rename!", tc.name)
				}
			}
			tmpInCrash := filepath.Join(crashDir, capturedTmpBase)
			st, statErr := os.Stat(tmpInCrash)
			if tc.expectOrphanTmp {
				if statErr != nil {
					t.Fatalf("stage=%s expected orphan temp %s in crash image: %v", tc.name, capturedTmpBase, statErr)
				}
				if tc.name == "after_partial_write" && st.Size() >= int64(len(metaBefore)) {
					t.Fatalf("stage=%s temp size=%d not strictly partial (< %d)", tc.name, st.Size(), len(metaBefore))
				}
				if !isOwnedOrphanMetaTemp(capturedTmpBase, "bodies") {
					t.Fatalf("stage=%s temp filename %q does not match owned orphan pattern", tc.name, capturedTmpBase)
				}
			} else if !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("stage=%s temp file %s still present after rename: statErr=%v", tc.name, capturedTmpBase, statErr)
			}

			// Reopen the raw crash image (never cleanly rolled back or closed).
			re, err := NewFreezer(crashDir, "", false, 8*1024*1024, rawCfg)
			if err != nil {
				t.Fatalf("stage=%s reopen crash image: %v", tc.name, err)
			}
			defer re.Close()
			wantHead := uint64(4)
			if tc.expectPrevMeta {
				wantHead = 2
			}
			if head, err := re.Ancients(); err != nil || head != wantHead {
				t.Fatalf("stage=%s reopened head=%d err=%v, want %d/nil", tc.name, head, err, wantHead)
			}
			// Verify the seed rows (and committed rows post-rename) remain intact and readable.
			for n := uint64(0); n < wantHead; n++ {
				got, err := re.Ancient("bodies", n)
				wantRow := fmt.Sprintf("seed-row-%d", n)
				if n >= 2 {
					wantRow = fmt.Sprintf("new-row-%d", n)
				}
				if err != nil || string(got) != wantRow {
					t.Fatalf("stage=%s row %d=%q err=%v, want %s", tc.name, n, string(got), err, wantRow)
				}
			}
			// Any orphan temp file in crashDir MUST have been cleaned on writable open.
			if _, statErr := os.Stat(tmpInCrash); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("stage=%s orphan meta temp %s was not cleaned on reopen: statErr=%v", tc.name, capturedTmpBase, statErr)
			}
		})
	}

	// R20-P2-1 FD leak check: post-rename dir-sync failure inside newMetadata()
	// MUST deterministically close the newly reopened replacement descriptor!
	t.Run("newMetadataPostRenameSyncFailureClosesReplacementFD", func(t *testing.T) {
		dir := t.TempDir()
		origFault := freezerMetaFaultHook
		defer func() { freezerMetaFaultHook = origFault }()
		syncFail := errors.New("injected init before_dir_sync failure")
		var leakedCandidate *os.File
		freezerMetaFaultHook = func(stage, metaPath, _ string, newFile *os.File) error {
			if stage == "before_dir_sync" && filepath.Base(metaPath) == "bodies.meta" {
				leakedCandidate = newFile
				return syncFail
			}
			return nil
		}
		if _, err := NewFreezer(dir, "", false, 1024*1024, rawCfg); !errors.Is(err, syncFail) {
			t.Fatalf("NewFreezer err=%v, want %v", err, syncFail)
		}
		if leakedCandidate == nil {
			t.Fatal("expected before_dir_sync hook to capture replacement *os.File")
		}
		if _, statErr := leakedCandidate.Stat(); !errors.Is(statErr, os.ErrClosed) {
			t.Fatalf("replacement metadata FD was leaked open after newMetadata failure: Stat err=%v, want os.ErrClosed", statErr)
		}
	})

	// §5.2 tightening: directly verify tmp.Sync() barrier, final dir-sync
	// barrier, and actual OS-level reopen failure (not only fault hooks).
	t.Run("syncTmpAndSyncDirBarriersAndActualReopenFailure", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 8*1024*1024, rawCfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			return op.AppendRaw("bodies", 0, []byte("seed-0"))
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		metaBefore, err := os.ReadFile(filepath.Join(dir, "bodies.meta"))
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}

		// 1. Failing freezerMetaSyncTmp MUST abort before rename and leave canonical meta untouched.
		origSyncTmp := freezerMetaSyncTmp
		tmpSyncFail := errors.New("injected tmp.Sync failure")
		var tmpSyncCalls int
		freezerMetaSyncTmp = func(file *os.File) error {
			tmpSyncCalls++
			return tmpSyncFail
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			return op.AppendRaw("bodies", 1, []byte("row-1"))
		}); err != nil {
			freezerMetaSyncTmp = origSyncTmp
			_ = f.Close()
			t.Fatal(err)
		}
		syncErr := f.Sync()
		freezerMetaSyncTmp = origSyncTmp
		if !errors.Is(syncErr, tmpSyncFail) || tmpSyncCalls == 0 {
			f.recordRecoveryErr(tmpSyncFail)
			_ = f.Close()
			t.Fatalf("tmp.Sync barrier: calls=%d err=%v, want >0/%v", tmpSyncCalls, syncErr, tmpSyncFail)
		}
		if f.tables["bodies"].metadata.flushOffsetRenamedDirty {
			f.recordRecoveryErr(tmpSyncFail)
			_ = f.Close()
			t.Fatal("pre-rename tmp.Sync failure set flushOffsetRenamedDirty=true")
		}
		if got, err := os.ReadFile(filepath.Join(dir, "bodies.meta")); err != nil || !bytes.Equal(got, metaBefore) {
			f.recordRecoveryErr(tmpSyncFail)
			_ = f.Close()
			t.Fatalf("pre-rename tmp.Sync failure mutated canonical bodies.meta: err=%v", err)
		}

		// 2. Failing freezerMetaSyncDir MUST fail Sync() and set flushOffsetRenamedDirty=true.
		origSyncDir := freezerMetaSyncDir
		dirSyncFail := errors.New("injected freezerMetaSyncDir failure")
		var dirSyncCalls int
		freezerMetaSyncDir = func(path string) error {
			dirSyncCalls++
			return dirSyncFail
		}
		syncErr = f.Sync()
		freezerMetaSyncDir = origSyncDir
		if !errors.Is(syncErr, dirSyncFail) || dirSyncCalls == 0 {
			f.recordRecoveryErr(dirSyncFail)
			_ = f.Close()
			t.Fatalf("dir-sync barrier: calls=%d err=%v, want >0/%v", dirSyncCalls, syncErr, dirSyncFail)
		}
		if !f.tables["bodies"].metadata.flushOffsetRenamedDirty {
			f.recordRecoveryErr(dirSyncFail)
			_ = f.Close()
			t.Fatal("post-rename freezerMetaSyncDir failure did not keep flushOffsetRenamedDirty=true")
		}
		// Successful retry clears flushOffsetRenamedDirty.
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatalf("retry Sync after restoring freezerMetaSyncDir: %v", err)
		}
		if f.tables["bodies"].metadata.flushOffsetRenamedDirty {
			_ = f.Close()
			t.Fatal("flushOffsetRenamedDirty remained true after successful Sync retry")
		}

		// 3. Actual OS-level reopen failure (chmod 0000 on replaced metaPath right before os.OpenFile).
		if os.Geteuid() != 0 {
			origFault := freezerMetaFaultHook
			metaPath := filepath.Join(dir, "bodies.meta")
			defer func() {
				freezerMetaFaultHook = origFault
				_ = os.Chmod(metaPath, 0644)
			}()
			var chmodDone bool
			freezerMetaFaultHook = func(stage, p, _ string, _ *os.File) error {
				if stage == "before_reopen" && filepath.Base(p) == "bodies.meta" && !chmodDone {
					chmodDone = true
					return os.Chmod(p, 0000)
				}
				return nil
			}
			if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
				return op.AppendRaw("bodies", 2, []byte("row-2"))
			}); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			oldFD := f.tables["bodies"].metadata.file
			reopenErr := f.Sync()
			freezerMetaFaultHook = origFault
			_ = os.Chmod(metaPath, 0644)
			if reopenErr == nil || !chmodDone {
				_ = f.Close()
				t.Fatalf("actual OS reopen failure: chmodDone=%v err=%v, want true/non-nil", chmodDone, reopenErr)
			}
			if !f.tables["bodies"].metadata.flushOffsetRenamedDirty {
				_ = f.Close()
				t.Fatal("actual OS reopen failure did not set flushOffsetRenamedDirty=true")
			}
			if f.tables["bodies"].metadata.file != oldFD {
				_ = f.Close()
				t.Fatal("actual OS reopen failure overwrote m.file")
			}
			if err := f.Sync(); err != nil {
				_ = f.Close()
				t.Fatalf("recovery Sync after restoring bodies.meta permissions: %v", err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRound20_MixedRetainedDirectAdvanceAndCallbacksAndHeadTailOrderAndMissingTail(t *testing.T) {
	// R19-P2-1: AdvanceExpiredV2Range(16, 24) over retained [0,16) fails post-rename
	// during its internal expireV2TailLocked(16) step (disk {16,16}, live tail=0 cov=16,
	// no v2PendingTailAdvance). CanAdvanceExpiredV2Range(16,24) and retry
	// AdvanceExpiredV2Range(16,24) MUST complete cleanly to tail=24, cov=24, head=24!
	t.Run("mixedRetainedDirectAdvanceRecovery", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		directSource := func(kind string, num uint64) ([]byte, error) {
			switch kind {
			case "bodies":
				return auditBodyPayload(num), nil
			case "tx_infos":
				return []byte(fmt.Sprintf("tx-%d", num)), nil
			default:
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], num)
				return r[:], nil
			}
		}
		for seg := uint64(0); seg < 2; seg++ {
			if _, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 8,
				FrameBlocks:   4,
				Online:        true,
				SourceHead:    (seg + 1) * 8,
				Source:        directSource,
			}); err != nil {
				t.Fatalf("seed direct seg %d: %v", seg, err)
			}
		}

		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		tailPath := filepath.Join(v2Base, v2TailFilename)
		dirFail := errors.New("injected step-1 retained expireV2TailLocked(16) post-rename dir sync failure")
		atomicRenameSyncDir = func(name string) error {
			if filepath.Clean(name) == v2Base {
				if _, statErr := os.Stat(tailPath); statErr == nil {
					return dirFail
				}
			}
			return origAtomic(name)
		}
		if err := f.AdvanceExpiredV2Range(16, 24); !errors.Is(err, dirFail) {
			t.Fatalf("AdvanceExpiredV2Range(16,24) step-1 fail err=%v, want %v", err, dirFail)
		}
		atomicRenameSyncDir = origAtomic

		if f.V2Tail() != 0 || f.V2Coverage() != 16 || !f.HasUnresolvedV2Publication() {
			t.Fatalf("intermediate state tail=%d cov=%d unresolved=%v, want 0/16/true",
				f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
		}
		if pendActive, _, _ := f.getPendingTailAdvance(); pendActive {
			t.Fatal("precondition: expected pending direct tuple absent after step-1 retained tail failure")
		}
		if err := f.CanAdvanceExpiredV2Range(16, 24); err != nil {
			t.Fatalf("CanAdvanceExpiredV2Range(16,24) err=%v, want nil", err)
		}
		if err := f.AdvanceExpiredV2Range(16, 24); err != nil {
			t.Fatalf("retry AdvanceExpiredV2Range(16,24): %v", err)
		}
		head, headErr := f.Ancients()
		if headErr != nil || head != 24 || f.V2Tail() != 24 || f.V2Coverage() != 24 || f.HasUnresolvedV2Publication() {
			t.Fatalf("post-retry head=%d err=%v tail=%d cov=%d unresolved=%v, want 24/nil/24/24/false",
				head, headErr, f.V2Tail(), f.V2Coverage(), f.HasUnresolvedV2Publication())
		}
	})

	// R19-P2-3: Exact Codex 6-step lock-inversion regression: KeepV1 [0,16),
	// fail ExpireV2Tail(8) before rename, pause RewriteV2TransactionInfos in its
	// auditing Progress callback, concurrently enter ModifyAncients (writeLock ->
	// v2Mu.Lock), and invoke CanAdvanceExpiredV2Range + CanExpireV2Tail inside
	// Progress -> MUST complete with ZERO deadlock!
	t.Run("rewriteProgressCallbackNoLockInversionWithConcurrentModifyAncients", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}

		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()
		preRenameErr := errors.New("injected pre-rename ExpireV2Tail(8) root dir sync failure")
		v2ReconcileSyncDir = func(name string) error {
			if filepath.Clean(name) == filepath.Clean(dir) {
				return preRenameErr
			}
			return origReconcile(name)
		}
		if _, _, _, err := f.ExpireV2Tail(8); !errors.Is(err, preRenameErr) {
			t.Fatalf("pre-rename ExpireV2Tail(8) err=%v, want %v", err, preRenameErr)
		}
		v2ReconcileSyncDir = origReconcile

		progressEntered := make(chan struct{})
		releaseProgress := make(chan struct{})
		var progressOnce sync.Once
		rewriteDone := make(chan error, 1)
		go func() {
			_, rwErr := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
				MaxSegments:      1,
				ProgressInterval: time.Nanosecond,
				Progress: func(p V2TxInfoRewriteProgress) {
					if p.Stage != "auditing" {
						return
					}
					progressOnce.Do(func() {
						close(progressEntered)
						<-releaseProgress
						_ = f.CanAdvanceExpiredV2Range(16, 24)
						_ = f.CanExpireV2Tail(8)
					})
				},
				Transform: func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
					return append([]byte("noli:"), txInfo...), 1, nil
				},
			})
			rewriteDone <- rwErr
		}()

		select {
		case <-progressEntered:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for auditing Progress callback")
		}

		// Concurrently run ModifyAncients (acquires writeLock -> v2Mu.Lock to clear
		// pending publication!) while Rewrite is paused in auditing Progress!
		appendDone := make(chan error, 1)
		go func() {
			_, appErr := f.ModifyAncients(func(op AncientWriteOp) error {
				if err := op.AppendRaw("bodies", 16, auditBodyPayload(16)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", 16, []byte("tx-16")); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], 16)
				return op.AppendRaw("state_roots", 16, r[:])
			})
			appendDone <- appErr
		}()

		// Give ModifyAncients a moment to contend (or finish immediately since
		// Progress does NOT hold v2Mu.RLock!), then release Progress.
		select {
		case err := <-appendDone:
			if err != nil {
				close(releaseProgress)
				t.Fatalf("concurrent ModifyAncients failed: %v", err)
			}
			close(releaseProgress)
		case <-time.After(200 * time.Millisecond):
			close(releaseProgress)
			select {
			case err := <-appendDone:
				if err != nil {
					t.Fatalf("concurrent ModifyAncients failed: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("DEADLOCK: concurrent ModifyAncients blocked against Rewrite Progress callback!")
			}
		}

		select {
		case err := <-rewriteDone:
			if err != nil {
				t.Fatalf("RewriteV2TransactionInfos failed: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("DEADLOCK: RewriteV2TransactionInfos blocked!")
		}
	})

	// R19-P2-4: Lock-free V2Tail() MUST NEVER exceed Ancients() across BOTH clean
	// and exact-retry AdvanceExpiredV2Range installations!
	t.Run("lockFreeV2TailNeverExceedsAncientsAcrossDirectAndExactRetry", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()

		stop := make(chan struct{})
		invErr := make(chan error, 1)
		var wg sync.WaitGroup
		for g := 0; g < 4; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
						tail := f.V2Tail()
						head, err := f.Ancients()
						if err != nil {
							select {
							case invErr <- err:
							default:
							}
							return
						}
						if tail > head {
							select {
							case invErr <- fmt.Errorf("lock-free inversion: V2Tail()=%d > Ancients()=%d", tail, head):
							default:
							}
							return
						}
					}
				}
			}()
		}

		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		tailPath := filepath.Join(v2Base, v2TailFilename)
		dirFail := errors.New("injected post-rename dir sync failure for exact retry")

		for seg := uint64(0); seg < 10; seg++ {
			from, to := seg*8, (seg+1)*8
			if seg%2 == 1 {
				// Exercise the exact-retry installation path on odd segments!
				atomicRenameSyncDir = func(name string) error {
					if filepath.Clean(name) == v2Base {
						if _, statErr := os.Stat(tailPath); statErr == nil {
							return dirFail
						}
					}
					return origAtomic(name)
				}
				if err := f.AdvanceExpiredV2Range(from, to); !errors.Is(err, dirFail) {
					close(stop)
					wg.Wait()
					t.Fatalf("fail AdvanceExpiredV2Range(%d,%d) err=%v, want %v", from, to, err, dirFail)
				}
				atomicRenameSyncDir = origAtomic
			}
			if err := f.AdvanceExpiredV2Range(from, to); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("AdvanceExpiredV2Range(%d,%d): %v", from, to, err)
			}
		}
		close(stop)
		wg.Wait()
		select {
		case err := <-invErr:
			t.Fatal(err)
		default:
		}
	})

	// R19-P2-5: Missing persisted v2/tail.json when installedTail > 0 MUST reject
	// BOTH unchanged-payload and changed-payload RewriteV2TransactionInfos without
	// mutating the surviving [8,16) manifest!
	t.Run("rewriteRejectsMissingPersistedTailWhenInstalledTailNonZero", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, newTail, _, err := f.ExpireV2Tail(8); err != nil || newTail != 8 {
			t.Fatalf("ExpireV2Tail(8)=%d err=%v, want 8/nil", newTail, err)
		}
		// Remove v2/tail.json while freezer remains open with installedTail=8!
		if err := os.Remove(filepath.Join(dir, "v2", v2TailFilename)); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))
		manifestBefore, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		for _, changed := range []bool{false, true} {
			_, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
				MaxSegments: 1,
				Transform: func(number uint64, txInfo []byte, body []byte) ([]byte, uint64, error) {
					if !changed {
						return txInfo, 0, nil
					}
					return append([]byte("x:"), txInfo...), 1, nil
				},
			})
			if err == nil || !strings.Contains(err.Error(), "missing persisted V2 tail state") {
				t.Fatalf("RewriteV2TransactionInfos(changed=%v) err=%v, want missing persisted V2 tail state", changed, err)
			}
			manifestAfter, readErr := os.ReadFile(manifestPath)
			if readErr != nil {
				t.Fatal(readErr)
			}
			if !bytes.Equal(manifestBefore, manifestAfter) {
				t.Fatalf("RewriteV2TransactionInfos(changed=%v) mutated manifest [8,16) despite missing tail.json!", changed)
			}
		}
	})

	// R19-P2-2c: CanTruncateTail rejects non-prunable tables non-destructively.
	t.Run("canTruncateTailRejectsNonPrunableTable", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, map[string]TableConfig{
			"bodies":      {NoSnappy: true, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: false},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.CanTruncateTail(4); err == nil || !strings.Contains(err.Error(), "not prunable") {
			t.Fatalf("CanTruncateTail(4) err=%v, want not prunable", err)
		}
	})
}

func TestRound21_RecoveryRejectsShortEarlierShardAndNeverZeroExtends(t *testing.T) {
	// Exact R20-P1-1 counterexample:
	//   - Marked raw prunable family (bodies, tx_infos), maxTableSize=8.
	//   - 4 nonzero 4-byte rows -> shard 0 (8B) and shard 1 (8B).
	//   - Truncate bodies.0000.rdat to 4B while keeping bodies.0001.rdat (8B).
	//   - Shorten sibling tx_infos cleanly to durable head 2.
	//   - Writable reopen MUST reject shortened earlier shard bodies.0000.rdat
	//     WITHOUT zero-extending it to 8B or discarding bodies.0001.rdat!
	cfg := map[string]TableConfig{
		"bodies":   {NoSnappy: true, Prunable: true},
		"tx_infos": {NoSnappy: true, Prunable: true},
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 8, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 4; n++ {
			row := []byte{byte(0x10 + n), byte(0x20 + n), byte(0x30 + n), byte(0x40 + n)}
			if err := op.AppendRaw("bodies", n, row); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, row); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Shorten sibling tx_infos cleanly to durable head 2.
	if err := os.Truncate(filepath.Join(dir, "tx_infos.ridx"), 3*indexEntrySize); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "tx_infos.0001.rdat")); err != nil {
		t.Fatal(err)
	}
	txMetaEnc, err := rlp.EncodeToBytes(struct {
		Version uint16
		Tail    uint64
		Offset  uint64
	}{Version: freezerTableV2, Tail: 0, Offset: 3 * indexEntrySize})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "tx_infos.meta"), txMetaEnc, 0644); err != nil {
		t.Fatal(err)
	}

	// Shorten earlier shard bodies.0000.rdat from 8B to 4B while keeping shard 1 intact.
	shard0Path := filepath.Join(dir, "bodies.0000.rdat")
	if err := os.Truncate(shard0Path, 4); err != nil {
		t.Fatal(err)
	}
	shard0Before, err := os.ReadFile(shard0Path)
	if err != nil {
		t.Fatal(err)
	}
	shard1Before, err := os.ReadFile(filepath.Join(dir, "bodies.0001.rdat"))
	if err != nil {
		t.Fatal(err)
	}
	idxBefore, err := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
	if err != nil {
		t.Fatal(err)
	}
	metaBefore, err := os.ReadFile(filepath.Join(dir, "bodies.meta"))
	if err != nil {
		t.Fatal(err)
	}

	if bad, err := NewFreezer(dir, "", false, 8, cfg); err == nil {
		_ = bad.Close()
		t.Fatal("writable reopen unexpectedly succeeded with truncated earlier shard bodies.0000.rdat")
	}
	if got, err := os.ReadFile(shard0Path); err != nil || !bytes.Equal(got, shard0Before) {
		t.Fatalf("bodies.0000.rdat mutated/zero-extended on rejected open: len=%d err=%v, want %d", len(got), err, len(shard0Before))
	}
	if got, err := os.ReadFile(filepath.Join(dir, "bodies.0001.rdat")); err != nil || !bytes.Equal(got, shard1Before) {
		t.Fatalf("bodies.0001.rdat modified/removed on rejected open: len=%d err=%v", len(got), err)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "bodies.ridx")); err != nil || !bytes.Equal(got, idxBefore) {
		t.Fatal("bodies.ridx mutated on rejected earlier-shard open")
	}
	if got, err := os.ReadFile(filepath.Join(dir, "bodies.meta")); err != nil || !bytes.Equal(got, metaBefore) {
		t.Fatal("bodies.meta mutated on rejected earlier-shard open")
	}

	// Also verify direct TruncateHead(2) on a live freezer rejects extending a
	// shortened earlier shard without touching bodies.0000.rdat or bodies.ridx!
	liveDir := t.TempDir()
	lf, err := NewFreezer(liveDir, "", false, 8, map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer lf.Close()
	if _, err := lf.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 4; n++ {
			if err := op.AppendRaw("bodies", n, []byte{1, 2, 3, byte(n + 1)}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := lf.Sync(); err != nil {
		t.Fatal(err)
	}
	liveShard0 := filepath.Join(liveDir, "bodies.0000.rdat")
	if err := os.Truncate(liveShard0, 4); err != nil {
		t.Fatal(err)
	}
	liveIdxBefore, err := os.ReadFile(filepath.Join(liveDir, "bodies.ridx"))
	if err != nil {
		t.Fatal(err)
	}
	liveMetaBefore, err := os.ReadFile(filepath.Join(liveDir, "bodies.meta"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lf.TruncateHead(2); err == nil {
		t.Fatal("live TruncateHead(2) unexpectedly succeeded and zero-extended truncated earlier shard")
	}
	if st, err := os.Stat(liveShard0); err != nil || st.Size() != 4 {
		t.Fatalf("live bodies.0000.rdat size=%d err=%v, want 4 (must never zero-extend)", st.Size(), err)
	}
	if got, err := os.ReadFile(filepath.Join(liveDir, "bodies.ridx")); err != nil || !bytes.Equal(got, liveIdxBefore) {
		t.Fatalf("live bodies.ridx mutated by rejected TruncateHead(2) (early guard bypassed): err=%v", err)
	}
	if got, err := os.ReadFile(filepath.Join(liveDir, "bodies.meta")); err != nil || !bytes.Equal(got, liveMetaBefore) {
		t.Fatalf("live bodies.meta mutated by rejected TruncateHead(2) (early guard bypassed): err=%v", err)
	}
}

func TestRound21_RejectedRecoveryNeverMutatesFiles(t *testing.T) {
	// R20-P1-2A: Index corruption followed by virtual-tail payload rejection
	// must NOT mutate index or metadata on either NewFreezer or direct newTable!
	t.Run("indexCorruptionThenVirtualTailRejection", func(t *testing.T) {
		cfg := map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				if err := op.AppendRaw("bodies", n, []byte{byte(n + 1), 0xaa, 0xbb, 0xcc}); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(4); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// Exact Codex R20-P1-2A index ends: 4, 8, 12, 36, 40, 44, 48, 32.
		idx := (&indexEntry{filenum: 0, offset: 0}).append(nil)
		for _, off := range []uint32{4, 8, 12, 36, 40, 44, 48, 32} {
			e := indexEntry{filenum: 0, offset: off}
			idx = e.append(idx)
		}
		idxPath := filepath.Join(dir, "bodies.ridx")
		metaPath := filepath.Join(dir, "bodies.meta")
		datPath := filepath.Join(dir, "bodies.0000.rdat")
		if err := os.WriteFile(idxPath, idx, 0644); err != nil {
			t.Fatal(err)
		}
		metaBefore, err := os.ReadFile(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		datBefore, err := os.ReadFile(datPath)
		if err != nil {
			t.Fatal(err)
		}

		if bad, err := NewFreezer(dir, "", false, 1024, cfg); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer unexpectedly opened corrupt index violating virtualTail")
		}
		if got, _ := os.ReadFile(idxPath); !bytes.Equal(got, idx) {
			t.Fatal("NewFreezer mutated bodies.ridx on rejected open (R20-P1-2A)")
		}
		if got, _ := os.ReadFile(metaPath); !bytes.Equal(got, metaBefore) {
			t.Fatal("NewFreezer mutated bodies.meta on rejected open (R20-P1-2A)")
		}
		if got, _ := os.ReadFile(datPath); !bytes.Equal(got, datBefore) {
			t.Fatal("NewFreezer mutated bodies.0000.rdat on rejected open (R20-P1-2A)")
		}

		// Direct newTable must ALSO leave all files byte-for-byte intact!
		if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
			_ = tab.Close()
			t.Fatal("newTable unexpectedly opened corrupt index violating virtualTail")
		}
		if got, _ := os.ReadFile(idxPath); !bytes.Equal(got, idx) {
			t.Fatal("newTable mutated bodies.ridx on rejected open (R20-P1-2A)")
		}
		if got, _ := os.ReadFile(metaPath); !bytes.Equal(got, metaBefore) {
			t.Fatal("newTable mutated bodies.meta on rejected open (R20-P1-2A)")
		}
	})

	// R20-P1-2B: Local payload repair in bodies (recoverable head=2, own tail=0)
	// must NOT mutate bodies before global check rejects head 2 < state_roots virtualTail 4!
	t.Run("localPayloadRepairBlockedByGlobalVirtualTailRejection", func(t *testing.T) {
		cfg := map[string]TableConfig{
			"bodies":      {NoSnappy: true, Prunable: true},
			"state_roots": {NoSnappy: true, Prunable: true},
			"tx_infos":    {NoSnappy: true, Prunable: true},
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				row := []byte{byte(n + 1), 0x11, 0x22, 0x33}
				for _, kind := range []string{"bodies", "state_roots", "tx_infos"} {
					if err := op.AppendRaw(kind, n, row); err != nil {
						return err
					}
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		// Set state_roots virtualTail=4 while leaving bodies/tx_infos virtualTail=0.
		srMetaEnc, err := rlp.EncodeToBytes(struct {
			Version uint16
			Tail    uint64
			Offset  uint64
		}{Version: freezerTableV2, Tail: 4, Offset: 9 * indexEntrySize})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "state_roots.meta"), srMetaEnc, 0644); err != nil {
			t.Fatal(err)
		}
		// Rewrite bodies.ridx ends to 4, 8, 36, 40, 44, 48, 52, 56 (payload-backed head=2).
		bodiesIdx := (&indexEntry{filenum: 0, offset: 0}).append(nil)
		for _, off := range []uint32{4, 8, 36, 40, 44, 48, 52, 56} {
			e := indexEntry{filenum: 0, offset: off}
			bodiesIdx = e.append(bodiesIdx)
		}
		if err := os.WriteFile(filepath.Join(dir, "bodies.ridx"), bodiesIdx, 0644); err != nil {
			t.Fatal(err)
		}
		before := make(map[string][]byte)
		for _, fn := range []string{
			"bodies.ridx", "bodies.meta", "bodies.0000.rdat",
			"state_roots.ridx", "state_roots.meta", "state_roots.0000.rdat",
			"tx_infos.ridx", "tx_infos.meta", "tx_infos.0000.rdat",
		} {
			b, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil {
				t.Fatal(rErr)
			}
			before[fn] = b
		}

		if bad, err := NewFreezer(dir, "", false, 1024, cfg); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer unexpectedly succeeded when common head 2 < max hidden tail 4")
		}
		for fn, want := range before {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("file %s mutated on rejected global recovery (R20-P1-2B): len=%d want=%d err=%v", fn, len(got), len(want), rErr)
			}
		}
	})

	// R20-P1-2C: V2 compatibility rejection (V2 coverage 8 > live V1 head 2)
	// must NOT shorten healthy V1 siblings bodies/state_roots!
	t.Run("v2CompatibilityRejectionPreservesHealthyV1Siblings", func(t *testing.T) {
		cfg := auditTableConfigs()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, cfg)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Shorten only tx_infos to head 2 while leaving bodies/state_roots at 16.
		if err := f.tables["tx_infos"].truncateHead(2); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}

		before := make(map[string][]byte)
		for _, fn := range []string{
			"bodies.cidx", "bodies.meta", "bodies.0000.cdat",
			"state_roots.ridx", "state_roots.meta", "state_roots.0000.rdat",
		} {
			b, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil {
				t.Fatal(rErr)
			}
			before[fn] = b
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, cfg); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer unexpectedly succeeded when V2 coverage 8 exceeded live V1 head 2")
		}
		for fn, want := range before {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("healthy V1 file %s mutated on rejected V2 compatibility open (R20-P1-2C): len=%d want=%d err=%v", fn, len(got), len(want), rErr)
			}
		}
	})
}

func TestRound21_OrphanMetaCleanupPreservesLegitimateTablesAndUnrelatedFiles(t *testing.T) {
	// Exact R20-P1-3 counterexample:
	// Valid family with tables "bodies" and ".bodies.meta.tmp.archive" plus
	// unrelated files ".bodies.meta.tmp.backup" and ".bodies.meta.gtron-tmp-backup.tmp"
	// MUST ALL survive writable reopen, while genuine owned orphan
	// ".bodies.meta.gtron-tmp-987654321.tmp" IS cleaned up.
	cfg := map[string]TableConfig{
		"bodies":                   {NoSnappy: true, Prunable: true},
		".bodies.meta.tmp.archive": {NoSnappy: true, Prunable: true},
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 4; n++ {
			if err := op.AppendRaw("bodies", n, []byte(fmt.Sprintf("body-%d", n))); err != nil {
				return err
			}
			if err := op.AppendRaw(".bodies.meta.tmp.archive", n, []byte(fmt.Sprintf("arch-%d", n))); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	unrelated1 := filepath.Join(dir, ".bodies.meta.tmp.backup")
	unrelated2 := filepath.Join(dir, ".bodies.meta.gtron-tmp-backup.tmp")
	ownedOrphan := filepath.Join(dir, ".bodies.meta.gtron-tmp-987654321.tmp")
	if err := os.WriteFile(unrelated1, []byte("keep-1"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unrelated2, []byte("keep-2"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(ownedOrphan, []byte{0xc4, 0x02}, 0644); err != nil {
		t.Fatal(err)
	}

	// Reopen repeatedly to exercise Go map iteration orders across both tables.
	for iter := 0; iter < 5; iter++ {
		re, err := NewFreezer(dir, "", false, 1024, cfg)
		if err != nil {
			t.Fatalf("iter %d reopen: %v", iter, err)
		}
		if head, err := re.Ancients(); err != nil || head != 4 {
			_ = re.Close()
			t.Fatalf("iter %d head=%d err=%v, want 4/nil", iter, head, err)
		}
		for n := uint64(0); n < 4; n++ {
			if got, err := re.Ancient("bodies", n); err != nil || string(got) != fmt.Sprintf("body-%d", n) {
				_ = re.Close()
				t.Fatalf("iter %d bodies[%d]=%q err=%v", iter, n, string(got), err)
			}
			if got, err := re.Ancient(".bodies.meta.tmp.archive", n); err != nil || string(got) != fmt.Sprintf("arch-%d", n) {
				_ = re.Close()
				t.Fatalf("iter %d archive[%d]=%q err=%v", iter, n, string(got), err)
			}
		}
		if err := re.Close(); err != nil {
			t.Fatal(err)
		}
	}
	for _, fn := range []string{
		".bodies.meta.tmp.archive.ridx",
		".bodies.meta.tmp.archive.meta",
		".bodies.meta.tmp.archive.0000.rdat",
		".bodies.meta.tmp.backup",
		".bodies.meta.gtron-tmp-backup.tmp",
	} {
		if _, err := os.Stat(filepath.Join(dir, fn)); err != nil {
			t.Fatalf("legitimate/unrelated file %s was deleted by orphan cleanup: %v", fn, err)
		}
	}
	if _, err := os.Stat(ownedOrphan); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("owned orphan temp %s was not cleaned: err=%v", ownedOrphan, err)
	}
}

func TestRound21_V1ReclamationVerifiesPersistedV2StateAndMissingManifestConflict(t *testing.T) {
	// R20-P1-4A: Missing V2 segment on disk blocks MigrateV2(KeepV1=false) and TruncateTail.
	t.Run("deletedV2SegmentBlocksV1Reclamation", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		// Delete [8,16) bodies V2 segment while retaining its manifest and directory.
		segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8))
		if err := os.Remove(segPath); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err == nil {
			t.Fatal("MigrateV2(KeepV1=false) unexpectedly reclaimed V1 despite deleted V2 segment!")
		}
		if err := f.CanTruncateTail(16); err == nil {
			t.Fatal("CanTruncateTail(16) unexpectedly passed despite deleted V2 segment")
		}
		if _, err := f.TruncateTail(16); err == nil {
			t.Fatal("TruncateTail(16) unexpectedly reclaimed V1 despite deleted V2 segment")
		}
		if f.V1Tail() != 0 {
			t.Fatalf("V1Tail advanced to %d despite deleted V2 segment, want 0", f.V1Tail())
		}
	})

	// R20-P1-4B: Missing v2/tail.json after expiring [0,8) blocks V1 reclamation.
	t.Run("missingV2TailRecordBlocksV1Reclamation", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 16; n++ {
				if err := op.AppendRaw("bodies", n, auditBodyPayload(n)); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, []byte(fmt.Sprintf("tx-%d", n))); err != nil {
					return err
				}
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				if err := op.AppendRaw("state_roots", n, r[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, newTail, _, err := f.ExpireV2Tail(8); err != nil || newTail != 8 {
			t.Fatalf("ExpireV2Tail(8) newTail=%d err=%v, want 8/nil", newTail, err)
		}
		if err := os.Remove(filepath.Join(dir, "v2", v2TailFilename)); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err == nil {
			t.Fatal("MigrateV2(KeepV1=false) unexpectedly reclaimed V1 despite missing v2/tail.json")
		}
		if f.V1Tail() != 0 {
			t.Fatalf("V1Tail advanced to %d despite missing v2/tail.json, want 0", f.V1Tail())
		}
	})

	// R20-P1-4C: hasPendingManifestRewriteConflict detects a missing installed manifest.
	t.Run("missingInstalledManifestReportsPendingRewriteConflict", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		directSource := func(kind string, num uint64) ([]byte, error) {
			if kind == "bodies" {
				return auditBodyPayload(num), nil
			}
			if kind == "tx_infos" {
				return []byte(fmt.Sprintf("tx-%d", num)), nil
			}
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], num)
			return r[:], nil
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source:        directSource,
		}); err != nil {
			t.Fatal(err)
		}
		f.setPendingManifestRewrite()
		if err := os.Remove(filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))); err != nil {
			t.Fatal(err)
		}
		conflict, err := f.hasPendingManifestRewriteConflict()
		if err != nil || !conflict {
			t.Fatalf("hasPendingManifestRewriteConflict()=%v err=%v, want true/nil when installed manifest is missing", conflict, err)
		}
		if err := f.CanExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("CanExpireV2Tail(8) err=%v, want ErrUnresolvedV2Publication", err)
		}
		if _, _, _, err := f.ExpireV2Tail(8); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("ExpireV2Tail(8) err=%v, want ErrUnresolvedV2Publication", err)
		}
	})
}

func TestRound21_ReadOnlyOpenNeverModifiesMetadata(t *testing.T) {
	// R20-P2-1A: Empty table with 6B sentinel .ridx, 0B .0000.rdat, and V2
	// {virtualTail:0, flushOffset:0} opened readonly=true MUST NOT replace .meta!
	t.Run("sentinelWithZeroFlushOffsetReadOnlyDoesNotRewriteMeta", func(t *testing.T) {
		cfg := map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bodies.ridx"), make([]byte, indexEntrySize), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "bodies.0000.rdat"), nil, 0644); err != nil {
			t.Fatal(err)
		}
		metaBytes, err := rlp.EncodeToBytes(struct {
			Version uint16
			Tail    uint64
			Offset  uint64
		}{Version: freezerTableV2, Tail: 0, Offset: 0})
		if err != nil {
			t.Fatal(err)
		}
		metaPath := filepath.Join(dir, "bodies.meta")
		if err := os.WriteFile(metaPath, metaBytes, 0644); err != nil {
			t.Fatal(err)
		}
		statBefore, err := os.Stat(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		ro, err := NewFreezer(dir, "", true, 1024, cfg)
		if err != nil {
			t.Fatalf("NewFreezer readonly failed: %v", err)
		}
		if err := ro.Close(); err != nil {
			t.Fatal(err)
		}
		statAfter, err := os.Stat(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(statBefore, statAfter) {
			t.Fatal("read-only open replaced bodies.meta inode on disk!")
		}
		gotBytes, err := os.ReadFile(metaPath)
		if err != nil || !bytes.Equal(gotBytes, metaBytes) {
			t.Fatalf("read-only open modified bodies.meta bytes: got=%x want=%x err=%v", gotBytes, metaBytes, err)
		}
	})

	// R20-P2-1B: 0-byte bodies.meta with empty table opened readonly=true MUST fail
	// with errReadOnly without creating temp files or replacing bodies.meta!
	t.Run("zeroByteMetaReadOnlyRejectedWithoutMutation", func(t *testing.T) {
		cfg := map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}}
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "bodies.ridx"), make([]byte, indexEntrySize), 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "bodies.0000.rdat"), nil, 0644); err != nil {
			t.Fatal(err)
		}
		metaPath := filepath.Join(dir, "bodies.meta")
		if err := os.WriteFile(metaPath, nil, 0644); err != nil {
			t.Fatal(err)
		}
		statBefore, err := os.Stat(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		if ro, err := NewFreezer(dir, "", true, 1024, cfg); !errors.Is(err, errReadOnly) {
			if ro != nil {
				_ = ro.Close()
			}
			t.Fatalf("NewFreezer readonly on 0-byte meta err=%v, want errReadOnly", err)
		}
		if tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024, freezerTableConfig{noSnappy: true, prunable: true}, true); !errors.Is(err, errReadOnly) {
			if tab != nil {
				_ = tab.Close()
			}
			t.Fatalf("newTable readonly on 0-byte meta err=%v, want errReadOnly", err)
		}
		statAfter, err := os.Stat(metaPath)
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(statBefore, statAfter) || statAfter.Size() != 0 {
			t.Fatalf("read-only open replaced or wrote 0-byte bodies.meta: sameFile=%v size=%d", os.SameFile(statBefore, statAfter), statAfter.Size())
		}
	})
}

func TestRound21_RewriteV2MetadataOnlySyncRetryAndInPlaceTransform(t *testing.T) {
	// R20-P2-5: Metadata-only manifest commit (!segmentChanged) MUST retain and
	// retry its manifests-directory sync obligation when atomicRenameSyncDir fails!
	t.Run("metadataOnlyManifestSyncFailurePersistsAcrossRetry", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		directSource := func(kind string, num uint64) ([]byte, error) {
			if kind == "bodies" {
				return auditBodyPayload(num), nil
			}
			if kind == "tx_infos" {
				return []byte(fmt.Sprintf("same-tx-%d", num)), nil
			}
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], num)
			return r[:], nil
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source:        directSource,
		}); err != nil {
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected manifests dir sync failure on metadata-only rewrite")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return syncFail
			}
			return origAtomic(path)
		}
		identity := func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			return txInfo, 0, nil
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: identity}); !errors.Is(err, syncFail) {
			t.Fatalf("first metadata-only rewrite err=%v, want %v", err, syncFail)
		}
		// Retry while manifests-dir sync failure is STILL active: MUST FAIL!
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: identity}); !errors.Is(err, syncFail) {
			t.Fatalf("retry metadata-only rewrite while dir-sync still failing err=%v, want %v", err, syncFail)
		}
		// Restore first barrier (atomicRenameSyncDir) but fail second barrier
		// (v2ReconcileSyncDir) on retry: MUST STILL FAIL!
		atomicRenameSyncDir = origAtomic
		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()
		reconcileFail := errors.New("injected second reconcile dir sync failure on metadata-only rewrite")
		v2ReconcileSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return reconcileFail
			}
			return origReconcile(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: identity}); !errors.Is(err, reconcileFail) {
			t.Fatalf("retry metadata-only rewrite while second barrier failing err=%v, want %v", err, reconcileFail)
		}
		// Restore second barrier and retry: MUST succeed and discharge obligation!
		v2ReconcileSyncDir = origReconcile
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: identity}); err != nil {
			t.Fatalf("final metadata-only rewrite retry err=%v, want nil", err)
		}
		if f.v2RewriteManifestsSyncPending.Load() {
			t.Fatal("v2RewriteManifestsSyncPending remained true after successful retry")
		}
		// Independently decode persisted manifest from disk and verify TxInfoIDsCompacted=true.
		rawManifest, err := os.ReadFile(filepath.Join(manifestsDir, v2ManifestName(0, 8)))
		if err != nil {
			t.Fatalf("read persisted manifest: %v", err)
		}
		var decoded v2Manifest
		if err := json.Unmarshal(rawManifest, &decoded); err != nil {
			t.Fatalf("decode persisted manifest: %v", err)
		}
		if !decoded.TxInfoIDsCompacted {
			t.Fatalf("persisted manifest TxInfoIDsCompacted=false after metadata-only rewrite")
		}
	})

	// R20-P2-6: In-place mutation of txInfo slice inside Transform MUST be
	// detected as segmentChanged=true and persisted to a rewritten segment!
	t.Run("inPlaceTransformMutationIsDetectedAndPersisted", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		directSource := func(kind string, num uint64) ([]byte, error) {
			if kind == "bodies" {
				return auditBodyPayload(num), nil
			}
			if kind == "tx_infos" {
				return []byte(fmt.Sprintf("orig-tx-%d", num)), nil
			}
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], num)
			return r[:], nil
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    8,
			Source:        directSource,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		res, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				txInfo[0] = 'X'
				return txInfo, 0, nil
			},
		})
		if err != nil {
			_ = f.Close()
			t.Fatalf("in-place RewriteV2TransactionInfos: %v", err)
		}
		if res.RewrittenSegments != 1 {
			_ = f.Close()
			t.Fatalf("RewrittenSegments=%d, want 1 (in-place mutation was missed!)", res.RewrittenSegments)
		}
		if got, err := f.Ancient("tx_infos", 0); err != nil || string(got) != "Xrig-tx-0" {
			_ = f.Close()
			t.Fatalf("live tx_infos[0]=%q err=%v, want Xrig-tx-0", string(got), err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		re, err := NewFreezer(dir, "", true, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer re.Close()
		if got, err := re.Ancient("tx_infos", 0); err != nil || string(got) != "Xrig-tx-0" {
			t.Fatalf("reopened tx_infos[0]=%q err=%v, want Xrig-tx-0", string(got), err)
		}
	})
}

func TestRound21_OversizedRowOffsetLimitAndSizeAccounting(t *testing.T) {
	// R20-P2-7A: Reject encoded end offsets > math.MaxUint32 before buffering.
	t.Run("rejectsUint32OffsetOverflow", func(t *testing.T) {
		if err := checkFreezerIndexEndOffset("bodies", 0, 1<<32); err == nil {
			t.Fatal("checkFreezerIndexEndOffset(0, 1<<32) unexpectedly succeeded")
		}
		if err := checkFreezerIndexEndOffset("bodies", math.MaxUint32, 1); err == nil {
			t.Fatal("checkFreezerIndexEndOffset(MaxUint32, 1) unexpectedly succeeded")
		}
		if err := checkFreezerIndexEndOffset("bodies", 0, math.MaxUint32); err != nil {
			t.Fatalf("checkFreezerIndexEndOffset(0, MaxUint32) failed: %v", err)
		}
		dir := t.TempDir()
		tab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), math.MaxUint32, freezerTableConfig{noSnappy: true, prunable: true}, false)
		if err != nil {
			t.Fatal(err)
		}
		defer tab.Close()
		// Seed 1 row so batch.curItem > itemOffset (resetEmptyHeadForAppend does not run).
		seedBatch := tab.newBatch()
		if err := seedBatch.AppendRaw(0, []byte{0x01}); err != nil {
			t.Fatal(err)
		}
		if err := seedBatch.commit(); err != nil {
			t.Fatal(err)
		}
		tab.headBytes = int64(math.MaxUint32) + 1
		batch := tab.newBatch()
		if err := batch.appendItem(nil); err == nil {
			t.Fatal("appendItem with headBytes > MaxUint32 unexpectedly succeeded")
		}
		if len(batch.indexBuffer) != 0 || batch.curItem != 1 {
			t.Fatalf("rejected appendItem mutated batch: indexLen=%d curItem=%d", len(batch.indexBuffer), batch.curItem)
		}

		// §5.1 tightening: directly exercise the initial pre-rollover oversized-item
		// guard using maxFreezerIndexEndOffset so removing line 168 cannot survive
		// by letting shard rollover commit buffered items first.
		origLimit := maxFreezerIndexEndOffset
		maxFreezerIndexEndOffset = 64
		defer func() { maxFreezerIndexEndOffset = origLimit }()
		tab2, err := newTable(t.TempDir(), "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 64, freezerTableConfig{noSnappy: true, prunable: true}, false)
		if err != nil {
			t.Fatal(err)
		}
		defer tab2.Close()
		b0 := tab2.newBatch()
		if err := b0.AppendRaw(0, bytes.Repeat([]byte{0x11}, 10)); err != nil {
			t.Fatal(err)
		}
		if err := b0.commit(); err != nil {
			t.Fatal(err)
		}
		b1 := tab2.newBatch()
		eagerCalled := false
		b1.beforeEagerCommit = func() error {
			eagerCalled = true
			return nil
		}
		if err := b1.AppendRaw(1, bytes.Repeat([]byte{0x22}, 10)); err != nil {
			t.Fatal(err)
		}
		if err := b1.appendItem(bytes.Repeat([]byte{0x33}, 65)); err == nil {
			t.Fatal("oversized item (> maxFreezerIndexEndOffset) unexpectedly succeeded")
		}
		if eagerCalled {
			t.Fatal("oversized item triggered beforeEagerCommit rollover before failing!")
		}
		if tab2.headId != 0 || tab2.items.Load() != 1 || len(b1.dataBuffer) != 10 {
			t.Fatalf("oversized item triggered rollover/commit: headId=%d items=%d bufLen=%d, want 0/1/10",
				tab2.headId, tab2.items.Load(), len(b1.dataBuffer))
		}
	})

	// R20-P2-7B: Exact Codex counterexample — maxTableSize=16, 128B row 0 + 1B row 1,
	// TruncateTail(1) without pruning MUST report VisibleSize=19, HiddenSize=128 (never ~16 EiB!).
	t.Run("oversizedHiddenShardNeverUnderflowsVisibleSize", func(t *testing.T) {
		cfg := map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 16, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 0, bytes.Repeat([]byte{0xaa}, 128)); err != nil {
				return err
			}
			if err := op.AppendRaw("bodies", 1, []byte{0xbb}); err != nil {
				return err
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(1); err != nil {
			t.Fatal(err)
		}
		sz, err := f.AncientSize("bodies")
		if err != nil {
			t.Fatal(err)
		}
		// 1 visible data byte + 18 index bytes (3 index entries) = 19 bytes.
		if sz != 19 {
			t.Fatalf("AncientSize(\"bodies\")=%d, want 19 (must not underflow uint64)", sz)
		}
		stats, err := f.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if len(stats.Tables) != 1 || stats.Tables[0].VisibleSize != 19 || stats.Tables[0].HiddenSize != 128 {
			t.Fatalf("TableStats=%+v, want VisibleSize=19 HiddenSize=128", stats.Tables)
		}

		// Also test multi-shard hidden prefix: append 64B (shard 2) and 10B (shard 3),
		// hide rows 0..2 -> shards 0 (128B) + 1 (1B) + 2 (64B) hidden = 193B, visible = 10B + 30B index = 40B.
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 2, bytes.Repeat([]byte{0xcc}, 64)); err != nil {
				return err
			}
			if err := op.AppendRaw("bodies", 3, bytes.Repeat([]byte{0xdd}, 10)); err != nil {
				return err
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(3); err != nil {
			t.Fatal(err)
		}
		stats, err = f.Stats()
		if err != nil {
			t.Fatal(err)
		}
		if stats.Tables[0].HiddenSize != 193 || stats.Tables[0].VisibleSize != 40 {
			t.Fatalf("multi-shard TableStats=%+v, want VisibleSize=40 HiddenSize=193", stats.Tables[0])
		}
	})
}

func TestRound22_ZeroHeadSiblingRejectedWithoutMutatingHealthyV1(t *testing.T) {
	// Exact R21-P1-1 counterexample:
	//   - bodies=16, state_roots=16, tx_infos=0 (or tx_infos=4, hidden=4), V2 cov=8,
	//     KeepV1=true, v1-tables.json present.
	//   - Writable NewFreezer MUST reject without promoting direct V2 or truncating
	//     healthy sibling tables bodies/state_roots!
	for _, tc := range []struct {
		name         string
		txTruncateTo uint64
		hiddenTail   uint64
	}{
		{name: "zeroHeadSibling", txTruncateTo: 0, hiddenTail: 0},
		{name: "shortenedHiddenMatchingSibling", txTruncateTo: 4, hiddenTail: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := auditTableConfigs()
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, cfg)
			if err != nil {
				t.Fatal(err)
			}
			auditSeedFreezerV1(t, f, 16)
			if _, err := f.MigrateV2(V2MigrationOptions{
				Tables:        []string{"bodies", "tx_infos", "state_roots"},
				SegmentBlocks: 8,
				FrameBlocks:   4,
				MaxSegments:   1,
				Online:        true,
				KeepV1:        true,
			}); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if tc.hiddenTail > 0 {
				if _, err := f.TruncateTail(tc.hiddenTail); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
			}
			if err := f.tables["tx_infos"].truncateHead(tc.txTruncateTo); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}

			before := make(map[string][]byte)
			for _, fn := range []string{
				"bodies.cidx", "bodies.meta", "bodies.0000.cdat",
				"state_roots.ridx", "state_roots.meta", "state_roots.0000.rdat",
			} {
				b, rErr := os.ReadFile(filepath.Join(dir, fn))
				if rErr != nil {
					t.Fatal(rErr)
				}
				before[fn] = b
			}

			if bad, err := NewFreezer(dir, "", false, 1024*1024, cfg); err == nil {
				_ = bad.Close()
				t.Fatalf("%s: NewFreezer unexpectedly succeeded and promoted direct V2 over healthy V1 siblings!", tc.name)
			}
			for fn, want := range before {
				got, rErr := os.ReadFile(filepath.Join(dir, fn))
				if rErr != nil || !bytes.Equal(got, want) {
					t.Fatalf("%s: healthy V1 file %s mutated on rejected open: len=%d want=%d err=%v", tc.name, fn, len(got), len(want), rErr)
				}
			}
		})
	}

	// §5.1 tightening: durable-head vs simulated-head divergence — all three
	// tables have durableItems=16, hidden=0, V2 cov=8, and truncated .0000.*dat
	// so simItems == simHidden == 0 while durableItems == 16 != 0. Writable open
	// MUST reject without promoting direct V2 or rewinding index/meta files!
	t.Run("durableHeadVsSimulatedHeadDivergenceRejected", func(t *testing.T) {
		cfg := auditTableConfigs()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, cfg)
		if err != nil {
			t.Fatal(err)
		}
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		for _, dat := range []string{"bodies.0000.cdat", "tx_infos.0000.cdat", "state_roots.0000.rdat"} {
			if err := os.Truncate(filepath.Join(dir, dat), 0); err != nil {
				t.Fatal(err)
			}
		}
		before := make(map[string][]byte)
		for _, fn := range []string{
			"bodies.cidx", "bodies.meta",
			"tx_infos.cidx", "tx_infos.meta",
			"state_roots.ridx", "state_roots.meta",
		} {
			b, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil {
				t.Fatal(rErr)
			}
			before[fn] = b
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, cfg); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer unexpectedly promoted direct V2 when durableItems=16 diverged from simItems=0!")
		}
		for fn, want := range before {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("durable-vs-simulated rejection mutated %s: len=%d want=%d err=%v", fn, len(got), len(want), rErr)
			}
		}
	})
}

func TestRound22_V1ReclamationRejectsGeometryMismatchAndFrameCorruption(t *testing.T) {
	// Exact R21-P1-2 counterexamples:
	//   (a) Manifest frame_blocks edited 4 -> 2 while filenames/sizes/inodes match.
	//   (b) Same-size in-place compressed frame corruption (1-bit flip) in [8,16) bodies.
	// Both MUST fail MigrateV2(KeepV1=false), CanTruncateTail(16), and TruncateTail(16),
	// leaving V1 tail at 0 with all 16 V1 rows intact.
	setup := func(t *testing.T) (string, *Freezer) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		return dir, f
	}

	t.Run("manifestFrameBlocksMismatchBlocksV1Reclamation", func(t *testing.T) {
		dir, f := setup(t)
		manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		m.FrameBlocks = 2
		mutated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, mutated, 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err == nil {
			t.Fatal("MigrateV2(KeepV1=false) reclaimed V1 despite manifest frame_blocks mismatch!")
		}
		if err := f.CanTruncateTail(16); err == nil {
			t.Fatal("CanTruncateTail(16) passed despite manifest frame_blocks mismatch!")
		}
		if _, err := f.TruncateTail(16); err == nil {
			t.Fatal("TruncateTail(16) reclaimed V1 despite manifest frame_blocks mismatch!")
		}
		if f.V1Tail() != 0 {
			t.Fatalf("V1Tail=%d, want 0", f.V1Tail())
		}
	})

	t.Run("sameSizeInPlaceFrameCorruptionBlocksV1Reclamation", func(t *testing.T) {
		dir, f := setup(t)
		segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8))
		stBefore, err := os.Stat(segPath)
		if err != nil {
			t.Fatal(err)
		}
		fh, err := os.OpenFile(segPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		off := stBefore.Size() - 1
		if _, err := fh.ReadAt(b[:], off); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		b[0] ^= 0xff
		if _, err := fh.WriteAt(b[:], off); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		stAfter, err := os.Stat(segPath)
		if err != nil || stAfter.Size() != stBefore.Size() || !os.SameFile(stBefore, stAfter) {
			t.Fatalf("precondition: expected same size & inode after in-place flip, before=%d after=%d same=%v err=%v",
				stBefore.Size(), stAfter.Size(), os.SameFile(stBefore, stAfter), err)
		}

		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err == nil {
			t.Fatal("MigrateV2(KeepV1=false) reclaimed V1 despite same-size in-place compressed frame corruption!")
		}
		if err := f.CanTruncateTail(16); err == nil {
			t.Fatal("CanTruncateTail(16) passed despite same-size in-place compressed frame corruption!")
		}
		if _, err := f.TruncateTail(16); err == nil {
			t.Fatal("TruncateTail(16) reclaimed V1 despite same-size in-place compressed frame corruption!")
		}
		if f.V1Tail() != 0 {
			t.Fatalf("V1Tail=%d, want 0", f.V1Tail())
		}
	})
}

func TestRound22_IndependentPruneTailFilesVerifiesPersistedV2(t *testing.T) {
	// Exact R21-P1-3 counterexample:
	//   1. Publish two V2 segments [0,16) while retaining V1.
	//   2. Call TruncateTail(16) while all V2 files are intact.
	//   3. Remove [8,16) bodies V2 segment while freezer stays open.
	//   4. Independent PruneTailFiles() MUST fail and preserve all V1 index/payload files!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.TruncateTail(16); err != nil {
		t.Fatalf("TruncateTail(16) with intact V2: %v", err)
	}
	before := make(map[string][]byte)
	for _, fn := range []string{
		"bodies.cidx", "bodies.0000.cdat",
		"tx_infos.cidx", "tx_infos.0000.cdat",
		"state_roots.ridx", "state_roots.0000.rdat",
	} {
		b, rErr := os.ReadFile(filepath.Join(dir, fn))
		if rErr != nil {
			t.Fatal(rErr)
		}
		before[fn] = b
	}
	segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8))
	if err := os.Remove(segPath); err != nil {
		t.Fatal(err)
	}
	if _, err := f.PruneTailFiles(); err == nil {
		t.Fatal("independent PruneTailFiles() succeeded and destroyed V1 despite deleted [8,16) V2 bodies segment!")
	}
	for fn, want := range before {
		got, rErr := os.ReadFile(filepath.Join(dir, fn))
		if rErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("V1 file %s mutated by rejected PruneTailFiles(): len=%d want=%d err=%v", fn, len(got), len(want), rErr)
		}
	}
	if f.tables["bodies"].itemOffset.Load() != 0 {
		t.Fatalf("bodies physical itemOffset=%d, want 0", f.tables["bodies"].itemOffset.Load())
	}

	// §5.1 tightening: partial-shard pruning (only leading shards superseded while
	// later shards remain live) MUST verify persisted V2 for [0,8) before unlinking!
	t.Run("partialShardPruningVerifiesPersistedV2", func(t *testing.T) {
		pDir := t.TempDir()
		pf, err := NewFreezer(pDir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer pf.Close()
		auditSeedFreezerV1(t, pf, 16)
		if _, err := pf.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := pf.TruncateTail(8); err != nil {
			t.Fatal(err)
		}
		// state_roots is 32B/row with maxTableSize=128 -> 4 rows/shard (shards 0000, 0001 cover [0,8), 0002, 0003 cover [8,16)).
		shard0Before, err := os.ReadFile(filepath.Join(pDir, "state_roots.0000.rdat"))
		if err != nil {
			t.Fatal(err)
		}
		shard1Before, err := os.ReadFile(filepath.Join(pDir, "state_roots.0001.rdat"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(pDir, "v2", "state_roots", v2SegmentName(0, 8))); err != nil {
			t.Fatal(err)
		}
		if _, err := pf.PruneTailFiles(); err == nil {
			t.Fatal("partial-shard PruneTailFiles succeeded despite missing V2 [0,8) state_roots segment!")
		}
		if got, err := os.ReadFile(filepath.Join(pDir, "state_roots.0000.rdat")); err != nil || !bytes.Equal(got, shard0Before) {
			t.Fatalf("state_roots.0000.rdat mutated/unlinked: err=%v", err)
		}
		if got, err := os.ReadFile(filepath.Join(pDir, "state_roots.0001.rdat")); err != nil || !bytes.Equal(got, shard1Before) {
			t.Fatalf("state_roots.0001.rdat mutated/unlinked: err=%v", err)
		}
	})

	// §5.1 tightening: pending append reset (itemOffset == items && headBytes > 0
	// after a post-rename compaction dir-sync failure) MUST verify persisted V2
	// integrity in ModifyAncients BEFORE resetEmptyHeadForAppend truncates head!
	t.Run("pendingAppendResetVerifiesPersistedV2", func(t *testing.T) {
		rDir := t.TempDir()
		rf, err := NewFreezer(rDir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer rf.Close()
		auditSeedFreezerV1(t, rf, 16)
		if _, err := rf.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := rf.TruncateTail(16); err != nil {
			t.Fatal(err)
		}
		origSyncDir := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSyncDir }()
		dirFail := errors.New("injected post-rename index compaction sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(rDir) {
				return dirFail
			}
			return origSyncDir(path)
		}
		if _, err := rf.PruneTailFiles(); !errors.Is(err, dirFail) {
			t.Fatalf("PruneTailFiles err=%v, want %v", err, dirFail)
		}
		atomicRenameSyncDir = origSyncDir

		// Verify precondition: at least one table compacted to sentinel index (itemOffset==items==16)
		// while still retaining surviving head shard bytes (headBytes > 0).
		if rf.tables["bodies"].itemOffset.Load() != 16 && rf.tables["state_roots"].itemOffset.Load() != 16 && rf.tables["tx_infos"].itemOffset.Load() != 16 {
			t.Fatal("precondition failed: no table compacted to itemOffset=16")
		}
		// Snapshot surviving pre-prune head shards.
		headBefore := make(map[string][]byte)
		for _, fn := range []string{"bodies.0000.cdat", "tx_infos.0000.cdat", "state_roots.0000.rdat"} {
			b, rErr := os.ReadFile(filepath.Join(rDir, fn))
			if rErr != nil {
				t.Fatal(rErr)
			}
			if len(b) == 0 {
				t.Fatalf("precondition failed: %s already truncated", fn)
			}
			headBefore[fn] = b
		}
		// Remove V2 [8,16) bodies segment, then attempt ModifyAncients(row 16).
		if err := os.Remove(filepath.Join(rDir, "v2", "bodies", v2SegmentName(8, 8))); err != nil {
			t.Fatal(err)
		}
		if _, err := rf.ModifyAncients(func(op AncientWriteOp) error {
			if err := op.AppendRaw("bodies", 16, auditBodyPayload(16)); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", 16, []byte("tx-16")); err != nil {
				return err
			}
			var sr [32]byte
			binary.BigEndian.PutUint64(sr[:8], 16)
			return op.AppendRaw("state_roots", 16, sr[:])
		}); err == nil {
			t.Fatal("ModifyAncients unexpectedly succeeded and truncated pre-prune head shard despite missing V2 [8,16)!")
		}
		for fn, want := range headBefore {
			got, rErr := os.ReadFile(filepath.Join(rDir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("pre-prune head shard %s mutated on rejected ModifyAncients: len=%d want=%d err=%v", fn, len(got), len(want), rErr)
			}
		}
	})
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

func TestRound22_RewriteRetryFailsWhenInstalledManifestMissing(t *testing.T) {
	// Exact R21-P2-4 counterexample:
	//   - Publish single uncompacted segment [0,8).
	//   - Fail changed-payload RewriteV2TransactionInfos post-rename (dir sync).
	//   - Delete the sole manifest [0,8) while preserving v2/manifests/.
	//   - Restore dir sync and retry RewriteV2TransactionInfos -> MUST FAIL (never nil!).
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
			return []byte(fmt.Sprintf("orig-tx-%d", n)), nil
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
		SourceHead:    8,
		Source:        directSrc,
	}); err != nil {
		t.Fatal(err)
	}

	origAtomic := atomicRenameSyncDir
	defer func() { atomicRenameSyncDir = origAtomic }()
	manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
	syncFail := errors.New("injected rewrite manifests sync failure")
	atomicRenameSyncDir = func(path string) error {
		if filepath.Clean(path) == manifestsDir {
			return syncFail
		}
		return origAtomic(path)
	}
	transform := func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
		return append([]byte("rw-"), txInfo...), 0, nil
	}
	if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, syncFail) {
		t.Fatalf("first rewrite err=%v, want %v", err, syncFail)
	}
	// Delete the sole manifest file while keeping v2/manifests directory.
	if err := os.Remove(filepath.Join(manifestsDir, v2ManifestName(0, 8))); err != nil {
		t.Fatal(err)
	}
	atomicRenameSyncDir = origAtomic
	if res, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err == nil {
		t.Fatalf("rewrite retry unexpectedly returned nil (res=%+v) despite missing installed manifest [0,8)!", res)
	}
	if !f.HasUnresolvedV2Publication() {
		t.Fatal("HasUnresolvedV2Publication cleared despite missing installed manifest")
	}
}

func TestRound22_OfflineMigrateReloadRejectsCoverageRegression(t *testing.T) {
	// Exact R21-P2-5 counterexample:
	//   - Seed V1 [0,16), online migrate two 8-row segments with KeepV1=false.
	//   - Remove final [8,16) manifest while keeping freezer open.
	//   - Invoke offline MigrateV2 -> MUST fail and preserve live coverage=16 & readable rows [8,16)!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		KeepV1:        false,
	}); err != nil {
		t.Fatal(err)
	}
	if f.V2Coverage() != 16 || f.V1Tail() != 16 {
		t.Fatalf("precondition cov=%d v1Tail=%d, want 16/16", f.V2Coverage(), f.V1Tail())
	}
	if err := os.Remove(filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))); err != nil {
		t.Fatal(err)
	}
	if res, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        false,
		KeepV1:        false,
	}); err == nil {
		t.Fatalf("offline MigrateV2 unexpectedly succeeded and regressed live store (res=%+v)!", res)
	}
	if f.V2Coverage() != 16 {
		t.Fatalf("live V2Coverage regressed to %d, want 16", f.V2Coverage())
	}
	for n := uint64(8); n < 16; n++ {
		if got, err := f.Ancient("bodies", n); err != nil || !bytes.Equal(got, auditBodyPayload(n)) {
			t.Fatalf("live row %d became unreadable after rejected offline reload: err=%v", n, err)
		}
	}
}

func TestRound22_SymlinkedShardRejectedNonDestructively(t *testing.T) {
	// Exact R21-P2-6 counterexample:
	//   - 3 raw tables (bodies, tx_infos, state_roots), 8 four-byte rows each,
	//     state_roots virtualTail=4, bodies virtualTail=0.
	//   - Replace bodies.0000.rdat with a relative symlink whose 32-byte target name
	//     points to a 10-byte file (Lstat=32 vs Stat=10).
	//   - Writable NewFreezer AND direct newTable MUST reject non-destructively!
	cfg := map[string]TableConfig{
		"bodies":      {NoSnappy: true, Prunable: true},
		"tx_infos":    {NoSnappy: true, Prunable: true},
		"state_roots": {NoSnappy: true, Prunable: true},
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 8; n++ {
			row := []byte{byte(n + 1), 0x11, 0x22, 0x33}
			for _, k := range []string{"bodies", "tx_infos", "state_roots"} {
				if err := op.AppendRaw(k, n, row); err != nil {
					return err
				}
			}
		}
		return nil
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.tables["state_roots"].truncateTail(4); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Create 10-byte payload file with an exact 32-byte filename so symlink Lstat size == 32!
	targetName := "symlink-target-payload-32bytes01"
	if len(targetName) != 32 {
		t.Fatalf("expected 32-byte target name, got %d", len(targetName))
	}
	targetPath := filepath.Join(dir, targetName)
	targetBytes := []byte("0123456789")
	if err := os.WriteFile(targetPath, targetBytes, 0644); err != nil {
		t.Fatal(err)
	}
	shardPath := filepath.Join(dir, "bodies.0000.rdat")
	if err := os.Remove(shardPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(targetName, shardPath); err != nil {
		t.Fatal(err)
	}

	before := make(map[string][]byte)
	for _, fn := range []string{
		"bodies.ridx", "bodies.meta",
		"tx_infos.ridx", "tx_infos.meta", "tx_infos.0000.rdat",
		"state_roots.ridx", "state_roots.meta", "state_roots.0000.rdat",
		targetName,
	} {
		b, rErr := os.ReadFile(filepath.Join(dir, fn))
		if rErr != nil {
			t.Fatal(rErr)
		}
		before[fn] = b
	}

	if bad, err := NewFreezer(dir, "", false, 1024, cfg); err == nil {
		_ = bad.Close()
		t.Fatal("NewFreezer unexpectedly succeeded with symlinked bodies.0000.rdat!")
	}
	if badTab, err := newTable(dir, "bodies", metrics.NewMeter(), metrics.NewMeter(), metrics.NewGauge(), 1024, freezerTableConfig{noSnappy: true, prunable: true}, false); err == nil {
		_ = badTab.Close()
		t.Fatal("direct newTable unexpectedly succeeded with symlinked bodies.0000.rdat!")
	}
	for fn, want := range before {
		got, rErr := os.ReadFile(filepath.Join(dir, fn))
		if rErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("file %s mutated by rejected symlink open: len=%d want=%d err=%v", fn, len(got), len(want), rErr)
		}
	}
}

func TestRound22_HealthyMultiSegmentOnlineReclaimIsLinearAndZeroDirScans(t *testing.T) {
	// Exact R21-P2-7 & R22-P2-3 regression:
	//   - Healthy online MigrateV2(KeepV1=false) across 4 segments (64 rows) and
	//     8 segments (128 rows) MUST perform ZERO manifest directory scans
	//     (durableV2CoverageScanCount == 0), strictly linear O(N) manifest
	//     verification reads (2*N), AND strictly linear O(N) live segment visits
	//     under v2Mu.RLock() (24 for 4 segs, 48 for 8 segs — exact 2.0x scaling,
	//     NEVER quadratic 42 -> 132!).
	runCase := func(t *testing.T, segs uint64) (dirScans, manifestReads, segVisits uint64) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, segs*16)
		beforeDirScans := durableV2CoverageScanCount.Load()
		beforeManifestReads := v2ReclaimVerifyManifestCount.Load()
		beforeSegVisits := v2ReclaimVerifySegmentVisitCount.Load()
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 16,
			FrameBlocks:   8,
			Online:        true,
			KeepV1:        false,
		}); err != nil {
			t.Fatalf("MigrateV2(%d segs): %v", segs, err)
		}
		return durableV2CoverageScanCount.Load() - beforeDirScans,
			v2ReclaimVerifyManifestCount.Load() - beforeManifestReads,
			v2ReclaimVerifySegmentVisitCount.Load() - beforeSegVisits
	}

	scans4, reads4, visits4 := runCase(t, 4)
	scans8, reads8, visits8 := runCase(t, 8)
	if scans4 != 0 || scans8 != 0 {
		t.Fatalf("healthy online V1 reclaim ran full manifest dir scans: 4-seg=%d 8-seg=%d, want 0/0", scans4, scans8)
	}
	// With 1 shard per table (maxTableSize=1MiB), truncateTailLocked verifies 1
	// newly reclaimed segment per step (N) and final PruneTailFiles verifies all N
	// once right before physically truncating the shard (N) -> exact linear 2*N
	// manifests and exact linear 3*2*N = 6*N segment visits (24 -> 48, NOT 42 -> 132!).
	if reads4 != 8 || reads8 != 16 {
		t.Fatalf("reclaim manifest verification reads not strictly linear 2*N: 4-seg=%d (want 8) 8-seg=%d (want 16)", reads4, reads8)
	}
	if visits4 != 24 || visits8 != 48 {
		t.Fatalf("reclaim segment visits not strictly linear 6*N: 4-seg=%d (want 24) 8-seg=%d (want 48)", visits4, visits8)
	}

	// Verify ALL 4 manifest-directory enumeration sites increment durableV2CoverageScanCount:
	// openV2Store, readV2Manifests, durableV2ManifestSegmentPaths, cleanupExpiredV2Files.
	dirProbe := t.TempDir()
	beforeOpenScan := durableV2CoverageScanCount.Load()
	fProbe, err := NewFreezer(dirProbe, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer fProbe.Close()
	if got := durableV2CoverageScanCount.Load() - beforeOpenScan; got != 1 {
		t.Fatalf("openV2Store scan count delta=%d, want 1", got)
	}
	auditSeedFreezerV1(t, fProbe, 16)
	if _, err := fProbe.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		t.Fatal(err)
	}
	beforeReadManifests := durableV2CoverageScanCount.Load()
	if _, err := readV2Manifests(filepath.Join(dirProbe, "v2")); err != nil {
		t.Fatal(err)
	}
	if got := durableV2CoverageScanCount.Load() - beforeReadManifests; got != 1 {
		t.Fatalf("readV2Manifests scan count delta=%d, want 1", got)
	}
	beforeDurablePaths := durableV2CoverageScanCount.Load()
	if _, err := durableV2ManifestSegmentPaths(filepath.Join(dirProbe, "v2")); err != nil {
		t.Fatal(err)
	}
	if got := durableV2CoverageScanCount.Load() - beforeDurablePaths; got != 1 {
		t.Fatalf("durableV2ManifestSegmentPaths scan count delta=%d, want 1", got)
	}
	beforeCleanupScan := durableV2CoverageScanCount.Load()
	if _, err := cleanupExpiredV2Files(filepath.Join(dirProbe, "v2"), 1); err != nil {
		t.Fatal(err)
	}
	if got := durableV2CoverageScanCount.Load() - beforeCleanupScan; got != 1 {
		t.Fatalf("cleanupExpiredV2Files scan count delta=%d, want 1", got)
	}

	// Reclaiming an already-installed retained V2 prefix [0,16) via MigrateV2(KeepV1=false)
	// must NOT perform a duplicate pre-verification pass before truncateTailLocked!
	beforePrefixScans := durableV2CoverageScanCount.Load()
	beforePrefixReads := v2ReclaimVerifyManifestCount.Load()
	beforePrefixVisits := v2ReclaimVerifySegmentVisitCount.Load()
	if _, err := fProbe.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		KeepV1:        false,
	}); err != nil {
		t.Fatalf("reclaim retained prefix [0,16): %v", err)
	}
	if got := durableV2CoverageScanCount.Load() - beforePrefixScans; got != 0 {
		t.Fatalf("retained-prefix reclaim ran %d dir scans, want 0", got)
	}
	// 2 manifests in truncateTailLocked(16) + 2 manifests in PruneTailFiles() = 4 (NOT 6!).
	if got := v2ReclaimVerifyManifestCount.Load() - beforePrefixReads; got != 4 {
		t.Fatalf("retained-prefix reclaim decoded %d manifests, want 4 (duplicate pre-call!)", got)
	}
	if got := v2ReclaimVerifySegmentVisitCount.Load() - beforePrefixVisits; got != 12 {
		t.Fatalf("retained-prefix reclaim visited %d segments, want 12", got)
	}

	// R22-P2-3: Ordinary sequential PruneTailFiles across 20 shards MUST bound
	// os.Remove calls strictly to newly superseded shards (20 total, NOT 210 quadratic!),
	// and writable startup recovery MUST still unlink any stranded shards < tailId.
	t.Run("boundedPruneTailFilesShardRemovalAndRecovery", func(t *testing.T) {
		sDir := t.TempDir()
		cfg := map[string]TableConfig{"bodies": {NoSnappy: true, Prunable: true}}
		sf, err := NewFreezer(sDir, "", false, 32, cfg) // 1 row of 32B per shard
		if err != nil {
			t.Fatal(err)
		}
		const totalShards = 22
		if _, err := sf.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < totalShards; n++ {
				var row [32]byte
				binary.BigEndian.PutUint64(row[:8], n)
				if err := op.AppendRaw("bodies", n, row[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = sf.Close()
			t.Fatal(err)
		}
		if err := sf.Sync(); err != nil {
			_ = sf.Close()
			t.Fatal(err)
		}
		beforeRemoves := v1ShardRemoveCallCount.Load()
		beforeMapVisits := v1ShardMapVisitCount.Load()
		beforeStats := v1ShardStatCallCount.Load()
		for step := uint64(1); step <= 20; step++ {
			if _, err := sf.TruncateTail(step); err != nil {
				_ = sf.Close()
				t.Fatalf("TruncateTail(%d): %v", step, err)
			}
			if _, err := sf.PruneTailFiles(); err != nil {
				_ = sf.Close()
				t.Fatalf("PruneTailFiles(%d): %v", step, err)
			}
		}
		gotRemoves := v1ShardRemoveCallCount.Load() - beforeRemoves
		gotMapVisits := v1ShardMapVisitCount.Load() - beforeMapVisits
		gotStats := v1ShardStatCallCount.Load() - beforeStats
		if gotRemoves != 20 {
			_ = sf.Close()
			t.Fatalf("20 sequential single-shard PruneTailFiles issued %d os.Remove calls, want exact 20 (quadratic=%d)", gotRemoves, 20*21/2)
		}
		if gotMapVisits != 20 {
			_ = sf.Close()
			t.Fatalf("20 sequential single-shard PruneTailFiles visited %d t.files entries, want exact 20 (quadratic=250)", gotMapVisits)
		}
		if gotStats != 0 {
			_ = sf.Close()
			t.Fatalf("20 sequential single-shard PruneTailFiles issued %d per-shard Stat calls, want 0 (incremental O(1) sizeNolock)", gotStats)
		}
		if err := sf.Close(); err != nil {
			t.Fatal(err)
		}
		// Plant a stranded pre-tail shard (0003 < tailId=20) to verify startup recovery still cleans it.
		stranded := filepath.Join(sDir, "bodies.0003.rdat")
		if err := os.WriteFile(stranded, []byte("stranded-old-shard"), 0644); err != nil {
			t.Fatal(err)
		}
		re, err := NewFreezer(sDir, "", false, 32, cfg)
		if err != nil {
			t.Fatalf("reopen after planting stranded shard: %v", err)
		}
		defer re.Close()
		if _, stErr := os.Stat(stranded); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("startup recovery failed to clean stranded shard 0003 (< tailId 20): err=%v", stErr)
		}
	})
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

func TestRound23_WritableRestartVerifiesReplacementV2BeforeV1Cleanup(t *testing.T) {
	// Exact R22-P1-2 counterexamples:
	//   (a) Superseded V1 shards (< tailId) still on disk after compacted index
	//       post-rename failure, while replacement V2 [8,16) has compressed frame corruption:
	//       writable NewFreezer MUST reject BEFORE repair() unlinks shards 0000..0003!
	//   (b) Surviving pre-prune head shard (sentinel index itemOffset=16, head shard > 0B)
	//       with corrupt replacement V2 [0,8): writable NewFreezer MUST reject BEFORE
	//       repair() truncates the head shard to 0!
	t.Run("supersededShardsPreservedWhenReplacementV2Corrupt", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs()) // state_roots 32B/row -> 4 rows/shard
		if err != nil {
			t.Fatal(err)
		}
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   2, // migrate [0,16), leave [16,32) in V1
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(16); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		// Force post-rename dir sync failure during state_roots compaction so
		// compacted state_roots.ridx (tailId=4, itemOffset=16) is on disk while
		// superseded shards state_roots.0000..0003.rdat remain intact!
		origSyncDir := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSyncDir }()
		syncFail := errors.New("injected post-rename dir sync failure during PruneTailFiles")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(dir) {
				return syncFail
			}
			return origSyncDir(path)
		}
		// Directly compact state_roots via PruneTailFiles (bodies/tx_infos may also compact).
		if _, err := f.tables["state_roots"].pruneTailFiles(); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("state_roots.pruneTailFiles err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origSyncDir
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// Snapshot superseded shards 0000..0003.
		shardsBefore := make(map[string][]byte)
		for i := 0; i < 4; i++ {
			fn := fmt.Sprintf("state_roots.%04d.rdat", i)
			b, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || len(b) == 0 {
				t.Fatalf("precondition failed for %s: len=%d err=%v", fn, len(b), rErr)
			}
			shardsBefore[fn] = b
		}
		// Corrupt 1 byte of V2 [8,16) state_roots compressed frame (same size/inode).
		segPath := filepath.Join(dir, "v2", "state_roots", v2SegmentName(8, 8))
		segRaw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		segRaw[len(segRaw)-1] ^= 0xff
		if err := os.WriteFile(segPath, segRaw, 0644); err != nil {
			t.Fatal(err)
		}

		if bad, err := NewFreezer(dir, "", false, 128, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable NewFreezer succeeded and destroyed superseded V1 shards despite corrupt replacement V2!")
		} else if !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("expected checksum mismatch error on restart with corrupt V2, got: %v", err)
		}
		for fn, want := range shardsBefore {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("superseded shard %s destroyed/mutated on rejected restart: len=%d want=%d err=%v", fn, len(got), len(want), rErr)
			}
		}
	})

	t.Run("survivingPrePruneHeadShardPreservedWhenReplacementV2Corrupt", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(16); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		origSyncDir := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSyncDir }()
		syncFail := errors.New("injected post-rename sentinel compaction failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(dir) {
				return syncFail
			}
			return origSyncDir(path)
		}
		if _, err := f.tables["bodies"].pruneTailFiles(); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("bodies.pruneTailFiles err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origSyncDir
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		headBefore, err := os.ReadFile(filepath.Join(dir, "bodies.0000.cdat"))
		if err != nil || len(headBefore) == 0 {
			t.Fatalf("precondition failed: bodies.0000.cdat len=%d err=%v", len(headBefore), err)
		}
		// Corrupt V2 [0,8) bodies compressed frame.
		segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 8))
		segRaw, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		segRaw[len(segRaw)-1] ^= 0xff
		if err := os.WriteFile(segPath, segRaw, 0644); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable NewFreezer succeeded and truncated pre-prune head shard despite corrupt replacement V2!")
		} else if !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("expected checksum mismatch error on restart with corrupt V2 head shard, got: %v", err)
		}
		got, rErr := os.ReadFile(filepath.Join(dir, "bodies.0000.cdat"))
		if rErr != nil || !bytes.Equal(got, headBefore) {
			t.Fatalf("pre-prune head shard bodies.0000.cdat mutated on rejected restart: len=%d want=%d err=%v", len(got), len(headBefore), rErr)
		}
	})

	// §5.1 tightening: missing V2 manifest on writable restart MUST reject and
	// preserve superseded V1 shards!
	t.Run("missingManifestRejectedBeforeRestartV1Cleanup", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 128, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   2,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.TruncateTail(16); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		origSyncDir := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origSyncDir }()
		syncFail := errors.New("injected post-rename dir sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(dir) {
				return syncFail
			}
			return origSyncDir(path)
		}
		if _, err := f.tables["state_roots"].pruneTailFiles(); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("pruneTailFiles err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origSyncDir
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// §5.1 / §6 tightening: snapshot EVERY V1 data shard (*.cdat, *.rdat)
		// across all tables (verifying multi-shard coverage) and compare the
		// complete set after rejected restart!
		shardsBefore := make(map[string][]byte)
		dirEntries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, ent := range dirEntries {
			name := ent.Name()
			if ent.IsDir() || (!strings.HasSuffix(name, ".cdat") && !strings.HasSuffix(name, ".rdat")) {
				continue
			}
			b, rErr := os.ReadFile(filepath.Join(dir, name))
			if rErr != nil {
				t.Fatalf("precondition failed reading shard %s: %v", name, rErr)
			}
			shardsBefore[name] = b
		}
		if len(shardsBefore) <= 3 {
			t.Fatalf("precondition failed: expected multi-shard fixture (> 3 shards), got %d (%v)", len(shardsBefore), shardsBefore)
		}
		if err := os.Remove(filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 128, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable NewFreezer succeeded despite missing [8,16) V2 manifest!")
		} else if !strings.Contains(err.Error(), "coverage") && !strings.Contains(err.Error(), "manifest") && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected V2 coverage/manifest error on missing [8,16) manifest restart, got: %v", err)
		}
		for fn, want := range shardsBefore {
			if got, rErr := os.ReadFile(filepath.Join(dir, fn)); rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("superseded shard %s mutated/unlinked despite missing manifest: err=%v", fn, rErr)
			}
		}
	})
}

func TestRound23_V1ReclamationRejectsMalformedChecksummedFramesAndMidFrameCorruption(t *testing.T) {
	// Exact R22-P1-5 counterexamples:
	//   (a) Checksummed .gtv2 with uncompressedLen = v2MaxFrameBytes+1 (valid header/table CRCs)
	//   (b) Checksummed .gtv2 with smaller wrong uncompressedLen (valid Zstd stream + valid CRCs,
	//       but decoded length != frame.uncompressedLen — caught ONLY by full decode!)
	//   (c) Mid-frame (frame 0 of 2) payload corruption (not just last byte of file)
	setup := func(t *testing.T) (string, *Freezer, string) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = f.Close() })
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4, // 2 frames per segment
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		return dir, f, filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8))
	}

	assertReclaimRejected := func(t *testing.T, f *Freezer, segPath string, expectOpenErr bool) {
		t.Helper()
		if rdr, err := openV2Segment(segPath, "bodies"); expectOpenErr {
			if err == nil {
				_ = rdr.Close()
				t.Fatal("openV2Segment unexpectedly accepted malformed frame limits")
			}
		} else {
			if err != nil {
				t.Fatalf("openV2Segment unexpectedly failed when expectOpenErr=false: %v", err)
			}
			_ = rdr.Close()
		}
		if err := verifyV2SegmentFileIntegrity(segPath, "bodies", 8, 8, 4); err == nil {
			t.Fatal("verifyV2SegmentFileIntegrity unexpectedly passed")
		}
		if err := f.CanTruncateTail(16); err == nil {
			t.Fatal("CanTruncateTail(16) unexpectedly passed")
		}
		if _, err := f.TruncateTail(16); err == nil {
			t.Fatal("TruncateTail(16) unexpectedly reclaimed V1")
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        false,
		}); err == nil {
			t.Fatal("MigrateV2(KeepV1=false) unexpectedly reclaimed V1")
		}
		if f.V1Tail() != 0 {
			t.Fatalf("V1Tail=%d, want 0", f.V1Tail())
		}
	}

	t.Run("excessiveUncompressedLenWithValidCRCs", func(t *testing.T) {
		_, f, segPath := setup(t)
		patchV2SegmentFrameTableAndRecomputeCRCs(t, segPath, func(frames []v2FrameEntry) {
			frames[0].uncompressedLen = v2MaxFrameBytes + 1
		})
		assertReclaimRejected(t, f, segPath, true)
	})

	t.Run("wrongSmallerUncompressedLenWithValidCRCsAndZstd", func(t *testing.T) {
		_, f, segPath := setup(t)
		patchV2SegmentFrameTableAndRecomputeCRCs(t, segPath, func(frames []v2FrameEntry) {
			if frames[0].uncompressedLen <= 1 {
				t.Fatalf("unexpected small frame 0 uncompressedLen=%d", frames[0].uncompressedLen)
			}
			frames[0].uncompressedLen--
		})
		assertReclaimRejected(t, f, segPath, false)
	})

	t.Run("midFrameZeroPayloadCorruption", func(t *testing.T) {
		_, f, segPath := setup(t)
		rdr, err := openV2Segment(segPath, "bodies")
		if err != nil {
			t.Fatal(err)
		}
		if len(rdr.frames) < 2 {
			_ = rdr.Close()
			t.Fatalf("expected >= 2 frames, got %d", len(rdr.frames))
		}
		flipPos := int64(rdr.frames[0].compressedStart + rdr.frames[0].compressedLen/2)
		_ = rdr.Close()
		fh, err := os.OpenFile(segPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := fh.ReadAt(b[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		b[0] ^= 0x55
		if _, err := fh.WriteAt(b[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		assertReclaimRejected(t, f, segPath, false)
	})

	// §5.1 tightening: genuine interior frame (frame 1 of 3) corruption in a
	// 3-frame segment (frame 0 and frame 2 both intact).
	t.Run("interiorFrameOneOfThreePayloadCorruption", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 12)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 12,
			FrameBlocks:   4, // 3 frames: 0, 1, 2
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatal(err)
		}
		segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 12))
		rdr, err := openV2Segment(segPath, "bodies")
		if err != nil {
			t.Fatal(err)
		}
		if len(rdr.frames) != 3 {
			_ = rdr.Close()
			t.Fatalf("expected 3 frames, got %d", len(rdr.frames))
		}
		flipPos := int64(rdr.frames[1].compressedStart + rdr.frames[1].compressedLen/2)
		_ = rdr.Close()
		fh, err := os.OpenFile(segPath, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		var b [1]byte
		if _, err := fh.ReadAt(b[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		b[0] ^= 0xaa
		if _, err := fh.WriteAt(b[:], flipPos); err != nil {
			_ = fh.Close()
			t.Fatal(err)
		}
		if err := fh.Close(); err != nil {
			t.Fatal(err)
		}
		if err := verifyV2SegmentFileIntegrity(segPath, "bodies", 0, 12, 4); err == nil || !strings.Contains(err.Error(), "frame 1") {
			t.Fatalf("verifyV2SegmentFileIntegrity err=%v, want frame 1 checksum failure", err)
		}
		if _, err := f.TruncateTail(12); err == nil {
			t.Fatal("TruncateTail(12) reclaimed V1 despite interior frame 1 corruption!")
		}
	})

	// §5.1 tightening: valid header/table/frame CRCs + valid Zstd stream + exact
	// uncompressedLen, but malformed varint record boundary inside decoded payload!
	t.Run("malformedDecodedRecordBoundaryRejectedWithValidCRCs", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, v2SegmentName(0, 4))
		// Construct a 1-frame segment (4 records) whose decoded payload is 4 bytes
		// with an invalid uvarint length (length=99 > remaining bytes).
		malformedPlain := []byte{99, 0x01, 0x02, 0x03}
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		compressed := enc.EncodeAll(malformedPlain, nil)
		enc.Close()
		dataOffset := uint64(v2HeaderSize + v2FrameEntrySize)
		var hdr [v2HeaderSize]byte
		copy(hdr[:8], v2Magic)
		binary.BigEndian.PutUint32(hdr[8:12], v2Version)
		binary.BigEndian.PutUint32(hdr[12:16], 4)
		binary.BigEndian.PutUint64(hdr[16:24], 0)
		binary.BigEndian.PutUint64(hdr[24:32], 4)
		binary.BigEndian.PutUint64(hdr[32:40], 1)
		binary.BigEndian.PutUint64(hdr[40:48], dataOffset)
		var tbl [v2FrameEntrySize]byte
		binary.BigEndian.PutUint64(tbl[0:8], 0)
		binary.BigEndian.PutUint32(tbl[8:12], 4)
		binary.BigEndian.PutUint64(tbl[16:24], dataOffset)
		binary.BigEndian.PutUint64(tbl[24:32], uint64(len(compressed)))
		binary.BigEndian.PutUint64(tbl[32:40], uint64(len(malformedPlain)))
		binary.BigEndian.PutUint32(tbl[40:44], crc32.Checksum(compressed, v2CRC))
		binary.BigEndian.PutUint32(hdr[48:52], crc32.Checksum(tbl[:], v2CRC))
		binary.BigEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[:56], v2CRC))
		out := make([]byte, 0, len(hdr)+len(tbl)+len(compressed))
		out = append(out, hdr[:]...)
		out = append(out, tbl[:]...)
		out = append(out, compressed...)
		if err := os.WriteFile(segPath, out, 0644); err != nil {
			t.Fatal(err)
		}
		rdr, err := openV2Segment(segPath, "tx_infos")
		if err != nil {
			t.Fatalf("precondition openV2Segment should pass structural checks: %v", err)
		}
		_ = rdr.Close()
		if err := verifyV2SegmentFileIntegrity(segPath, "tx_infos", 0, 4, 4); err == nil || !strings.Contains(err.Error(), "record exceeds frame") {
			t.Fatalf("verifyV2SegmentFileIntegrity err=%v, want record exceeds frame", err)
		}
	})

	// R23-P2-6: Checksummed 1-frame segment declaring MaxUint32 records with a
	// tiny decoded payload MUST be rejected structurally BEFORE attempting a ~32 GiB
	// record-bounds slice allocation in decodeV2Frame!
	t.Run("maxUint32FrameRecordsRejectedWithoutHugeAllocation", func(t *testing.T) {
		dir := t.TempDir()
		segPath := filepath.Join(dir, v2SegmentName(0, 4))
		plain := []byte{0x00, 0x00, 0x00, 0x00}
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			t.Fatal(err)
		}
		compressed := enc.EncodeAll(plain, nil)
		enc.Close()
		dataOffset := uint64(v2HeaderSize + v2FrameEntrySize)
		var hdr [v2HeaderSize]byte
		copy(hdr[:8], v2Magic)
		binary.BigEndian.PutUint32(hdr[8:12], v2Version)
		binary.BigEndian.PutUint32(hdr[12:16], math.MaxUint32)
		binary.BigEndian.PutUint64(hdr[16:24], 0)
		binary.BigEndian.PutUint64(hdr[24:32], math.MaxUint32)
		binary.BigEndian.PutUint64(hdr[32:40], 1)
		binary.BigEndian.PutUint64(hdr[40:48], dataOffset)
		var tbl [v2FrameEntrySize]byte
		binary.BigEndian.PutUint64(tbl[0:8], 0)
		binary.BigEndian.PutUint32(tbl[8:12], math.MaxUint32)
		binary.BigEndian.PutUint64(tbl[16:24], dataOffset)
		binary.BigEndian.PutUint64(tbl[24:32], uint64(len(compressed)))
		binary.BigEndian.PutUint64(tbl[32:40], uint64(len(plain)))
		binary.BigEndian.PutUint32(tbl[40:44], crc32.Checksum(compressed, v2CRC))
		binary.BigEndian.PutUint32(hdr[48:52], crc32.Checksum(tbl[:], v2CRC))
		binary.BigEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[:56], v2CRC))
		out := make([]byte, 0, len(hdr)+len(tbl)+len(compressed))
		out = append(out, hdr[:]...)
		out = append(out, tbl[:]...)
		out = append(out, compressed...)
		if err := os.WriteFile(segPath, out, 0644); err != nil {
			t.Fatal(err)
		}
		if rdr, err := openV2Segment(segPath, "tx_infos"); err == nil {
			_ = rdr.Close()
			t.Fatal("openV2Segment accepted MaxUint32 frame.records!")
		}
		if err := verifyV2SegmentFileIntegrity(segPath, "tx_infos", 0, math.MaxUint32, math.MaxUint32); err == nil {
			t.Fatal("verifyV2SegmentFileIntegrity accepted MaxUint32 frame.records!")
		}
		// Also test frame.records=8 > uncompressedLen=4 (below v2MaxFrameRecords cap,
		// directly exercising the records <= uncompressedLen invariant in BOTH
		// validateV2FrameLimits and decodeV2Frame!).
		segPath2 := filepath.Join(dir, v2SegmentName(0, 8))
		binary.BigEndian.PutUint32(hdr[12:16], 8)
		binary.BigEndian.PutUint64(hdr[24:32], 8)
		binary.BigEndian.PutUint32(tbl[8:12], 8)
		binary.BigEndian.PutUint32(hdr[48:52], crc32.Checksum(tbl[:], v2CRC))
		binary.BigEndian.PutUint32(hdr[56:60], crc32.Checksum(hdr[:56], v2CRC))
		out2 := make([]byte, 0, len(hdr)+len(tbl)+len(compressed))
		out2 = append(out2, hdr[:]...)
		out2 = append(out2, tbl[:]...)
		out2 = append(out2, compressed...)
		if err := os.WriteFile(segPath2, out2, 0644); err != nil {
			t.Fatal(err)
		}
		if rdr, err := openV2Segment(segPath2, "tx_infos"); err == nil {
			_ = rdr.Close()
			t.Fatal("openV2Segment accepted frame.records (8) > uncompressedLen (4)!")
		}
		// §5/§6 tightening: invoke decodeV2Frame DIRECTLY and assert the exact
		// record-count guard error on (1) records > uncompressedLen, (2) MaxUint32,
		// AND (3) an isolated fixture where uncompressedLen >= frame.records and
		// ONLY frame.records > v2MaxFrameRecords triggers the guard!
		fDirect, openErr := os.Open(segPath2)
		if openErr != nil {
			t.Fatal(openErr)
		}
		defer fDirect.Close()
		dec, decErr := newV2Decoder()
		if decErr != nil {
			t.Fatal(decErr)
		}
		defer dec.Close()
		for _, badRecords := range []uint32{8, math.MaxUint32} {
			fakeSeg := &v2SegmentReader{
				path:        segPath2,
				file:        fDirect,
				size:        uint64(len(out2)),
				start:       0,
				count:       uint64(badRecords),
				frameBlocks: badRecords,
				frames: []v2FrameEntry{{
					firstRecord:     0,
					records:         badRecords,
					compressedStart: dataOffset,
					compressedLen:   uint64(len(compressed)),
					uncompressedLen: uint64(len(plain)),
					checksum:        crc32.Checksum(compressed, v2CRC),
				}},
			}
			wantSubstr := fmt.Sprintf("frame record count %d invalid for decoded length %d", badRecords, len(plain))
			if _, err := decodeV2Frame(fakeSeg, 0, dec, make([]byte, len(compressed))); err == nil || !strings.Contains(err.Error(), wantSubstr) {
				t.Fatalf("decodeV2Frame(badRecords=%d) err=%v, want %q", badRecords, err, wantSubstr)
			}
		}
		// Isolated max-record-cap fixture: uncompressedLen == v2MaxFrameRecords+16
		// (>= frame.records == v2MaxFrameRecords+1) so ONLY frame.records > v2MaxFrameRecords fires!
		overCapRecords := uint32(v2MaxFrameRecords + 1)
		overCapPlain := make([]byte, int(v2MaxFrameRecords)+16)
		encCap, encCapErr := zstd.NewWriter(nil)
		if encCapErr != nil {
			t.Fatal(encCapErr)
		}
		overCapCompressed := encCap.EncodeAll(overCapPlain, nil)
		encCap.Close()
		capPath := filepath.Join(dir, "isolated-max-records-cap.gtv2")
		if err := os.WriteFile(capPath, overCapCompressed, 0644); err != nil {
			t.Fatal(err)
		}
		fCap, err := os.Open(capPath)
		if err != nil {
			t.Fatal(err)
		}
		defer fCap.Close()
		capSeg := &v2SegmentReader{
			path:        capPath,
			file:        fCap,
			size:        uint64(len(overCapCompressed)),
			start:       0,
			count:       uint64(overCapRecords),
			frameBlocks: overCapRecords,
			frames: []v2FrameEntry{{
				firstRecord:     0,
				records:         overCapRecords,
				compressedStart: 0,
				compressedLen:   uint64(len(overCapCompressed)),
				uncompressedLen: uint64(len(overCapPlain)),
				checksum:        crc32.Checksum(overCapCompressed, v2CRC),
			}},
		}
		wantCapSubstr := fmt.Sprintf("frame record count %d invalid for decoded length %d", overCapRecords, len(overCapPlain))
		if _, err := decodeV2Frame(capSeg, 0, dec, make([]byte, len(overCapCompressed))); err == nil || !strings.Contains(err.Error(), wantCapSubstr) {
			t.Fatalf("decodeV2Frame(isolated max-record-cap %d, len=%d) err=%v, want %q", overCapRecords, len(overCapPlain), err, wantCapSubstr)
		}
	})
}

func TestRound23_RewriteRetryRejectsIncompleteTableFamily(t *testing.T) {
	// Exact R22-P1-6 counterexample:
	//   - Direct V2 [0,8) with 3 tables (bodies, tx_infos, state_roots).
	//   - Fail changed-payload rewrite post-rename.
	//   - Drop "state_roots" from replacement manifest JSON.
	//   - Retry RewriteV2TransactionInfos -> MUST FAIL, preserve live
	//     AncientCount("state_roots")==8, and keep HasUnresolvedV2Publication()==true!
	//   - Also test the post-rewrite reload branch (:401) when manifest drops
	//     "state_roots" right after rename succeeds.
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("orig-tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	dropStateRootsFromManifest := func(t *testing.T, manifestPath string) {
		t.Helper()
		raw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		delete(m.Tables, "state_roots")
		mutated, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, mutated, 0644); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("retryReloadBranchRejectsMissingStateRoots", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected rewrite manifests sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return syncFail
			}
			return origAtomic(path)
		}
		transform := func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			return append([]byte("rw-"), txInfo...), 0, nil
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); !errors.Is(err, syncFail) {
			t.Fatalf("first rewrite err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origAtomic

		// §5.1 tightening: mutate the manifest INSIDE v2ReconcileSyncDir (strictly
		// AFTER the upfront readV2Manifests check passes and RIGHT BEFORE the retry
		// reload branch calls openV2Store!), proving the retry reload validator rejects it!
		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()
		manifestPath := filepath.Join(manifestsDir, v2ManifestName(0, 8))
		mutatedInRetryReload := false
		v2ReconcileSyncDir = func(path string) error {
			if err := origReconcile(path); err != nil {
				return err
			}
			// syncRewrittenTxInfoDirs syncs manifestsDir right before openV2Store at retry reload!
			if !mutatedInRetryReload && filepath.Clean(path) == manifestsDir && !f.v2RewriteManifestsSyncPending.Load() {
				mutatedInRetryReload = true
				dropStateRootsFromManifest(t, manifestPath)
			}
			return nil
		}

		if res, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err == nil {
			t.Fatalf("rewrite retry unexpectedly succeeded with missing state_roots (res=%+v)!", res)
		} else if !strings.Contains(err.Error(), "reload rewritten ancient V2 segment 0") {
			t.Fatalf("expected retry reload validator error, got: %v", err)
		}
		if !mutatedInRetryReload {
			t.Fatal("precondition failed: mutation did not fire inside retry reload window")
		}
		if cnt, err := f.AncientCount("state_roots"); err != nil || cnt != 8 {
			t.Fatalf("live AncientCount(state_roots)=%d err=%v, want 8/nil", cnt, err)
		}
		if got, err := f.Ancient("state_roots", 0); err != nil || len(got) != 32 {
			t.Fatalf("live state_roots[0] len=%d err=%v, want 32/nil", len(got), err)
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("HasUnresolvedV2Publication cleared despite incomplete rewritten table family")
		}
	})

	t.Run("postRewriteReloadBranchRejectsMissingStateRoots", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		manifestPath := filepath.Join(manifestsDir, v2ManifestName(0, 8))
		mutatedOnce := false
		atomicRenameSyncDir = func(path string) error {
			if err := origAtomic(path); err != nil {
				return err
			}
			if !mutatedOnce && filepath.Clean(path) == manifestsDir {
				mutatedOnce = true
				dropStateRootsFromManifest(t, manifestPath)
			}
			return nil
		}
		transform := func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			return append([]byte("rw-"), txInfo...), 0, nil
		}
		if res, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{Transform: transform}); err == nil {
			t.Fatalf("post-rewrite reload unexpectedly installed incomplete table family (res=%+v)!", res)
		}
		if !mutatedOnce {
			t.Fatal("precondition failed: post-rename manifest mutation hook did not fire")
		}
		if cnt, err := f.AncientCount("state_roots"); err != nil || cnt != 8 {
			t.Fatalf("live AncientCount(state_roots)=%d err=%v, want 8/nil", cnt, err)
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("HasUnresolvedV2Publication cleared despite post-rewrite missing table")
		}
	})
}

func TestRound23_OfflineFusedTxIndexReloadAndReconcileRejectCoverageRegression(t *testing.T) {
	// Exact R22-P2-1 counterexamples:
	//   (a) Offline MigrateV2 [8,16) with fused tx-index where tx-index/manifest.json
	//       is removed after publication and before offline reload -> MUST FAIL and
	//       preserve live TransactionIndexCoverage()==8!
	//   (b) Disk-ahead reconcilePublishedV2Locked where tx-index/manifest.json is
	//       missing -> MUST FAIL and preserve live TransactionIndexCoverage()==8!
	txEntries := func(blockNum uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		binary.BigEndian.PutUint64(h[:8], blockNum+1000)
		return []TransactionIndexEntry{{
			Hash:     h,
			Location: transactionLocationMarker | blockNum<<transactionLocationOrdinalBits,
		}}, nil
	}

	t.Run("offlineFusedReloadRejectsMissingTxIndexManifest", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             1,
			Online:                  true,
			KeepV1:                  true,
			TransactionIndexEntries: txEntries,
		}); err != nil {
			t.Fatal(err)
		}
		if f.V2Coverage() != 8 || f.TransactionIndexCoverage() != 8 {
			t.Fatalf("precondition v2Cov=%d txCov=%d, want 8/8", f.V2Coverage(), f.TransactionIndexCoverage())
		}
		txManifest := filepath.Join(dir, "tx-index", "manifest.json")
		removed := false
		var removeErr error
		if res, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			Online:                  false,
			KeepV1:                  true,
			TransactionIndexEntries: txEntries,
			Progress: func(p V2MigrationProgress) {
				if p.Stage == "complete" && !removed {
					removed = true
					removeErr = os.Remove(txManifest)
				}
			},
		}); err == nil {
			t.Fatalf("offline MigrateV2 succeeded despite missing tx-index/manifest.json (res=%+v, live txCov=%d)!", res, f.TransactionIndexCoverage())
		}
		if !removed || removeErr != nil {
			t.Fatalf("precondition failed: complete-stage remove=%v err=%v", removed, removeErr)
		}
		if f.TransactionIndexCoverage() != 8 {
			t.Fatalf("live TransactionIndexCoverage regressed to %d, want 8", f.TransactionIndexCoverage())
		}
		var h0 [32]byte
		binary.BigEndian.PutUint64(h0[:8], 1000)
		if locs, err := f.TransactionIndexCandidates(h0); err != nil || len(locs) == 0 {
			t.Fatalf("live tx index lookup for block 0 failed: locs=%v err=%v", locs, err)
		}
	})

	t.Run("reconcilePublishedV2RejectsMissingTxIndexManifest", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             1,
			Online:                  true,
			KeepV1:                  true,
			TransactionIndexEntries: txEntries,
		}); err != nil {
			t.Fatal(err)
		}
		pubFail := errors.New("injected BeforeTransactionIndexPublish failure")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:                 8,
			FrameBlocks:                   4,
			Online:                        true,
			KeepV1:                        true,
			TransactionIndexEntries:       txEntries,
			BeforeTransactionIndexPublish: func() error { return pubFail },
		}); !errors.Is(err, pubFail) {
			t.Fatalf("expected pubFail, got %v", err)
		}
		// Remove tx-index/manifest.json before disk-ahead reconciliation runs.
		if err := os.Remove(filepath.Join(dir, "tx-index", "manifest.json")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err == nil {
			t.Fatalf("disk-ahead reconcile succeeded despite missing tx-index/manifest.json (live txCov=%d)!", f.TransactionIndexCoverage())
		}
		if f.TransactionIndexCoverage() != 8 {
			t.Fatalf("live TransactionIndexCoverage regressed to %d, want 8", f.TransactionIndexCoverage())
		}
	})

	// §5.1 + R23-P2-1 tightenings: published-end regression (restoring pre-migration
	// [0,8) manifest at "complete" stage), tail mismatch, direct recovery regression,
	// and ExpireTransactionIndexTail missing-manifest regression!
	t.Run("offlineFusedReloadRejectsPublishedEndRegressionAndTailMismatch", func(t *testing.T) {
		for _, mode := range []string{"publishedEndRegression", "tailMismatch"} {
			t.Run(mode, func(t *testing.T) {
				dir := t.TempDir()
				f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				auditSeedFreezerV1(t, f, 16)
				if _, err := f.MigrateV2(V2MigrationOptions{
					Tables:                  []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks:           8,
					FrameBlocks:             4,
					MaxSegments:             1,
					Online:                  true,
					KeepV1:                  true,
					TransactionIndexEntries: txEntries,
				}); err != nil {
					t.Fatal(err)
				}
				txManifest := filepath.Join(dir, "tx-index", "manifest.json")
				saved8, err := os.ReadFile(txManifest)
				if err != nil {
					t.Fatal(err)
				}
				injected := false
				var injectErr error
				_, migErr := f.MigrateV2(V2MigrationOptions{
					Tables:                  []string{"bodies", "tx_infos", "state_roots"},
					SegmentBlocks:           8,
					FrameBlocks:             4,
					Online:                  false,
					KeepV1:                  true,
					TransactionIndexEntries: txEntries,
					Progress: func(p V2MigrationProgress) {
						if p.Stage != "complete" || injected {
							return
						}
						injected = true
						if mode == "publishedEndRegression" {
							// Restore [0,8) manifest so opened coverage (8) == installed (8)
							// but regresses below newly published fused end (16)!
							injectErr = os.WriteFile(txManifest, saved8, 0644)
						} else {
							// Empty manifest with TailBlock=16 (!= installed tail 0).
							badM := transactionIndexManifest{
								Version:   transactionIndexManifestVersion,
								TailBlock: 16,
							}
							b, mErr := json.MarshalIndent(badM, "", "  ")
							if mErr != nil {
								injectErr = mErr
								return
							}
							injectErr = os.WriteFile(txManifest, b, 0644)
						}
					},
				})
				if !injected || injectErr != nil {
					t.Fatalf("precondition failed: injected=%v err=%v", injected, injectErr)
				}
				if migErr == nil {
					t.Fatalf("%s: offline MigrateV2 unexpectedly succeeded (live txCov=%d)!", mode, f.TransactionIndexCoverage())
				}
				if f.TransactionIndexCoverage() != 8 || f.TransactionIndexTail() != 0 {
					t.Fatalf("%s: live tx-index regressed to [%d,%d), want [0,8)", mode, f.TransactionIndexTail(), f.TransactionIndexCoverage())
				}
			})
		}
	})

	t.Run("recoverPublishedDirectV2RejectsTxIndexCoverageRegression", func(t *testing.T) {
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
				return []byte(fmt.Sprintf("tx-%d", n)), nil
			default:
				var r [32]byte
				binary.BigEndian.PutUint64(r[:8], n)
				return r[:], nil
			}
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			Online:                  true,
			SourceHead:              8,
			Source:                  directSrc,
			TransactionIndexEntries: txEntries,
		}); err != nil {
			t.Fatal(err)
		}
		pubFail := errors.New("injected direct [8,16) BeforeTransactionIndexPublish failure")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:                 8,
			FrameBlocks:                   4,
			Online:                        true,
			SourceHead:                    16,
			Source:                        directSrc,
			TransactionIndexEntries:       txEntries,
			BeforeTransactionIndexPublish: func() error { return pubFail },
		}); !errors.Is(err, pubFail) {
			t.Fatalf("expected pubFail, got %v", err)
		}
		if err := os.Remove(filepath.Join(dir, "tx-index", "manifest.json")); err != nil {
			t.Fatal(err)
		}
		// Retry direct recovery: MUST fail instead of replacing live txIndex [0,8) with empty store!
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    16,
			Source:        directSrc,
		}); err == nil || !strings.Contains(err.Error(), "regressed below required coverage 8") {
			t.Fatalf("recoverPublishedDirectV2 err=%v, want regressed below required coverage 8", err)
		}
		if f.TransactionIndexCoverage() != 8 || f.V2Coverage() != 8 {
			t.Fatalf("live state regressed: txCov=%d v2Cov=%d, want 8/8", f.TransactionIndexCoverage(), f.V2Coverage())
		}
	})

	t.Run("expireTransactionIndexTailRejectsMissingManifestWhenLiveCoverageExists", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			Online:                  true,
			KeepV1:                  false,
			TransactionIndexEntries: txEntries,
		}); err != nil {
			t.Fatal(err)
		}
		if f.TransactionIndexCoverage() != 16 || f.TransactionIndexTail() != 0 {
			t.Fatalf("precondition txIndex [%d,%d), want [0,16)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
		}
		txManifest := filepath.Join(dir, "tx-index", "manifest.json")
		if err := os.Remove(txManifest); err != nil {
			t.Fatal(err)
		}
		if _, err := f.ExpireTransactionIndexTail(8); err == nil || !strings.Contains(err.Error(), "persisted manifest missing") {
			t.Fatalf("ExpireTransactionIndexTail(8) over missing manifest err=%v, want persisted manifest missing", err)
		}
		if _, stErr := os.Stat(txManifest); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("ExpireTransactionIndexTail synthesized empty manifest over missing manifest: stat err=%v", stErr)
		}
		if f.TransactionIndexCoverage() != 16 || f.TransactionIndexTail() != 0 {
			t.Fatalf("live txIndex wiped to [%d,%d), want [0,16)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
		}
	})
}

func TestRound23_MigratePreRenameFailureClearsNewlySetPendingFlagAndPreservesPrior(t *testing.T) {
	// Exact R22-P2-2 + §5.5 deterministic (non-chmod) regression:
	//   (a) Pre-rename failure during MigrateV2 [8,16) (ancestor dir sync fails
	//       BEFORE manifest rename) MUST clear transient v2PublishPending, remove
	//       unpublished [8,16) segment files, and allow immediate ExpireV2Tail(8)!
	//   (b) When a prior genuine unresolved V2 obligation ALREADY existed, a
	//       pre-rename failure MUST preserve HasUnresolvedV2Publication()==true!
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

	t.Run("preRenameFailureClearsTransientPendingAndUnlinksUnpublished", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		origReconcile := v2ReconcileSyncDir
		defer func() { v2ReconcileSyncDir = origReconcile }()
		v2BaseDir := filepath.Clean(filepath.Join(dir, "v2"))
		manifest8Path := filepath.Join(dir, "v2", "manifests", v2ManifestName(8, 8))
		preRenameFail := errors.New("injected pre-rename v2 ancestor dir sync failure")
		v2ReconcileSyncDir = func(path string) error {
			if filepath.Clean(path) == v2BaseDir {
				return preRenameFail
			}
			return origReconcile(path)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			SourceHead:    16,
			Source:        directSrc,
		}); !errors.Is(err, preRenameFail) {
			t.Fatalf("pre-rename MigrateV2 [8,16) err=%v, want %v", err, preRenameFail)
		}
		v2ReconcileSyncDir = origReconcile

		if _, stErr := os.Stat(manifest8Path); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("manifest [8,16) should not exist after pre-rename failure: err=%v", stErr)
		}
		if _, stErr := os.Stat(filepath.Join(dir, "v2", "bodies", v2SegmentName(8, 8))); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("unpublished [8,16) bodies segment survived pre-rename failure: err=%v", stErr)
		}
		if f.HasUnresolvedV2Publication() {
			t.Fatal("pre-rename MigrateV2 failure left HasUnresolvedV2Publication()==true!")
		}
		// Retained expiry through 8 MUST succeed immediately without needing MigrateV2!
		if _, newTail, _, err := f.ExpireV2Tail(8); err != nil || newTail != 8 {
			t.Fatalf("ExpireV2Tail(8) after pre-rename MigrateV2 failure = %d err=%v, want 8/nil", newTail, err)
		}
	})

	// §5.1 tightening: ACTUALLY enter the changed-rewrite pre-rename failure path
	// (freezer_rewrite_v2.go:386-398) while a prior genuine pending rewrite
	// obligation exists on a later segment [8,16), proving pre-rename failure on
	// [0,8) deletes unpublished [0,8) -txidless.gtv2 while preserving BOTH
	// HasUnresolvedV2Publication()==true AND hasPendingManifestRewrite()==true!
	t.Run("preRenameRewriteFailurePreservesPriorGenuinePendingObligation", func(t *testing.T) {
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
			SourceHead:    24,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		// §5.1 tightening: first verify a REAL post-rename rewrite sync failure
		// preserves pending state across a failing retry without manual injection,
		// and a REAL pre-rename failure on a clean freezer does NOT latch pending.
		origAtomic := atomicRenameSyncDir
		origReconcile := v2ReconcileSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomic
			v2ReconcileSyncDir = origReconcile
		}()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		v2BaseDir := filepath.Clean(filepath.Join(dir, "v2"))
		preRenameFail := errors.New("injected pre-rename v2 dir sync failure on [0,8)")
		v2ReconcileSyncDir = func(path string) error {
			if filepath.Clean(path) == v2BaseDir {
				return preRenameFail
			}
			return origReconcile(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, preRenameFail) {
			t.Fatalf("clean pre-rename rewrite [0,8) err=%v, want %v", err, preRenameFail)
		}
		v2ReconcileSyncDir = origReconcile
		seg0NewPath := filepath.Join(dir, "v2", "tx_infos", v2RewrittenTxInfoSegmentName(0, 8))
		if _, stErr := os.Stat(seg0NewPath); !errors.Is(stErr, os.ErrNotExist) {
			t.Fatalf("unpublished [0,8) rewritten file survived clean pre-rename failure: err=%v", stErr)
		}
		if f.HasUnresolvedV2Publication() || f.hasPendingManifestRewrite() {
			t.Fatalf("clean pre-rename failure latched unresolved state: unresolved=%v pendingRewrite=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite())
		}

		// Trigger a REAL post-rename rewrite sync failure on [0,8), then verify
		// that a failing manifest-dir retry preserves pending rewrite state.
		postRenameFail := errors.New("injected post-rename rewrite sync failure on [0,8)")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return postRenameFail
			}
			return origAtomic(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, postRenameFail) {
			t.Fatalf("real post-rename rewrite [0,8) err=%v, want %v", err, postRenameFail)
		}
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() || !f.v2RewriteManifestsSyncPending.Load() {
			t.Fatalf("expected real post-rename pending state on [0,8): unresolved=%v pendingRewrite=%v syncPending=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite(), f.v2RewriteManifestsSyncPending.Load())
		}
		// Retry while manifestsDir sync still fails -> pending state preserved!
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, postRenameFail) {
			t.Fatalf("failing retry on [0,8) err=%v, want %v", err, postRenameFail)
		}
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() || !f.v2RewriteManifestsSyncPending.Load() {
			t.Fatalf("failing retry lost real post-rename pending state: unresolved=%v pendingRewrite=%v syncPending=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite(), f.v2RewriteManifestsSyncPending.Load())
		}
		// Clear fault: clean retry resolves [0,8) and compacts [8,16), leaving [16,24) uncompacted.
		atomicRenameSyncDir = origAtomic
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err != nil {
			t.Fatalf("clean retry resolving [0,8): %v", err)
		}

		// §6 tightening: construct a REAL prior pending manifest-rewrite
		// obligation (NO manual setPendingManifestRewrite!) via a real
		// post-rename manifests dir-sync failure on [16,24), then verify BOTH:
		//   (1) a subsequent MigrateV2 attempt fails closed with
		//       ErrUnresolvedV2Publication without clearing the real obligation;
		//   (2) a subsequent RewriteV2TransactionInfos reload sync failure
		//       preserves the real pending obligation until a clean retry clears it!
		manifestsDir = filepath.Join(dir, "v2", "manifests")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(manifestsDir) {
				return postRenameFail
			}
			return origAtomic(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			MaxSegments: 1,
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, postRenameFail) {
			t.Fatalf("real post-rename rewrite [16,24) err=%v, want %v", err, postRenameFail)
		}
		atomicRenameSyncDir = origAtomic
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() || !f.v2RewriteManifestsSyncPending.Load() {
			t.Fatalf("precondition: real post-rename rewrite [16,24) did not arm pending flags: unresolved=%v pendingRewrite=%v syncPending=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite(), f.v2RewriteManifestsSyncPending.Load())
		}
		// (1) Subsequent MigrateV2 attempt MUST fail closed and preserve the real pending obligation.
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			SourceHead:    32,
			Source:        directSrc,
		}); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("MigrateV2 while real prior rewrite pending err=%v, want ErrUnresolvedV2Publication", err)
		}
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() {
			t.Fatalf("MigrateV2 rejection cleared real prior pending obligation: unresolved=%v pendingRewrite=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite())
		}
		// (2) Subsequent RewriteV2TransactionInfos pre-reload sync failure MUST preserve the real pending obligation.
		txInfosDir := filepath.Join(dir, "v2", "tx_infos")
		v2ReconcileSyncDir = func(path string) error {
			if filepath.Clean(path) == filepath.Clean(txInfosDir) {
				return preRenameFail
			}
			return origReconcile(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, preRenameFail) {
			t.Fatalf("rewrite retry sync failure on [16,24) err=%v, want %v", err, preRenameFail)
		}
		v2ReconcileSyncDir = origReconcile
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() {
			t.Fatalf("rewrite retry failure cleared real prior pending obligation: unresolved=%v pendingRewrite=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite())
		}
		// Clean retry resolves [16,24) and clears the real pending obligation.
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err != nil {
			t.Fatalf("final clean retry resolving [16,24): %v", err)
		}
		if f.HasUnresolvedV2Publication() || f.hasPendingManifestRewrite() {
			t.Fatalf("clean retry left pending flags set: unresolved=%v pendingRewrite=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite())
		}
	})
}

func TestRound23_MultiTableLiveTruncateHeadPreValidatesAllSiblings(t *testing.T) {
	// Exact R22-P2-4 counterexample:
	//   - Two-table (bodies, tx_infos) multi-shard freezer.
	//   - Shorten earlier target shard .0000.rdat in one table and call TruncateHead(2).
	//   - Test BOTH damaged tables across repeated iterations to defeat map-order luck:
	//     TruncateHead(2) MUST fail every time, healthy sibling's .ridx/.meta/shards
	//     MUST be byte-for-byte unchanged, Ancients()==8, and checkRecoveryErr()==nil!
	cfg := map[string]TableConfig{
		"bodies":   {NoSnappy: true, Prunable: true},
		"tx_infos": {NoSnappy: true, Prunable: true},
	}
	for _, damaged := range []string{"bodies", "tx_infos"} {
		healthy := "tx_infos"
		if damaged == "tx_infos" {
			healthy = "bodies"
		}
		t.Run("damaged_"+damaged, func(t *testing.T) {
			for iter := 0; iter < 5; iter++ {
				dir := t.TempDir()
				f, err := NewFreezer(dir, "", false, 64, cfg) // 2 rows of 32B per shard -> 4 shards for 8 rows
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
					for n := uint64(0); n < 8; n++ {
						var row [32]byte
						binary.BigEndian.PutUint64(row[:8], n+1)
						if err := op.AppendRaw("bodies", n, row[:]); err != nil {
							return err
						}
						if err := op.AppendRaw("tx_infos", n, row[:]); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				// Shorten shard 0000 of damaged table from 64B to 32B.
				damagedShard0 := filepath.Join(dir, damaged+".0000.rdat")
				if err := os.Truncate(damagedShard0, 32); err != nil {
					_ = f.Close()
					t.Fatal(err)
				}
				healthyFiles := []string{
					healthy + ".ridx",
					healthy + ".meta",
					healthy + ".0000.rdat",
					healthy + ".0001.rdat",
					healthy + ".0002.rdat",
					healthy + ".0003.rdat",
				}
				before := make(map[string][]byte, len(healthyFiles))
				for _, fn := range healthyFiles {
					b, rErr := os.ReadFile(filepath.Join(dir, fn))
					if rErr != nil {
						_ = f.Close()
						t.Fatal(rErr)
					}
					before[fn] = b
				}

				if _, err := f.TruncateHead(2); err == nil {
					_ = f.Close()
					t.Fatalf("iter %d: TruncateHead(2) unexpectedly succeeded with damaged %s.0000.rdat", iter, damaged)
				}
				if head, err := f.Ancients(); err != nil || head != 8 {
					_ = f.Close()
					t.Fatalf("iter %d: Ancients()=%d err=%v, want 8/nil", iter, head, err)
				}
				if recErr := f.checkRecoveryErr(); recErr != nil {
					_ = f.Close()
					t.Fatalf("iter %d: preflight-rejected TruncateHead latched recoveryErr=%v", iter, recErr)
				}
				for fn, want := range before {
					got, rErr := os.ReadFile(filepath.Join(dir, fn))
					if rErr != nil || !bytes.Equal(got, want) {
						_ = f.Close()
						t.Fatalf("iter %d: healthy sibling file %s partially mutated on rejected TruncateHead(2): len=%d want=%d err=%v", iter, fn, len(got), len(want), rErr)
					}
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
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

func TestRound24_SupersededTxInfoCleanupVerifiesReplacementIntegrityAndIdentity(t *testing.T) {
	// Exact R23-P1-1 counterexamples:
	//   (a) Writable startup with corrupt compressed replacement -txidless.gtv2 ->
	//       MUST fail closed and preserve legacy .gtv2 byte-for-byte!
	//   (b) Writable startup where -txidless.gtv2 is a symlink to legacy .gtv2 ->
	//       MUST fail closed and preserve legacy .gtv2 intact!
	//   (c) In-process RewriteV2TransactionInfos retry with corrupt -txidless.gtv2 ->
	//       MUST fail closed, preserve live legacy reader & legacy .gtv2, and keep
	//       HasUnresolvedV2Publication()==true!
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("legacy-tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}
	setupPostRenameRewrite := func(t *testing.T) (string, *Freezer, string, string, []byte) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected post-rename rewrite sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return syncFail
			}
			return origAtomic(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); !errors.Is(err, syncFail) {
			_ = f.Close()
			t.Fatalf("first rewrite err=%v, want %v", err, syncFail)
		}
		legacyPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
		replPath := filepath.Join(dir, "v2", "tx_infos", v2RewrittenTxInfoSegmentName(0, 8))
		legacyBefore, err := os.ReadFile(legacyPath)
		if err != nil || len(legacyBefore) == 0 {
			_ = f.Close()
			t.Fatalf("precondition legacy %s err=%v", legacyPath, err)
		}
		return dir, f, legacyPath, replPath, legacyBefore
	}

	t.Run("writableStartupCorruptedReplacementPreservesLegacyTxInfos", func(t *testing.T) {
		dir, f, legacyPath, replPath, legacyBefore := setupPostRenameRewrite(t)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(replPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(replPath, raw, 0644); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable startup succeeded and destroyed legacy tx_infos despite corrupt replacement!")
		} else if !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("expected checksum mismatch on corrupt replacement startup, got: %v", err)
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos destroyed/mutated on rejected startup: len=%d want=%d err=%v", len(got), len(legacyBefore), err)
		}
	})

	t.Run("writableStartupSymlinkedReplacementPreservesLegacyTxInfos", func(t *testing.T) {
		dir, f, legacyPath, replPath, legacyBefore := setupPostRenameRewrite(t)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(replPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(filepath.Base(legacyPath), replPath); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable startup succeeded over symlinked replacement tx_infos!")
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos destroyed/mutated on symlinked replacement startup: err=%v", err)
		}
	})

	t.Run("writableStartupHardlinkedReplacementPreservesLegacyTxInfos", func(t *testing.T) {
		dir, f, legacyPath, replPath, legacyBefore := setupPostRenameRewrite(t)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(replPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(legacyPath, replPath); err != nil {
			t.Fatal(err)
		}
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("writable startup succeeded over hardlinked replacement tx_infos!")
		} else if !strings.Contains(err.Error(), "aliases legacy file") {
			t.Fatalf("expected alias error on hardlinked replacement startup, got: %v", err)
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos destroyed/mutated on hardlinked replacement startup: err=%v", err)
		}
	})

	t.Run("rewriteRetryCorruptedReplacementPreservesLegacyTxInfos", func(t *testing.T) {
		_, f, legacyPath, replPath, legacyBefore := setupPostRenameRewrite(t)
		defer f.Close()
		raw, err := os.ReadFile(replPath)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)-1] ^= 0xff
		if err := os.WriteFile(replPath, raw, 0644); err != nil {
			t.Fatal(err)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("rewrite retry over corrupt replacement err=%v, want checksum mismatch", err)
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("HasUnresolvedV2Publication cleared despite corrupt replacement on retry")
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos destroyed/mutated by failed rewrite retry: err=%v", err)
		}
		if got, err := f.Ancient("tx_infos", 0); err != nil || string(got) != "legacy-tx-0" {
			t.Fatalf("live tx_infos[0]=%q err=%v, want legacy-tx-0", got, err)
		}
	})
}

func TestRound24_RewriteRejectsContradictoryManifestAndRevertedReloadSelection(t *testing.T) {
	// Exact R23-P1-2 counterexamples:
	//   (a) Manifest referencing -txidless.gtv2 with TxInfoIDsCompacted=false ->
	//       rejected by validateV2ManifestIdentity, openV2Store, and RewriteV2TransactionInfos
	//       WITHOUT overwriting or unlinking the committed -txidless.gtv2!
	//   (b) During normal changed rewrite, manifest reverts to complete 3-table
	//       legacy manifest right before reload -> MUST fail ("did not select expected
	//       tx_infos file"), preserve HasUnresolvedV2Publication()==true, and NOT unlink legacy!
	directSrc := func(kind string, n uint64) ([]byte, error) {
		switch kind {
		case "bodies":
			return auditBodyPayload(n), nil
		case "tx_infos":
			return []byte(fmt.Sprintf("orig-tx-%d", n)), nil
		default:
			var r [32]byte
			binary.BigEndian.PutUint64(r[:8], n)
			return r[:], nil
		}
	}

	t.Run("contradictoryTxIdlessWithCompactedFalseRejectedWithoutSelfDelete", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))
		replPath := filepath.Join(dir, "v2", "tx_infos", v2RewrittenTxInfoSegmentName(0, 8))
		replBefore, err := os.ReadFile(replPath)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		rawM, err := os.ReadFile(manifestPath)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(rawM, &m); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		m.TxInfoIDsCompacted = false
		badMBytes, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, badMBytes, 0644); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if _, err := validateV2ManifestIdentity(v2ManifestName(0, 8), m); err == nil {
			_ = f.Close()
			t.Fatal("validateV2ManifestIdentity accepted -txidless.gtv2 with TxInfoIDsCompacted=false!")
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("again-"), txInfo...), 0, nil
			},
			BeforePublish: func() error { return errors.New("should never reach BeforePublish") },
		}); err == nil {
			_ = f.Close()
			t.Fatal("RewriteV2TransactionInfos accepted contradictory manifest!")
		}
		// Committed -txidless.gtv2 MUST remain byte-for-byte intact!
		if got, err := os.ReadFile(replPath); err != nil || !bytes.Equal(got, replBefore) {
			_ = f.Close()
			t.Fatalf("committed -txidless.gtv2 overwritten/deleted: len=%d want=%d err=%v", len(got), len(replBefore), err)
		}
		_ = f.Close()
		if bad, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); err == nil {
			_ = bad.Close()
			t.Fatal("NewFreezer accepted contradictory -txidless.gtv2 with TxInfoIDsCompacted=false!")
		}
	})

	t.Run("revertedManifestInNormalReloadRejectsWithoutUnlinkingLegacy", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		manifestPath := filepath.Join(manifestsDir, v2ManifestName(0, 8))
		origManifest, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		legacyPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
		legacyBefore, err := os.ReadFile(legacyPath)
		if err != nil {
			t.Fatal(err)
		}

		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		revertedOnce := false
		atomicRenameSyncDir = func(path string) error {
			if err := origAtomic(path); err != nil {
				return err
			}
			if !revertedOnce && filepath.Clean(path) == manifestsDir {
				revertedOnce = true
				return os.WriteFile(manifestPath, origManifest, 0644)
			}
			return nil
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err == nil || !strings.Contains(err.Error(), "did not select expected tx_infos file") {
			t.Fatalf("normal reload with reverted manifest err=%v, want did not select expected tx_infos file", err)
		}
		if !revertedOnce {
			t.Fatal("precondition: revert hook did not fire")
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("HasUnresolvedV2Publication cleared despite reverted manifest on reload")
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos unlinked/mutated despite reverted manifest: err=%v", err)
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

func TestRound24_DirectExpiryOnDiskExactRetryAfterMismatchedProbeAndRelativeRegistryKey(t *testing.T) {
	// Exact R23-P2-2 + Gemini metadata-only rewrite sync catch + §6 registry key:
	t.Run("directoryExactRetrySucceedsAfterMismatchedProbeRecordsDurableCoverage", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		v2Base := filepath.Clean(filepath.Join(dir, "v2"))
		tailPath := filepath.Join(v2Base, v2TailFilename)
		dirFail := errors.New("injected tail.json post-rename dir sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == v2Base {
				if _, stErr := os.Stat(tailPath); stErr == nil {
					return dirFail
				}
			}
			return origAtomic(path)
		}
		if err := f.AdvanceExpiredV2Range(0, 8); !errors.Is(err, dirFail) {
			t.Fatalf("initial AdvanceExpiredV2Range(0,8) err=%v, want %v", err, dirFail)
		}
		atomicRenameSyncDir = origAtomic
		// Mismatched (0,16) records v2DurableCoverage=8 > installedCov=0!
		if err := f.AdvanceExpiredV2Range(0, 16); err == nil {
			t.Fatal("mismatched AdvanceExpiredV2Range(0,16) unexpectedly succeeded")
		}
		if f.v2DurableCoverage.Load() != 8 || f.V2Coverage() != 0 {
			t.Fatalf("precondition durableCov=%d installedCov=%d, want 8/0", f.v2DurableCoverage.Load(), f.V2Coverage())
		}
		// Directory-based exact retry check for (0,8) MUST succeed!
		if retryAhead, err := CheckDirectV2ExpiryOnDiskState(dir, 0, 0, 0, 8); err != nil || !retryAhead {
			t.Fatalf("CheckDirectV2ExpiryOnDiskState(0,8) = (%v, %v), want (true, nil)", retryAhead, err)
		}
		// Directory-based mismatched check for (0,16) MUST still reject!
		if _, err := CheckDirectV2ExpiryOnDiskState(dir, 0, 0, 0, 16); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("CheckDirectV2ExpiryOnDiskState(0,16) err=%v, want ErrUnresolvedV2Publication", err)
		}
		// Completing exact retry succeeds cleanly.
		if err := f.AdvanceExpiredV2Range(0, 8); err != nil {
			t.Fatalf("exact retry AdvanceExpiredV2Range(0,8): %v", err)
		}
	})

	t.Run("metadataOnlyRewritePendingSyncBlocksOnDiskParity", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected metadata-only rewrite manifests dir sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return syncFail
			}
			return origAtomic(path)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return txInfo, 0, nil // unchanged bytes -> same filename, metadata-only update!
			},
		}); !errors.Is(err, syncFail) {
			t.Fatalf("metadata-only rewrite err=%v, want %v", err, syncFail)
		}
		atomicRenameSyncDir = origAtomic
		if !f.v2RewriteManifestsSyncPending.Load() {
			t.Fatal("precondition: expected v2RewriteManifestsSyncPending==true")
		}
		if _, err := CheckRetainedV2ExpiryOnDisk(dir, 8, 0, 8); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("CheckRetainedV2ExpiryOnDisk with metadata-only sync pending err=%v, want ErrUnresolvedV2Publication", err)
		}
	})

	t.Run("relativeOpenMatchesAbsoluteLookupAndUnregistersCleanly", func(t *testing.T) {
		parent := t.TempDir()
		origWD, err := os.Getwd()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chdir(parent); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chdir(origWD) })
		relDir := filepath.Join("rel-ancient", "store")
		absDir := filepath.Join(parent, relDir)
		f, err := NewFreezer(relDir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatalf("NewFreezer relative path: %v", err)
		}
		if got := lookupOpenWritableFreezer(absDir); got != f {
			_ = f.Close()
			t.Fatalf("lookupOpenWritableFreezer(absDir)=%p, want %p (opened via relative path %q)", got, f, relDir)
		}
		if got := lookupOpenWritableFreezer(relDir); got != f {
			_ = f.Close()
			t.Fatalf("lookupOpenWritableFreezer(relDir)=%p, want %p", got, f)
		}
		// §6 tightening: changing process CWD after relative open MUST NOT redirect
		// operational paths (datadir, ModifyAncients, MigrateV2, VerifyPersistentRange)
		// or break registry removal on Close!
		otherWD := t.TempDir()
		if err := os.Chdir(otherWD); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if datadir, err := f.AncientDatadir(); err != nil || !filepath.IsAbs(datadir) {
			_ = f.Close()
			t.Fatalf("AncientDatadir()=%q err=%v, want absolute path", datadir, err)
		}
		auditSeedFreezerV1(t, f, 8)
		if err := f.VerifyPersistentRange(0, 8, "bodies", "tx_infos", "state_roots"); err != nil {
			_ = f.Close()
			t.Fatalf("VerifyPersistentRange after os.Chdir: %v", err)
		}
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 after os.Chdir: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		if got := lookupOpenWritableFreezer(absDir); got != nil {
			t.Fatalf("lookupOpenWritableFreezer(absDir) after Close=%p, want nil", got)
		}
	})
}

func TestRound24_MultiTableTruncateHeadRejectsDetachedHeadAndReadOnlyEarlierShard(t *testing.T) {
	// Exact R23-P2-4 counterexamples:
	//   (a) Unlink current head shard tx_infos.0003.rdat while FD stays open ->
	//       TruncateHead(7) MUST reject without mutating bodies, recoveryErr==nil!
	//   (b) chmod 0444 earlier target shard tx_infos.0000.rdat ->
	//       TruncateHead(2) MUST reject BEFORE mutating bodies, recoveryErr==nil!
	cfg := map[string]TableConfig{
		"bodies":   {NoSnappy: true, Prunable: true},
		"tx_infos": {NoSnappy: true, Prunable: true},
	}
	seedTwoTable := func(t *testing.T) (string, *Freezer, map[string][]byte) {
		t.Helper()
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, cfg) // 2 rows of 32B per shard -> 4 shards (0000..0003)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			for n := uint64(0); n < 8; n++ {
				var row [32]byte
				binary.BigEndian.PutUint64(row[:8], n+1)
				if err := op.AppendRaw("bodies", n, row[:]); err != nil {
					return err
				}
				if err := op.AppendRaw("tx_infos", n, row[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		before := make(map[string][]byte)
		for _, fn := range []string{
			"bodies.ridx", "bodies.meta",
			"bodies.0000.rdat", "bodies.0001.rdat", "bodies.0002.rdat", "bodies.0003.rdat",
		} {
			b, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil {
				_ = f.Close()
				t.Fatal(rErr)
			}
			before[fn] = b
		}
		return dir, f, before
	}

	t.Run("unlinkedDetachedHeadRejectedWithoutMutatingSibling", func(t *testing.T) {
		dir, f, before := seedTwoTable(t)
		defer f.Close()
		if err := os.Remove(filepath.Join(dir, "tx_infos.0003.rdat")); err != nil {
			t.Fatal(err)
		}
		if _, err := f.TruncateHead(7); err == nil {
			t.Fatal("TruncateHead(7) unexpectedly succeeded with unlinked detached head tx_infos.0003.rdat!")
		}
		if recErr := f.checkRecoveryErr(); recErr != nil {
			t.Fatalf("preflight-rejected detached-head TruncateHead latched recoveryErr=%v", recErr)
		}
		for fn, want := range before {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("healthy sibling %s mutated on rejected detached-head TruncateHead: err=%v", fn, rErr)
			}
		}
	})

	t.Run("nonWritableEarlierTargetShardRejectedWithoutMutatingSibling", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0444 non-writable target shard EACCES check requires non-root")
		}
		dir, f, before := seedTwoTable(t)
		defer f.Close()
		target := filepath.Join(dir, "tx_infos.0000.rdat")
		t.Cleanup(func() { _ = os.Chmod(target, 0644) })
		if err := os.Chmod(target, 0444); err != nil {
			t.Fatal(err)
		}
		if _, err := f.TruncateHead(2); err == nil {
			t.Fatal("TruncateHead(2) unexpectedly succeeded with non-writable earlier shard tx_infos.0000.rdat!")
		}
		if recErr := f.checkRecoveryErr(); recErr != nil {
			t.Fatalf("preflight-rejected read-only-shard TruncateHead latched recoveryErr=%v", recErr)
		}
		for fn, want := range before {
			got, rErr := os.ReadFile(filepath.Join(dir, fn))
			if rErr != nil || !bytes.Equal(got, want) {
				t.Fatalf("healthy sibling %s mutated on rejected read-only-shard TruncateHead: err=%v", fn, rErr)
			}
		}
	})
}

func TestRound25_VerifyPersistentRangeManifestTailIdentityAndBoundedFrames(t *testing.T) {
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

	t.Run("v2MissingManifestReplacedSegmentAndTailMismatchRejected", func(t *testing.T) {
		// R24-P1-1: VerifyPersistentRange MUST bind to persisted manifests,
		// persisted tail state, and installed descriptor identity (os.SameFile).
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 8, "bodies", "tx_infos", "state_roots"); err != nil {
			t.Fatalf("healthy VerifyPersistentRange: %v", err)
		}

		// (1) Remove [0,8) manifest while segment files remain intact.
		manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))
		savedManifest, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(manifestPath); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 8, "bodies", "tx_infos"); err == nil || !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("VerifyPersistentRange with deleted manifest err=%v, want os.ErrNotExist", err)
		}
		if err := os.WriteFile(manifestPath, savedManifest, 0644); err != nil {
			t.Fatal(err)
		}

		// (2) Replace tx_infos segment pathname with a different valid inode of identical geometry.
		segPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
		origBytes, err := os.ReadFile(segPath)
		if err != nil {
			t.Fatal(err)
		}
		tmpRepl := segPath + ".swap"
		if err := os.WriteFile(tmpRepl, origBytes, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmpRepl, segPath); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 8, "tx_infos"); err == nil || !strings.Contains(err.Error(), "identity changed") {
			t.Fatalf("VerifyPersistentRange with replaced inode err=%v, want identity changed", err)
		}

		// (3) Persisted tail ahead of installed tail fails closed.
		if err := writeV2TailState(filepath.Join(dir, "v2"), v2TailState{Version: v2TailVersion, Tail: 8, Head: 8}); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 8, "bodies"); !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("VerifyPersistentRange with conflicting tail.json err=%v, want ErrUnresolvedV2Publication", err)
		}
	})

	t.Run("onDiskFallbackReturnsUnverifiedForV1OnlyAndMixedStores", func(t *testing.T) {
		// R24-P1-2(A): VerifyPersistentRangeOnDisk MUST return verified=false (never true!)
		// when no live writable *Freezer is registered and V1 data exists in [from, to).
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		auditSeedFreezerV1(t, f, 16)
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		// Pure V1 store, closed (no registered writable freezer): must return (false, nil).
		verified, err := VerifyPersistentRangeOnDisk(dir, 0, 16, "bodies", "tx_infos")
		if err != nil || verified {
			t.Fatalf("VerifyPersistentRangeOnDisk(V1-only closed) = (%v, %v), want (false, nil)", verified, err)
		}
		// Mixed V2 [0,8) + V1 [8,16), closed: requesting [0,16) must return (false, nil),
		// while requesting pure V2 [0,8) returns (true, nil)!
		f2, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f2.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			_ = f2.Close()
			t.Fatal(err)
		}
		if err := f2.Close(); err != nil {
			t.Fatal(err)
		}
		verified, err = VerifyPersistentRangeOnDisk(dir, 0, 16, "bodies", "tx_infos")
		if err != nil || verified {
			t.Fatalf("VerifyPersistentRangeOnDisk(mixed [0,16) closed) = (%v, %v), want (false, nil)", verified, err)
		}
		verified, err = VerifyPersistentRangeOnDisk(dir, 0, 8, "bodies", "tx_infos")
		if err != nil || !verified {
			t.Fatalf("VerifyPersistentRangeOnDisk(V2-covered [0,8) closed) = (%v, %v), want (true, nil)", verified, err)
		}
	})

	t.Run("v1DetachedIndexMetaMalformedStateRootsAndDecreasingOffsetsRejected", func(t *testing.T) {
		// R24-P1-3 & R24-P2-6:
		//   (1) Unlinked bodies.cidx fails VerifyPersistentRange even while FD is open.
		//   (2) Unlinked bodies.meta fails VerifyPersistentRange.
		//   (3) Intermediate state_roots index offset shifted 32->31 (rows 31B & 33B) fails VerifyPersistentRange.
		//   (4) Decreasing same-shard offsets (prev=64, cur=32) fail VerifyPersistentRange AND Retrieve without OOM.
		t.Run("unlinkedIndexAndMeta", func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			auditSeedFreezerV1(t, f, 8)
			if err := f.VerifyPersistentRange(0, 8, "bodies", "tx_infos", "state_roots"); err != nil {
				t.Fatalf("healthy V1 VerifyPersistentRange: %v", err)
			}
			cidxPath := filepath.Join(dir, "bodies.cidx")
			savedIdx, err := os.ReadFile(cidxPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(cidxPath); err != nil {
				t.Fatal(err)
			}
			if err := f.VerifyPersistentRange(0, 8, "bodies"); err == nil || !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("VerifyPersistentRange with unlinked bodies.cidx err=%v, want os.ErrNotExist", err)
			}
			// Re-creating a distinct inode at bodies.cidx must also fail SameFile check.
			if err := os.WriteFile(cidxPath, savedIdx, 0644); err != nil {
				t.Fatal(err)
			}
			if err := f.VerifyPersistentRange(0, 8, "bodies"); err == nil || !strings.Contains(err.Error(), "no longer matches open descriptor") {
				t.Fatalf("VerifyPersistentRange with replaced bodies.cidx err=%v, want descriptor mismatch", err)
			}

			// Unlinked tx_infos.meta must fail VerifyPersistentRange.
			if err := os.Remove(filepath.Join(dir, "tx_infos.meta")); err != nil {
				t.Fatal(err)
			}
			if err := f.VerifyPersistentRange(0, 8, "tx_infos"); err == nil || !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("VerifyPersistentRange with unlinked tx_infos.meta err=%v, want os.ErrNotExist", err)
			}
		})

		t.Run("malformed31B33BStateRootsAndDecreasingOffsets", func(t *testing.T) {
			dir := t.TempDir()
			f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			auditSeedFreezerV1(t, f, 4)

			// Shift state_roots index entry #1 end offset from 32 -> 31 (producing 31B & 33B rows!).
			srTable := f.tables["state_roots"]
			var origEntry [indexEntrySize]byte
			if _, err := srTable.index.ReadAt(origEntry[:], indexEntrySize); err != nil {
				t.Fatal(err)
			}
			var shifted indexEntry
			shifted.unmarshalBinary(origEntry[:])
			if shifted.offset != 32 {
				t.Fatalf("precondition: state_roots entry 1 offset=%d, want 32", shifted.offset)
			}
			shifted.offset = 31
			if _, err := srTable.index.WriteAt(shifted.append(nil), indexEntrySize); err != nil {
				t.Fatal(err)
			}
			if err := f.VerifyPersistentRange(0, 2, "state_roots"); err == nil || !strings.Contains(err.Error(), "invalid length 31") {
				t.Fatalf("VerifyPersistentRange with 31B/33B state_roots err=%v, want invalid length 31", err)
			}

			// Corrupt entry #2 to offset 16 < entry #1 offset 31 (decreasing same-shard offset!).
			var decEntry indexEntry
			decEntry.filenum = shifted.filenum
			decEntry.offset = 16
			if _, err := srTable.index.WriteAt(decEntry.append(nil), 2*indexEntrySize); err != nil {
				t.Fatal(err)
			}
			if err := f.VerifyPersistentRange(1, 2, "state_roots"); err == nil || !strings.Contains(err.Error(), "decreasing index offset") {
				t.Fatalf("VerifyPersistentRange with decreasing offset err=%v, want decreasing index offset", err)
			}
			if _, err := srTable.Retrieve(1); err == nil || !strings.Contains(err.Error(), "decreasing index offset") {
				t.Fatalf("table.Retrieve with decreasing offset err=%v, want decreasing index offset", err)
			}
		})
	})

	t.Run("v1BoundedStreamingWindowsAndContextCancel", func(t *testing.T) {
		// R24-P2-6: VerifyPersistentRangeContext streams in v1VerifyIndexWindow (4096)
		// chunks and honors context cancellation promptly.
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 4*1024*1024, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		const totalRows = 4500
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < totalRows; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		beforeWin := v1PersistentVerifyWindowCount.Load()
		beforeRows := v1PersistentVerifyRowCount.Load()
		if err := f.VerifyPersistentRangeContext(context.Background(), 0, totalRows, "state_roots"); err != nil {
			t.Fatalf("VerifyPersistentRangeContext(4500 rows): %v", err)
		}
		if gotWin := v1PersistentVerifyWindowCount.Load() - beforeWin; gotWin != 2 {
			t.Fatalf("v1PersistentVerifyWindowCount delta=%d, want 2 (4096 + 404)", gotWin)
		}
		if gotRows := v1PersistentVerifyRowCount.Load() - beforeRows; gotRows != totalRows {
			t.Fatalf("v1PersistentVerifyRowCount delta=%d, want %d", gotRows, totalRows)
		}
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		beforeWin = v1PersistentVerifyWindowCount.Load()
		if err := f.VerifyPersistentRangeContext(cancelCtx, 0, totalRows, "state_roots"); !errors.Is(err, context.Canceled) {
			t.Fatalf("VerifyPersistentRangeContext(pre-canceled) err=%v, want context.Canceled", err)
		}
		if gotWin := v1PersistentVerifyWindowCount.Load() - beforeWin; gotWin != 0 {
			t.Fatalf("pre-canceled V1 verify scanned %d windows, want 0", gotWin)
		}
		// §5 tightening: cancel MID-VERIFICATION between window 0 (4096 rows)
		// and window 1 (404 rows) and assert bounded additional work (1 window, 4096 rows)!
		midCtx, midCancel := context.WithCancel(context.Background())
		origV1Hook := v1PersistentVerifyAfterWindowHook
		v1PersistentVerifyAfterWindowHook = func(winIdx int) {
			if winIdx == 0 {
				midCancel()
			}
		}
		beforeWin = v1PersistentVerifyWindowCount.Load()
		beforeRows = v1PersistentVerifyRowCount.Load()
		midErr := f.VerifyPersistentRangeContext(midCtx, 0, totalRows, "state_roots")
		v1PersistentVerifyAfterWindowHook = origV1Hook
		if !errors.Is(midErr, context.Canceled) {
			t.Fatalf("VerifyPersistentRangeContext(mid-window cancel) err=%v, want context.Canceled", midErr)
		}
		if gotWin := v1PersistentVerifyWindowCount.Load() - beforeWin; gotWin != 1 {
			t.Fatalf("mid-canceled V1 verify scanned %d windows, want 1", gotWin)
		}
		if gotRows := v1PersistentVerifyRowCount.Load() - beforeRows; gotRows != v1VerifyIndexWindow {
			t.Fatalf("mid-canceled V1 verify scanned %d rows, want %d", gotRows, v1VerifyIndexWindow)
		}
	})

	t.Run("v2BoundedIntersectingFrameVerifyAvoidsFullSegmentDecompression", func(t *testing.T) {
		// R24-P2-9 & R25-P2-6: Verifying a single-block batch [0,1) inside a
		// 16-frame V2 segment MUST decode ONLY 1 intersecting frame, read 0
		// header/frame-table bytes via live-reader reuse, and honor mid-frame ctx cancel.
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 64,
			FrameBlocks:   4, // 16 frames
			Online:        true,
			SourceHead:    64,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		beforeFrames := v2PersistentVerifyFrameCount.Load()
		beforeStructBytes := v2PersistentVerifyHeaderTableBytes.Load()
		if err := f.VerifyPersistentRangeContext(context.Background(), 0, 1, "state_roots"); err != nil {
			t.Fatalf("VerifyPersistentRangeContext([0,1)): %v", err)
		}
		if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 1 {
			t.Fatalf("v2PersistentVerifyFrameCount delta for [0,1) in 16-frame segment = %d, want 1", delta)
		}
		if delta := v2PersistentVerifyHeaderTableBytes.Load() - beforeStructBytes; delta != 0 {
			t.Fatalf("v2PersistentVerifyHeaderTableBytes delta for live-reader reuse = %d, want 0", delta)
		}
		// Crossing a 2-frame boundary [3,5) verifies exactly 2 frames with 0 structural reads.
		beforeFrames = v2PersistentVerifyFrameCount.Load()
		beforeStructBytes = v2PersistentVerifyHeaderTableBytes.Load()
		if err := f.VerifyPersistentRangeContext(context.Background(), 3, 5, "state_roots"); err != nil {
			t.Fatalf("VerifyPersistentRangeContext([3,5)): %v", err)
		}
		if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 2 {
			t.Fatalf("v2PersistentVerifyFrameCount delta for [3,5) = %d, want 2", delta)
		}
		if delta := v2PersistentVerifyHeaderTableBytes.Load() - beforeStructBytes; delta != 0 {
			t.Fatalf("v2PersistentVerifyHeaderTableBytes delta for [3,5) = %d, want 0", delta)
		}
		// Pre-canceled context stops before decoding any frame.
		beforeFrames = v2PersistentVerifyFrameCount.Load()
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := f.VerifyPersistentRangeContext(cancelCtx, 0, 64, "state_roots"); !errors.Is(err, context.Canceled) {
			t.Fatalf("VerifyPersistentRangeContext(canceled) err=%v, want context.Canceled", err)
		}
		if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 0 {
			t.Fatalf("cancelled VerifyPersistentRangeContext decoded %d frames, want 0", delta)
		}
		// §5 tightening: cancel MID-VERIFICATION between frame 1 and frame 2 of a
		// 16-frame verification and assert bounded work (exactly 2 frames decoded)!
		midCtx, midCancel := context.WithCancel(context.Background())
		origV2Hook := v2PersistentVerifyAfterFrameHook
		v2PersistentVerifyAfterFrameHook = func(frameIdx int) {
			if frameIdx == 1 {
				midCancel()
			}
		}
		beforeFrames = v2PersistentVerifyFrameCount.Load()
		midErr := f.VerifyPersistentRangeContext(midCtx, 0, 64, "state_roots")
		v2PersistentVerifyAfterFrameHook = origV2Hook
		if !errors.Is(midErr, context.Canceled) {
			t.Fatalf("VerifyPersistentRangeContext(mid-frame cancel) err=%v, want context.Canceled", midErr)
		}
		if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 2 {
			t.Fatalf("mid-canceled V2 verify decoded %d frames, want 2", delta)
		}
	})
}

func TestRound25_ExpireTransactionIndexTailAuthorizesTailIndependently(t *testing.T) {
	// Exact R24-P1-4 & R25-P1-5 counterexamples:
	//   - Live V2 coverage 16 + tx-index runs [0,8) and [8,16).
	//   - Replace tx-index/manifest.json with empty {Version:1, TailBlock:16, Runs:[]}.
	//   - ExpireTransactionIndexTail(8) MUST FAIL CLOSED, keep live [0,16), and
	//     preserve BOTH [0,8) and [8,16) .gtxi runs on disk!
	//   - R25-P1-5 / §5 tightening: Close and immediately reopen writable WITHOUT
	//     restoring the manifest -> startup MUST FAIL CLOSED and BOTH [0,8) and
	//     [8,16) .gtxi runs MUST survive intact on disk!
	//   - Positive control: after restoring valid manifest and reopening, compacting
	//     [0,8)+[8,16) into straddling [0,16) allows ExpireTransactionIndexTail(8)
	//     to succeed with newTail=0.
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	auditSeedFreezerV1(t, f, 16)
	for seg := uint64(0); seg < 2; seg++ {
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], number+1)
				return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
			},
		}); err != nil {
			_ = f.Close()
			t.Fatalf("MigrateV2 seg %d: %v", seg, err)
		}
	}
	if f.TransactionIndexTail() != 0 || f.TransactionIndexCoverage() != 16 {
		_ = f.Close()
		t.Fatalf("precondition: txIndex [%d,%d), want [0,16)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	savedManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	run0Path := TransactionIndexRunPath(dir, 0, 8)
	run0Before, err := os.ReadFile(run0Path)
	if err != nil || len(run0Before) == 0 {
		_ = f.Close()
		t.Fatalf("precondition: run [0,8) missing: err=%v", err)
	}
	run8Path := TransactionIndexRunPath(dir, 8, 16)
	run8Before, err := os.ReadFile(run8Path)
	if err != nil || len(run8Before) == 0 {
		_ = f.Close()
		t.Fatalf("precondition: run [8,16) missing: err=%v", err)
	}

	// Replace manifest with an empty TailBlock=16 manifest.
	emptyAt16, err := json.MarshalIndent(transactionIndexManifest{
		Version:   transactionIndexManifestVersion,
		TailBlock: 16,
	}, "", "  ")
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, emptyAt16, 0644); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if _, err := f.ExpireTransactionIndexTail(8); err == nil || !strings.Contains(err.Error(), "exceeds authorized bound") {
		_ = f.Close()
		t.Fatalf("ExpireTransactionIndexTail(8) over empty TailBlock=16 manifest err=%v, want exceeds authorized bound", err)
	}
	if f.TransactionIndexTail() != 0 || f.TransactionIndexCoverage() != 16 {
		_ = f.Close()
		t.Fatalf("live txIndex mutated after rejected expiry: [%d,%d), want [0,16)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	if got, rErr := os.ReadFile(run0Path); rErr != nil || !bytes.Equal(got, run0Before) {
		_ = f.Close()
		t.Fatalf("run [0,8) deleted/mutated after rejected expiry: err=%v", rErr)
	}
	if got, rErr := os.ReadFile(run8Path); rErr != nil || !bytes.Equal(got, run8Before) {
		_ = f.Close()
		t.Fatalf("retained run [8,16) deleted/mutated after rejected expiry: err=%v", rErr)
	}

	// R25-P1-5: Close and IMMEDIATELY reopen writable WITHOUT restoring the
	// manifest! Writable startup MUST FAIL CLOSED and preserve BOTH [0,8) and
	// [8,16) .gtxi runs intact on disk!
	if err := f.Close(); err != nil {
		t.Fatalf("Close before R25-P1-5 restart: %v", err)
	}
	if bad, reopenErr := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs()); reopenErr == nil {
		_ = bad.Close()
		t.Fatal("writable NewFreezer succeeded over unexplained empty TailBlock=16 manifest with unreferenced [0,8)/[8,16) runs!")
	} else if !strings.Contains(reopenErr.Error(), "exceeds ancient V2 tail") {
		t.Fatalf("writable NewFreezer over unexplained TailBlock=16 err=%v, want exceeds ancient V2 tail", reopenErr)
	}
	if got, rErr := os.ReadFile(run0Path); rErr != nil || !bytes.Equal(got, run0Before) {
		t.Fatalf("run [0,8) deleted/mutated during rejected writable restart: err=%v", rErr)
	}
	if got, rErr := os.ReadFile(run8Path); rErr != nil || !bytes.Equal(got, run8Before) {
		t.Fatalf("retained run [8,16) deleted/mutated during rejected writable restart: err=%v", rErr)
	}

	// Restore valid manifest, reopen, compact [0,8)+[8,16) into one straddling
	// [0,16) run, and verify legitimate ExpireTransactionIndexTail(8) returns 0!
	if err := os.WriteFile(manifestPath, savedManifest, 0644); err != nil {
		t.Fatal(err)
	}
	f2, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatalf("reopen after restoring valid manifest: %v", err)
	}
	defer f2.Close()
	if merged, err := f2.CompactTransactionIndexTail(); err != nil || !merged {
		t.Fatalf("CompactTransactionIndexTail merged=%v err=%v, want true/nil", merged, err)
	}
	if gotTail, err := f2.ExpireTransactionIndexTail(8); err != nil || gotTail != 0 {
		t.Fatalf("ExpireTransactionIndexTail(8) with straddling [0,16) run = (%d, %v), want (0, nil)", gotTail, err)
	}
	if f2.TransactionIndexCoverage() != 16 {
		t.Fatalf("straddling [0,16) coverage lost: %d", f2.TransactionIndexCoverage())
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

func TestRound25_RewriteReloadRejectsHardlinkAndCorruptCanonicalBeforeInstall(t *testing.T) {
	// Exact R24-P2-1 counterexamples:
	//   (a) In-process retry reload with hardlinked replacement -> fails closed with
	//       "aliases legacy file" BEFORE f.replaceV2Store or clearPendingV2Publication!
	//   (b) Retry reload over metadata-only compacted manifest pointing to a corrupted
	//       canonical file -> fails closed with "checksum mismatch" BEFORE install!
	//   (c) Normal reload with post-publish payload corruption -> fails closed BEFORE
	//       install or legacy unlink!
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

	setupPostRename := func(t *testing.T) (string, *Freezer, string, string, []byte) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		syncFail := errors.New("injected post-rename rewrite sync failure")
		atomicRenameSyncDir = func(path string) error {
			if filepath.Clean(path) == manifestsDir {
				return syncFail
			}
			return origAtomic(path)
		}
		_, rwErr := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		})
		atomicRenameSyncDir = origAtomic
		if !errors.Is(rwErr, syncFail) {
			_ = f.Close()
			t.Fatalf("setup rewrite err=%v, want %v", rwErr, syncFail)
		}
		legacyPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
		replPath := filepath.Join(dir, "v2", "tx_infos", v2RewrittenTxInfoSegmentName(0, 8))
		legacyBefore, err := os.ReadFile(legacyPath)
		if err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		return dir, f, legacyPath, replPath, legacyBefore
	}

	t.Run("inProcessRetryHardlinkRejectedBeforeStoreSwapAndPendingClear", func(t *testing.T) {
		_, f, legacyPath, replPath, legacyBefore := setupPostRename(t)
		defer f.Close()
		if err := os.Remove(replPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(legacyPath, replPath); err != nil {
			t.Fatal(err)
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err == nil || !strings.Contains(err.Error(), "aliases legacy file") {
			t.Fatalf("in-process hardlink retry err=%v, want aliases legacy file", err)
		}
		if !f.v2SegmentMatchesFile("tx_infos", 0, v2SegmentName(0, 8)) {
			t.Fatal("hardlinked replacement was installed into live f.v2 before rejection!")
		}
		if !f.HasUnresolvedV2Publication() || !f.hasPendingManifestRewrite() {
			t.Fatalf("pending publication cleared despite hardlink rejection: unresolved=%v pendingRewrite=%v",
				f.HasUnresolvedV2Publication(), f.hasPendingManifestRewrite())
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy file destroyed/mutated on hardlink retry: err=%v", err)
		}
	})

	t.Run("retryCanonicalFilenameReloadStillVerifiesPayload", func(t *testing.T) {
		dir, f, legacyPath, replPath, _ := setupPostRename(t)
		defer f.Close()
		// Cleanly complete the rewritten replacement first so live f.v2 points to -txidless.gtv2.
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err != nil {
			t.Fatalf("clean rewrite: %v", err)
		}
		// Now plant a CORRUPT canonical file + metadata-only compacted manifest selecting canonical!
		corruptCanonical, err := os.ReadFile(replPath)
		if err != nil {
			t.Fatal(err)
		}
		corruptCanonical[len(corruptCanonical)-1] ^= 0xff
		if err := os.WriteFile(legacyPath, corruptCanonical, 0644); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, "v2", "manifests", v2ManifestName(0, 8))
		mRaw, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		var m v2Manifest
		if err := json.Unmarshal(mRaw, &m); err != nil {
			t.Fatal(err)
		}
		m.Tables["tx_infos"] = v2SegmentName(0, 8)
		m.TxInfoIDsCompacted = true
		mOut, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(manifestPath, mOut, 0644); err != nil {
			t.Fatal(err)
		}
		f.setPendingManifestRewrite()

		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return txInfo, 0, nil
			},
		}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("canonical-file retry reload over corrupt payload err=%v, want checksum mismatch", err)
		}
		if !f.v2SegmentMatchesFile("tx_infos", 0, v2RewrittenTxInfoSegmentName(0, 8)) {
			t.Fatal("corrupted canonical file replaced live -txidless.gtv2!")
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("pending state cleared despite corrupt canonical reload!")
		}
	})

	t.Run("normalReloadPostPublishPayloadCorruptionRejectedBeforeInstall", func(t *testing.T) {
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
			SourceHead:    8,
			Source:        directSrc,
		}); err != nil {
			t.Fatal(err)
		}
		legacyPath := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(0, 8))
		replPath := filepath.Join(dir, "v2", "tx_infos", v2RewrittenTxInfoSegmentName(0, 8))
		legacyBefore, err := os.ReadFile(legacyPath)
		if err != nil {
			t.Fatal(err)
		}
		origAtomic := atomicRenameSyncDir
		defer func() { atomicRenameSyncDir = origAtomic }()
		manifestsDir := filepath.Clean(filepath.Join(dir, "v2", "manifests"))
		corrupted := false
		atomicRenameSyncDir = func(path string) error {
			if err := origAtomic(path); err != nil {
				return err
			}
			if !corrupted && filepath.Clean(path) == manifestsDir {
				corrupted = true
				raw, rErr := os.ReadFile(replPath)
				if rErr != nil {
					return rErr
				}
				raw[len(raw)-1] ^= 0xff
				return os.WriteFile(replPath, raw, 0644)
			}
			return nil
		}
		if _, err := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
			Transform: func(_ uint64, txInfo, _ []byte) ([]byte, uint64, error) {
				return append([]byte("rw-"), txInfo...), 0, nil
			},
		}); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
			t.Fatalf("normal reload post-publish corruption err=%v, want checksum mismatch", err)
		}
		if !f.v2SegmentMatchesFile("tx_infos", 0, v2SegmentName(0, 8)) {
			t.Fatal("corrupt replacement installed during normal reload!")
		}
		if got, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(got, legacyBefore) {
			t.Fatalf("legacy tx_infos unlinked/mutated during rejected normal reload: err=%v", err)
		}
	})
}

func TestRound25_PublishedFusedTxIndexBoundaryPreservedAcrossRetries(t *testing.T) {
	// Exact R24-P2-2 counterexample:
	//   - Publish [0,8) + [8,16) with fused tx-index; restore saved [0,8) manifest
	//     during "complete" -> first offline MigrateV2 rejects coverage 8 < 16.
	//   - Retry MigrateV2 on the SAME *Freezer -> reconciliation MUST STILL reject
	//     coverage 8 < 16 (never forgetting v2DurableTxIndexCoverage == 16!).
	//   - Negative control: interruption BEFORE PublishTransactionIndexRun keeps
	//     v2DurableTxIndexCoverage == 8 so retry without fused index CAN recover!
	t.Run("postIndexPublishObligationSurvivesRetry", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], number+1)
				return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
		savedAt8, err := os.ReadFile(manifestPath)
		if err != nil {
			t.Fatal(err)
		}
		restored := false
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        false, // triggers final reload after segment [8,16)
			KeepV1:        true,
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], number+1)
				return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
			},
			Progress: func(p V2MigrationProgress) {
				if p.Stage == "complete" && p.End == 16 && !restored {
					restored = true
					if wErr := os.WriteFile(manifestPath, savedAt8, 0644); wErr != nil {
						t.Errorf("restore [0,8) manifest: %v", wErr)
					}
				}
			},
		})
		if err == nil || !strings.Contains(err.Error(), "regressed below required coverage 16") {
			t.Fatalf("first MigrateV2 err=%v, want regressed below required coverage 16", err)
		}
		// Retry on the SAME freezer: MUST NOT reconcile down to txIndex coverage 8!
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err == nil || !strings.Contains(err.Error(), "regressed below required coverage 16") {
			t.Fatalf("retry MigrateV2 forgot published fused end 16! err=%v", err)
		}
		if f.V2Coverage() != 8 || f.TransactionIndexCoverage() != 8 {
			t.Fatalf("live store regressed on retry: v2Cov=%d txCov=%d, want 8/8", f.V2Coverage(), f.TransactionIndexCoverage())
		}
	})

	t.Run("preIndexPublishInterruptionAllowsRecoveryWithoutFusedIndex", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], number+1)
				return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
			},
		}); err != nil {
			t.Fatal(err)
		}
		preFail := errors.New("injected BeforeTransactionIndexPublish failure")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
			TransactionIndexEntries: func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
				var h [32]byte
				binary.BigEndian.PutUint64(h[:8], number+1)
				return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
			},
			BeforeTransactionIndexPublish: func() error {
				return preFail
			},
		}); !errors.Is(err, preFail) {
			t.Fatalf("pre-index fail err=%v, want %v", err, preFail)
		}
		// Interruption occurred BEFORE PublishTransactionIndexRun, so retry MUST recover V2 [8,16) cleanly!
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			MaxSegments:   1,
			Online:        true,
			KeepV1:        true,
		}); err != nil {
			t.Fatalf("retry after pre-index-publish interruption failed: %v", err)
		}
		if f.V2Coverage() != 16 || f.TransactionIndexCoverage() != 8 {
			t.Fatalf("post-recovery bounds v2Cov=%d txCov=%d, want 16/8", f.V2Coverage(), f.TransactionIndexCoverage())
		}
	})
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

func TestRound25_TruncateHeadRejectsAtomicallyReplacedEarlierOpenShard(t *testing.T) {
	// Exact R24-P2-5 counterexample:
	//   - 4-shard two-table fixture.
	//   - Atomically replace tx_infos.0000.rdat with a different writable 64B file
	//     while t.files[0] remains open.
	//   - TruncateHead(2) MUST reject before mutating bodies, recoveryErr==nil!
	cfg := map[string]TableConfig{
		"bodies":   {NoSnappy: true, Prunable: true},
		"tx_infos": {NoSnappy: true, Prunable: true},
	}
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 64, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		for n := uint64(0); n < 8; n++ {
			var row [32]byte
			binary.BigEndian.PutUint64(row[:8], n+1)
			if err := op.AppendRaw("bodies", n, row[:]); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, row[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	bodiesIdxBefore, err := os.ReadFile(filepath.Join(dir, "bodies.ridx"))
	if err != nil {
		t.Fatal(err)
	}
	// Atomically replace earlier open shard tx_infos.0000.rdat with a different 64B file.
	target := filepath.Join(dir, "tx_infos.0000.rdat")
	replacement := bytes.Repeat([]byte{0xEE}, 64)
	tmp := target + ".replace"
	if err := os.WriteFile(tmp, replacement, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, target); err != nil {
		t.Fatal(err)
	}
	if _, err := f.TruncateHead(2); err == nil || !strings.Contains(err.Error(), "no longer matches open descriptor") {
		t.Fatalf("TruncateHead(2) over atomically replaced earlier shard err=%v, want descriptor mismatch", err)
	}
	if recErr := f.checkRecoveryErr(); recErr != nil {
		t.Fatalf("preflight-rejected replaced-shard TruncateHead latched recoveryErr=%v", recErr)
	}
	if got, err := os.ReadFile(filepath.Join(dir, "bodies.ridx")); err != nil || !bytes.Equal(got, bodiesIdxBefore) {
		t.Fatalf("bodies.ridx mutated after rejected TruncateHead: err=%v", err)
	}
}

func TestRound25_PruneTailFilesGaugeDeltaOnErrorAndHiddenPrefixScaling(t *testing.T) {
	// Exact R24-P2-7 regressions:
	//   (a) Post-index-install dir-sync error during pruneTailFiles MUST still
	//       apply the committed index size-gauge delta so retry leaves zero drift.
	//   (b) Sequential virtual TruncateTail across 20 shards without immediate
	//       physical pruning uses O(N) hidden-prefix lookups (<= 25, NOT 210!)
	//       and physical prune tracks v1IndexCopyBytesTotal > 0.
	t.Run("postIndexInstallErrorAppliesSizeGaugeDelta", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0500 unlink error test requires non-root")
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 8; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		if err := tbl.truncateTail(4); err != nil {
			t.Fatal(err)
		}
		// Inject post-index-install unlink error by making directory read-only AFTER
		// atomicRename completes!
		origAtomic := atomicRenameSyncDir
		defer func() {
			atomicRenameSyncDir = origAtomic
			_ = os.Chmod(dir, 0755)
		}()
		t.Cleanup(func() { _ = os.Chmod(dir, 0755) })
		blocked := false
		atomicRenameSyncDir = func(path string) error {
			if err := origAtomic(path); err != nil {
				return err
			}
			if !blocked && filepath.Clean(path) == filepath.Clean(dir) {
				blocked = true
				return os.Chmod(dir, 0555)
			}
			return nil
		}
		if _, err := tbl.pruneTailFiles(); err == nil {
			t.Fatal("expected post-index-install unlink error under 0555 directory")
		}
		atomicRenameSyncDir = origAtomic
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		// Clean retry completes unlink; sizeGauge MUST match actual tbl.size() with ZERO drift!
		if _, err := tbl.pruneTailFiles(); err != nil {
			t.Fatalf("clean retry pruneTailFiles: %v", err)
		}
		wantSize, err := tbl.size()
		if err != nil {
			t.Fatal(err)
		}
		gotGauge := tbl.sizeGauge.Snapshot().Value()
		if gotGauge != int64(wantSize) {
			t.Fatalf("sizeGauge drifted after post-index-install failure+retry: gauge=%d want=%d", gotGauge, wantSize)
		}
	})

	t.Run("sequentialVirtualTailAdvanceIsLinearAndTracksIndexCopyBytes", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		const shards = 22
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < shards*2; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		beforeHiddenLookups := v1HiddenShardLookupCount.Load()
		beforeStats := v1ShardStatCallCount.Load()
		for s := uint64(1); s <= 20; s++ {
			if err := tbl.truncateTail(s * 2); err != nil {
				t.Fatalf("truncateTail(%d): %v", s*2, err)
			}
		}
		hiddenLookups := v1HiddenShardLookupCount.Load() - beforeHiddenLookups
		statCalls := v1ShardStatCallCount.Load() - beforeStats
		// Quadratic sizeHidden would visit 1+2+...+20 = 210 shards; incremental O(delta) visits <= 20!
		if hiddenLookups > 20 {
			t.Fatalf("v1HiddenShardLookupCount=%d across 20 sequential virtual tail steps, want <= 20 (quadratic regression!)", hiddenLookups)
		}
		if statCalls != 0 {
			t.Fatalf("v1ShardStatCallCount=%d, want 0", statCalls)
		}
		// §5 tightening: verify EXACT copied index bytes formula
		// ((totalItems - newPhysicalTail) * indexEntrySize) across repeated physical prunes!
		// 22 shards * 2 items = 44 items total; hidden is at 40 (20 shards).
		// Prune #1 retains 4 items -> exact copied suffix = 4 * 6 = 24 bytes.
		beforeCopy := v1IndexCopyBytesTotal.Load()
		if _, err := tbl.pruneTailFiles(); err != nil {
			t.Fatalf("pruneTailFiles #1: %v", err)
		}
		wantCopy1 := uint64((shards*2 - 40) * indexEntrySize)
		copied1 := v1IndexCopyBytesTotal.Load() - beforeCopy
		if copied1 != wantCopy1 {
			t.Fatalf("v1IndexCopyBytesTotal #1 = %d, want exact %d", copied1, wantCopy1)
		}
		// Advance hidden to 42 (1 more shard) and prune #2: retains 2 items -> 2 * 6 = 12 bytes.
		if err := tbl.truncateTail(42); err != nil {
			t.Fatalf("truncateTail(42): %v", err)
		}
		beforeCopy2 := v1IndexCopyBytesTotal.Load()
		if _, err := tbl.pruneTailFiles(); err != nil {
			t.Fatalf("pruneTailFiles #2: %v", err)
		}
		wantCopy2 := uint64((shards*2 - 42) * indexEntrySize)
		copied2 := v1IndexCopyBytesTotal.Load() - beforeCopy2
		if copied2 != wantCopy2 {
			t.Fatalf("v1IndexCopyBytesTotal #2 = %d, want exact %d", copied2, wantCopy2)
		}
		if copied1+copied2 != wantCopy1+wantCopy2 {
			t.Fatalf("aggregate copy bytes = %d, want %d", copied1+copied2, wantCopy1+wantCopy2)
		}
	})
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

func TestRound26_R25_P1_1_StrictV1IndexGeometryAndRecoverableHead(t *testing.T) {
	t.Run("nonSequentialFilenumZeroOffsetRolloverAndBadSentinelRejected", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 6; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		origIdx, err := os.ReadFile(tbl.indexFilePath())
		if err != nil {
			t.Fatal(err)
		}
		restore := func() {
			if _, err := tbl.index.WriteAt(origIdx, 0); err != nil {
				t.Fatal(err)
			}
		}

		// (1) Non-sequential filenum jump (0 -> 2) at entry 2.
		badJump := indexEntry{filenum: 2, offset: 32}
		if _, err := tbl.index.WriteAt(badJump.append(nil), 2*indexEntrySize); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 6, "state_roots"); err == nil || !strings.Contains(err.Error(), "non-sequential") {
			t.Fatalf("VerifyPersistentRange with 0->2 filenum jump err=%v, want non-sequential", err)
		}
		restore()

		// (2) Zero-offset rollover (filenum 1, offset 0) at entry 2.
		badZeroRoll := indexEntry{filenum: 1, offset: 0}
		if _, err := tbl.index.WriteAt(badZeroRoll.append(nil), 2*indexEntrySize); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 6, "state_roots"); err == nil || !strings.Contains(err.Error(), "zero-offset rollover") {
			t.Fatalf("VerifyPersistentRange with zero-offset rollover err=%v, want zero-offset rollover", err)
		}
		restore()

		// (3) Corrupt sentinel (offset=99 != itemOffset=0).
		badSent := indexEntry{filenum: 0, offset: 99}
		if _, err := tbl.index.WriteAt(badSent.append(nil), 0); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 6, "state_roots"); err == nil || !strings.Contains(err.Error(), "corrupt index sentinel") {
			t.Fatalf("VerifyPersistentRange with corrupt sentinel err=%v, want corrupt index sentinel", err)
		}
		restore()
	})

	t.Run("truncatedSiblingIndexRejectedByVerifyAndDoSync", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 8)
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		// Truncate unselected sibling state_roots.ridx to 30B (sentinel + 4 entries).
		if err := os.Truncate(filepath.Join(dir, "state_roots.ridx"), 30); err != nil {
			t.Fatal(err)
		}
		if err := f.VerifyPersistentRange(0, 8, "bodies", "tx_infos"); err == nil || !strings.Contains(err.Error(), "state_roots") {
			t.Fatalf("VerifyPersistentRange(bodies,tx_infos) with truncated state_roots.ridx err=%v, want state_roots truncation", err)
		}
		// Defense in depth: Sync() must also refuse to persist shortened flushOffset=30!
		if err := f.Sync(); err == nil || !strings.Contains(err.Error(), "index size 30 invalid") {
			t.Fatalf("Sync() with truncated state_roots.ridx err=%v, want index size invalid", err)
		}
	})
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
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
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

func TestRound26_R25_P1_6_FusedTxIndexRevalidatesAfterBeforeTxIndexPublish(t *testing.T) {
	// Exact R25-P1-6 counterexample:
	//   1. Install fused coverage [0,8).
	//   2. Publish [8,16).
	//   3. Inside BeforeTransactionIndexPublish, replace tx-index/manifest.json
	//      with a valid empty manifest declaring TailBlock=8 and return nil.
	//   4. MigrateV2 MUST fail closed BEFORE PublishTransactionIndexRun or fast-append,
	//      preserving live [0,8) and run [0,8) on disk!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)
	txEntries := func(number uint64, _ []byte) ([]TransactionIndexEntry, error) {
		var h [32]byte
		binary.BigEndian.PutUint64(h[:8], number+1)
		return []TransactionIndexEntry{{Hash: h, Location: number}}, nil
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           8,
		FrameBlocks:             4,
		MaxSegments:             1,
		Online:                  true,
		KeepV1:                  true,
		TransactionIndexEntries: txEntries,
	}); err != nil {
		t.Fatalf("MigrateV2 [0,8): %v", err)
	}
	if f.TransactionIndexTail() != 0 || f.TransactionIndexCoverage() != 8 {
		t.Fatalf("precondition txIndex [%d,%d), want [0,8)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	manifestPath := filepath.Join(dir, transactionIndexDirectoryName, transactionIndexManifestName)
	run0Path := TransactionIndexRunPath(dir, 0, 8)
	run0Before, err := os.ReadFile(run0Path)
	if err != nil {
		t.Fatal(err)
	}

	_, err = f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           8,
		FrameBlocks:             4,
		MaxSegments:             1,
		Online:                  true,
		KeepV1:                  true,
		TransactionIndexEntries: txEntries,
		BeforeTransactionIndexPublish: func() error {
			emptyAt8, mErr := json.MarshalIndent(transactionIndexManifest{
				Version:   transactionIndexManifestVersion,
				TailBlock: 8,
			}, "", "  ")
			if mErr != nil {
				return mErr
			}
			return os.WriteFile(manifestPath, emptyAt8, 0644)
		},
	})
	if err == nil || !strings.Contains(err.Error(), "persisted manifest diverged from live store") {
		t.Fatalf("MigrateV2 [8,16) after manifest replaced with empty TailBlock=8 err=%v, want persisted manifest diverged", err)
	}
	if f.TransactionIndexTail() != 0 || f.TransactionIndexCoverage() != 8 {
		t.Fatalf("live txIndex mutated after rejected fused publish: [%d,%d), want [0,8)", f.TransactionIndexTail(), f.TransactionIndexCoverage())
	}
	if durTx := f.v2DurableTxIndexCoverage.Load(); durTx != 8 {
		t.Fatalf("v2DurableTxIndexCoverage=%d, want 8 (must not advance to 16!)", durTx)
	}
	if got, rErr := os.ReadFile(run0Path); rErr != nil || !bytes.Equal(got, run0Before) {
		t.Fatalf("run [0,8) altered/deleted: err=%v", rErr)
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

	t.Run("onlineV1ToV2RejectsConflictingTailJSONBeforeV1Reclaim", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		auditSeedFreezerV1(t, f, 8)
		_, err = f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             1,
			Online:                  true,
			KeepV1:                  false,
			TransactionIndexEntries: txEntries,
			BeforeTransactionIndexPublish: func() error {
				_, wErr := writeV2TailStateWithRenamed(filepath.Join(dir, "v2"), v2TailState{
					Version: v2TailVersion,
					Tail:    8,
					Head:    8,
				})
				return wErr
			},
		})
		if !errors.Is(err, ErrUnresolvedV2Publication) {
			t.Fatalf("online V1->V2 MigrateV2 with conflicting tail.json {8,8} err=%v, want ErrUnresolvedV2Publication", err)
		}
		if cov := f.V2Coverage(); cov != 0 {
			t.Fatalf("online V1->V2 MigrateV2 installed coverage=%d despite conflicting tail.json, want 0", cov)
		}
		if tail, _ := f.Tail(); tail != 0 {
			t.Fatalf("online V1->V2 MigrateV2 reclaimed V1 tail=%d despite conflicting tail.json, want 0", tail)
		}
		if !f.HasUnresolvedV2Publication() {
			t.Fatal("online V1->V2 MigrateV2 cleared pending publication despite conflicting tail.json")
		}
	})
}

func TestRound26_R25_P2_1_RewriteReloadRejectsUnrelatedSiblingReplacement(t *testing.T) {
	// Exact R25-P2-1 counterexample:
	// Two segments [0,8) and [8,16), MaxSegments=1. During Transform of segment 0,
	// replace segment 1's tx_infos pathname on disk with a structurally valid
	// .gtv2 file whose compressed payload is corrupted! RewriteV2TransactionInfos
	// MUST reject BEFORE replacing f.v2, preserving segment 1's healthy live descriptor!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		Online:        true,
		KeepV1:        true,
	}); err != nil {
		t.Fatal(err)
	}
	wantRow10, err := f.Ancient("tx_infos", 10)
	if err != nil {
		t.Fatal(err)
	}
	seg1Path := filepath.Join(dir, "v2", "tx_infos", v2SegmentName(8, 8))
	seg1Raw, err := os.ReadFile(seg1Path)
	if err != nil {
		t.Fatal(err)
	}
	// Corrupt last byte (compressed frame 1 payload) while keeping header & frame-table CRCs valid!
	corruptSeg1 := append([]byte(nil), seg1Raw...)
	corruptSeg1[len(corruptSeg1)-1] ^= 0xff

	replaced := false
	_, rwErr := f.RewriteV2TransactionInfos(V2TxInfoRewriteOptions{
		MaxSegments: 1,
		Transform: func(num uint64, txInfo, _ []byte) ([]byte, uint64, error) {
			if num == 0 && !replaced {
				replaced = true
				tmpPath := seg1Path + ".replace"
				if err := os.WriteFile(tmpPath, corruptSeg1, 0644); err != nil {
					return nil, 0, err
				}
				if err := os.Rename(tmpPath, seg1Path); err != nil {
					return nil, 0, err
				}
			}
			return append([]byte("rw-"), txInfo...), 0, nil
		},
	})
	if rwErr == nil || !strings.Contains(rwErr.Error(), "unrelated sibling tx_infos[8,16)") {
		t.Fatalf("RewriteV2TransactionInfos with replaced sibling err=%v, want unrelated sibling rejection", rwErr)
	}
	// Segment 1's healthy open descriptor in live f.v2 MUST survive intact!
	// Clear V2 cache first so read actually uses the preserved live descriptor.
	f.v2Mu.RLock()
	f.v2.evictSegmentCache(map[*v2SegmentReader]struct{}{f.v2.segments["tx_infos"][1]: {}})
	f.v2Mu.RUnlock()
	gotRow10, err := f.Ancient("tx_infos", 10)
	if err != nil || !bytes.Equal(gotRow10, wantRow10) {
		t.Fatalf("healthy sibling descriptor lost after rejected rewrite reload: err=%v match=%v", err, bytes.Equal(gotRow10, wantRow10))
	}
}

func TestRound26_R25_P2_2_V1RetrievalBoundsBeforeGrowAndSnappyDecodedLenCap(t *testing.T) {
	t.Run("retrieveRejectsHugeIncreasingIndexOffsetBeforeGrow", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 4; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		// Write a huge increasing offset (1 GiB) for entry 2 in a 128-byte shard!
		huge := indexEntry{filenum: 0, offset: 1 << 30}
		if _, err := tbl.index.WriteAt(huge.append(nil), 2*indexEntrySize); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if _, err := tbl.Retrieve(1); err == nil || !strings.Contains(err.Error(), "exceeds file 0000 size") {
			t.Fatalf("table.Retrieve with 1 GiB offset in 128B shard err=%v, want exceeds shard size", err)
		}
		runtime.ReadMemStats(&after)
		if after.TotalAlloc-before.TotalAlloc > 16<<20 {
			t.Fatalf("table.Retrieve allocated %d bytes before rejecting huge index offset!", after.TotalAlloc-before.TotalAlloc)
		}
	})

	t.Run("snappyHugeDecodedLenRejectedBeforeAllocation", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 1024*1024, map[string]TableConfig{
			"bodies": {NoSnappy: false, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			return op.AppendRaw("bodies", 0, bytes.Repeat([]byte("A"), 64))
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		// Overwrite bodies.0000.cdat with a 5-byte snappy varint declaring 1 GiB uncompressed!
		// Varint(1<<30): 0x80, 0x80, 0x80, 0x80, 0x04.
		tbl := f.tables["bodies"]
		varint1GiB := []byte{0x80, 0x80, 0x80, 0x80, 0x04}
		if _, err := tbl.head.WriteAt(varint1GiB, 0); err != nil {
			t.Fatal(err)
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		if err := f.VerifyPersistentRange(0, 1, "bodies"); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("VerifyPersistentRange on 1 GiB snappy varint err=%v, want exceeds max", err)
		}
		if _, err := tbl.Retrieve(0); err == nil || !strings.Contains(err.Error(), "exceeds max") {
			t.Fatalf("Retrieve on 1 GiB snappy varint err=%v, want exceeds max", err)
		}
		runtime.ReadMemStats(&after)
		if after.TotalAlloc-before.TotalAlloc > 16<<20 {
			t.Fatalf("snappy huge decodedLen triggered %d bytes alloc!", after.TotalAlloc-before.TotalAlloc)
		}
	})
}

func TestRound26_R25_P2_3_PendingPruneAndResetEmptyHeadSyncFailurePreservesSizeGauge(t *testing.T) {
	t.Run("pendingCleanupRetryDoSyncFailureAccounting", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0500 unlink fault requires non-root")
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		// Write 6 rows (3 shards of 64B each: shard 0, shard 1, and head shard 2 = 64B).
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 6; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		if err := tbl.truncateTail(6); err != nil {
			t.Fatal(err)
		}
		// Step 1: Fail unlink of obsolete shards 0..1 after index compaction by
		// hooking dir chmod inside atomicRenameSyncDir!
		origSyncDir := atomicRenameSyncDir
		chmodApplied := false
		atomicRenameSyncDir = func(p string) error {
			err := origSyncDir(p)
			if err == nil && filepath.Clean(p) == filepath.Clean(dir) && !chmodApplied {
				chmodApplied = true
				_ = os.Chmod(dir, 0500)
			}
			return err
		}
		defer func() {
			atomicRenameSyncDir = origSyncDir
			_ = os.Chmod(dir, 0755)
		}()
		if _, err := tbl.pruneTailFiles(); err == nil {
			t.Fatal("expected pruneTailFiles unlink failure on 0500 dir")
		}
		atomicRenameSyncDir = origSyncDir
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if !tbl.tailCleanupPending || tbl.headBytes == 0 {
			t.Fatalf("precondition: tailCleanupPending=%v headBytes=%d, want true/>0", tbl.tailCleanupPending, tbl.headBytes)
		}

		// Step 2: Retry pending cleanup, allowing head truncation to 0, then fail doSync()!
		origMetaHook := freezerMetaWriteHook
		syncFail := errors.New("injected doSync failure after head truncation")
		freezerMetaWriteHook = func(_ *os.File, _ uint64, _ int64, _ bool) error {
			return syncFail
		}
		defer func() { freezerMetaWriteHook = origMetaHook }()
		if _, err := tbl.pruneTailFiles(); !errors.Is(err, syncFail) {
			t.Fatalf("pending retry pruneTailFiles err=%v, want %v", err, syncFail)
		}
		freezerMetaWriteHook = origMetaHook

		// Step 3: Clear fault and complete retry: sizeGauge MUST match exact table size!
		if _, err := tbl.pruneTailFiles(); err != nil {
			t.Fatalf("final clean pruneTailFiles: %v", err)
		}
		wantSize, err := tbl.size()
		if err != nil {
			t.Fatal(err)
		}
		if gotGauge := tbl.sizeGauge.Snapshot().Value(); gotGauge != int64(wantSize) {
			t.Fatalf("sizeGauge drifted after pending unlink->doSync retry: gauge=%d want=%d", gotGauge, wantSize)
		}
	})

	t.Run("resetEmptyHeadForAppendDoSyncFailureAccounting", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0500 unlink fault requires non-root")
		}
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 4; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		if err := tbl.truncateTail(4); err != nil {
			t.Fatal(err)
		}
		// Force real post-compaction unlink failure so itemOffset==items==4 while
		// headBytes==64 > 0 (exact precondition for resetEmptyHeadForAppend!).
		origSyncDir := atomicRenameSyncDir
		chmodApplied := false
		atomicRenameSyncDir = func(p string) error {
			err := origSyncDir(p)
			if err == nil && filepath.Clean(p) == filepath.Clean(dir) && !chmodApplied {
				chmodApplied = true
				_ = os.Chmod(dir, 0500)
			}
			return err
		}
		defer func() {
			atomicRenameSyncDir = origSyncDir
			_ = os.Chmod(dir, 0755)
		}()
		if _, err := tbl.pruneTailFiles(); err == nil {
			t.Fatal("expected pruneTailFiles unlink failure on 0500 dir")
		}
		atomicRenameSyncDir = origSyncDir
		if err := os.Chmod(dir, 0755); err != nil {
			t.Fatal(err)
		}
		if tbl.itemOffset.Load() != tbl.items.Load() || tbl.headBytes == 0 {
			t.Fatalf("precondition: itemOffset=%d items=%d headBytes=%d", tbl.itemOffset.Load(), tbl.items.Load(), tbl.headBytes)
		}

		// Invoke resetEmptyHeadForAppend: allow shard unlink + head truncate(0),
		// then fail doSync()! sizeGauge MUST immediately reflect headBytes=0!
		origMetaHook := freezerMetaWriteHook
		syncFail := errors.New("injected resetEmptyHead doSync fail")
		freezerMetaWriteHook = func(_ *os.File, _ uint64, _ int64, _ bool) error {
			return syncFail
		}
		defer func() { freezerMetaWriteHook = origMetaHook }()
		if err := tbl.resetEmptyHeadForAppend(); !errors.Is(err, syncFail) {
			t.Fatalf("resetEmptyHeadForAppend err=%v, want %v", err, syncFail)
		}
		freezerMetaWriteHook = origMetaHook

		wantSize, err := tbl.size()
		if err != nil {
			t.Fatal(err)
		}
		if gotGauge := tbl.sizeGauge.Snapshot().Value(); gotGauge != int64(wantSize) {
			t.Fatalf("sizeGauge drifted after resetEmptyHeadForAppend doSync failure: gauge=%d want=%d", gotGauge, wantSize)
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

func TestRound26_GeminiCatches_TruncateHeadSameFileAndReadLockedShardSizeNoRace(t *testing.T) {
	t.Run("directTruncateHeadRejectsReplacedEarlierShard", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 4; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		shard0Path := tbl.dataFilePath(0)
		shard0Bytes, err := os.ReadFile(shard0Path)
		if err != nil {
			t.Fatal(err)
		}
		// Replace shard 0 with an identical-size distinct inode!
		tmp := shard0Path + ".newinode"
		if err := os.WriteFile(tmp, shard0Bytes, 0644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(tmp, shard0Path); err != nil {
			t.Fatal(err)
		}
		idxBefore, err := os.ReadFile(tbl.indexFilePath())
		if err != nil {
			t.Fatal(err)
		}
		if err := tbl.truncateHead(1); err == nil || !strings.Contains(err.Error(), "no longer matches open descriptor") {
			t.Fatalf("direct table.truncateHead(1) with replaced shard 0 err=%v, want descriptor mismatch", err)
		}
		idxAfter, err := os.ReadFile(tbl.indexFilePath())
		if err != nil || !bytes.Equal(idxBefore, idxAfter) {
			t.Fatalf("index mutated despite rejected truncateHead: err=%v", err)
		}
		if tbl.items.Load() != 4 {
			t.Fatalf("table items=%d after rejected truncateHead, want 4", tbl.items.Load())
		}
	})

	t.Run("concurrentSizeAndStatsOnFrozenShardCacheMissIsRaceFree", func(t *testing.T) {
		dir := t.TempDir()
		f, err := NewFreezer(dir, "", false, 64, map[string]TableConfig{
			"state_roots": {NoSnappy: true, Prunable: true},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
			var sr [32]byte
			for n := uint64(0); n < 8; n++ {
				binary.BigEndian.PutUint64(sr[:8], n+1)
				if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
		tbl := f.tables["state_roots"]
		// Clear frozenShardSizes cache to force shardSizeNolock fallback under RLock!
		tbl.lock.Lock()
		tbl.frozenShardSizes = make(map[uint32]uint64)
		tbl.frozenShardBytes = 0
		tbl.lock.Unlock()

		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					if _, err := tbl.size(); err != nil {
						t.Errorf("concurrent size(): %v", err)
						return
					}
					if _, err := tbl.stats(); err != nil {
						t.Errorf("concurrent stats(): %v", err)
						return
					}
				}
			}()
		}
		wg.Wait()
		tbl.lock.RLock()
		mapLen := len(tbl.frozenShardSizes)
		tbl.lock.RUnlock()
		if mapLen != 0 {
			t.Fatalf("shardSizeNolock mutated frozenShardSizes under RLock! len=%d, want 0", mapLen)
		}
	})
}

func TestRound27_R26_P1_1_V1IndexPrefixAbove4096Detected(t *testing.T) {
	// Exact R26-P1-1 index arithmetic:
	//   - 4,104 synced V1 rows (state_roots.ridx size = 24,630 bytes, all 32B roots in shard 0)
	//   - Healthy narrowed VerifyPersistentRange(4096, 4104, "bodies", "tx_infos") passes and
	//     decodes ONLY the 16 requested rows (8 per table), zero payload decoding outside [4096,4104).
	//   - Corrupting entry 4,095 (byte offset 24,570) in state_roots.ridx to (file=0, offset=32)
	//     MUST fail BOTH VerifyPersistentRange(4096, 4104, "bodies", "tx_infos") AND
	//     VerifyPersistentRange(4096, 4104, "state_roots") with "decreasing index offset"!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	const total = uint64(4104)
	if _, err := f.ModifyAncients(func(op AncientWriteOp) error {
		var sr [32]byte
		body := []byte("b")
		ti := []byte("t")
		for n := uint64(0); n < total; n++ {
			binary.BigEndian.PutUint64(sr[:8], n+1)
			if err := op.AppendRaw("bodies", n, body); err != nil {
				return err
			}
			if err := op.AppendRaw("tx_infos", n, ti); err != nil {
				return err
			}
			if err := op.AppendRaw("state_roots", n, sr[:]); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}

	idxPath := filepath.Join(dir, "state_roots.ridx")
	st, err := os.Stat(idxPath)
	if err != nil {
		t.Fatal(err)
	}
	if st.Size() != int64((total+1)*indexEntrySize) {
		t.Fatalf("state_roots.ridx size = %d, want %d", st.Size(), (total+1)*indexEntrySize)
	}

	beforeRows := v1PersistentVerifyRowCount.Load()
	if err := f.VerifyPersistentRange(4096, total, "bodies", "tx_infos"); err != nil {
		t.Fatalf("healthy narrowed VerifyPersistentRange(4096, 4104): %v", err)
	}
	if gotRows := v1PersistentVerifyRowCount.Load() - beforeRows; gotRows != 16 {
		t.Fatalf("v1PersistentVerifyRowCount delta = %d, want 16 (zero payload decode outside [4096,4104))", gotRows)
	}

	// Corrupt entry 4,095 (byte offset 4095*6 = 24,570) in place to (filenum=0, offset=32),
	// preserving index length 24,630 bytes while making offset decrease from 131,008 -> 32.
	idxFile, err := os.OpenFile(idxPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	var badEntry [indexEntrySize]byte
	binary.BigEndian.PutUint16(badEntry[0:2], 0)
	binary.BigEndian.PutUint32(badEntry[2:6], 32)
	if _, err := idxFile.WriteAt(badEntry[:], 4095*indexEntrySize); err != nil {
		_ = idxFile.Close()
		t.Fatal(err)
	}
	if err := idxFile.Close(); err != nil {
		t.Fatal(err)
	}

	if err := f.VerifyPersistentRange(4096, total, "bodies", "tx_infos"); err == nil || !strings.Contains(err.Error(), "decreasing index offset") {
		t.Fatalf("VerifyPersistentRange(bodies,tx_infos) with corrupt sibling prefix err=%v, want decreasing index offset", err)
	}
	if err := f.VerifyPersistentRange(4096, total, "state_roots"); err == nil || !strings.Contains(err.Error(), "decreasing index offset") {
		t.Fatalf("VerifyPersistentRange(state_roots) with corrupt own prefix err=%v, want decreasing index offset", err)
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
		auditSeedFreezerV1(t, f, 64)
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

func TestRound27_R26_P2_3_LegacyV1MetadataUpgradePassesLiveVerifyWithoutReopen(t *testing.T) {
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	auditSeedFreezerV1(t, f, 8)
	if err := f.Sync(); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	// Replace every table's .meta with genuine legacy V1 RLP encoding (version=1, tail=0).
	legacyMeta, err := rlp.EncodeToBytes(struct {
		Version uint16
		Tail    uint64
	}{
		Version: freezerTableV1,
		Tail:    0,
	})
	if err != nil {
		t.Fatal(err)
	}
	for name := range auditTableConfigs() {
		if err := os.WriteFile(filepath.Join(dir, name+".meta"), legacyMeta, 0644); err != nil {
			t.Fatal(err)
		}
	}

	// Open writable (upgrades on-disk .meta from V1 -> V2 via setFlushOffset) and
	// IMMEDIATELY call VerifyPersistentRange on the same live handle without reopening!
	upgraded, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatalf("open legacy V1 metadata freezer: %v", err)
	}
	defer upgraded.Close()
	for name, tbl := range upgraded.tables {
		if tbl.metadata.version != freezerVersion {
			t.Fatalf("table %s cached metadata version = %d after V1 upgrade, want %d", name, tbl.metadata.version, freezerVersion)
		}
	}
	if err := upgraded.VerifyPersistentRange(0, 8, "bodies", "tx_infos", "state_roots"); err != nil {
		t.Fatalf("VerifyPersistentRange immediately after V1->V2 metadata upgrade without reopen: %v", err)
	}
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
		auditSeedFreezerV1(t, f, 16)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks: 8,
			FrameBlocks:   4,
			Online:        true,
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
	auditSeedFreezerV1(t, f, 32)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           16,
		FrameBlocks:             8,
		MaxSegments:             1,
		Online:                  true,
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
	auditSeedFreezerV1(t, f, 16)
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:                  []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks:           8,
		FrameBlocks:             4,
		Online:                  true,
		TransactionIndexEntries: auditTxEntries,
	}); err != nil {
		_ = f.Close()
		t.Fatal(err)
	}

	// Simulate compaction canceled right after installing merged [0,16) and before
	// manifest publication by passing a canceling publish wrapper.
	canceledBeforePublish := errors.New("canceled before manifest publish")
	if _, merged, err := compactTransactionIndexWithVersionsContext(context.Background(), dir, 0, nil, func(_ func() error) error {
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
		auditSeedFreezerV1(t, f, 64)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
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
		auditSeedFreezerV1(t, f, 64)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           16,
			FrameBlocks:             8,
			Online:                  true,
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

func TestRound28_R27_P2_3_MixedV2PrefixHeaderCorruptionRejectedDuringV1SuffixVerify(t *testing.T) {
	// Unit counterpart for R27-P2-3: mixed V2 [0,8) + V1 [8,16).
	//   - Healthy VerifyPersistentRange(8, 16, "bodies", "tx_infos") passes with
	//     0 V2 frames decoded and 0 V2 header/table bytes read.
	//   - Corrupting preceding V2 bodies[0,8) header checksum + mtime bump MUST fail
	//     VerifyPersistentRange(8, 16, "bodies", "tx_infos") with "header checksum mismatch"!
	dir := t.TempDir()
	f, err := NewFreezer(dir, "", false, 1024*1024, auditTableConfigs())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	auditSeedFreezerV1(t, f, 16)
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.MigrateV2(V2MigrationOptions{
		Tables:        []string{"bodies", "tx_infos", "state_roots"},
		SegmentBlocks: 8,
		FrameBlocks:   4,
		MaxSegments:   1,
		Online:        true,
	}); err != nil {
		t.Fatal(err)
	}
	if f.V2Coverage() != 8 {
		t.Fatalf("V2Coverage = %d, want 8", f.V2Coverage())
	}

	beforeFrames := v2PersistentVerifyFrameCount.Load()
	beforeStruct := v2PersistentVerifyHeaderTableBytes.Load()
	if err := f.VerifyPersistentRange(8, 16, "bodies", "tx_infos"); err != nil {
		t.Fatalf("healthy mixed V1-suffix VerifyPersistentRange(8,16): %v", err)
	}
	if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 0 {
		t.Fatalf("V2 frames decoded for V1-only range [8,16) = %d, want 0", delta)
	}
	if delta := v2PersistentVerifyHeaderTableBytes.Load() - beforeStruct; delta != 0 {
		t.Fatalf("V2 header/table bytes read for unmodified prefix = %d, want 0", delta)
	}

	segPath := filepath.Join(dir, "v2", "bodies", v2SegmentName(0, 8))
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

	beforeFrames = v2PersistentVerifyFrameCount.Load()
	if err := f.VerifyPersistentRange(8, 16, "bodies", "tx_infos"); err == nil || !strings.Contains(err.Error(), "header checksum mismatch") {
		t.Fatalf("VerifyPersistentRange(8,16) with corrupt V2 bodies[0,8) header err=%v, want header checksum mismatch", err)
	}
	if delta := v2PersistentVerifyFrameCount.Load() - beforeFrames; delta != 0 {
		t.Fatalf("expected 0 V2 payload frames decoded on V1-only range, got %d", delta)
	}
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
		auditSeedFreezerV1(t, f, 64)
		injected := errors.New("injected tx-index publish failure")
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                        []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:                 64,
			FrameBlocks:                   8,
			Online:                        true,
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
		auditSeedFreezerV1(t, f, 32)
		if _, err := f.MigrateV2(V2MigrationOptions{
			Tables:                  []string{"bodies", "tx_infos", "state_roots"},
			SegmentBlocks:           8,
			FrameBlocks:             4,
			MaxSegments:             2,
			Online:                  true,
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
