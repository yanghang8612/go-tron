package core

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

func seedPebbleArchiveBatchChain(t *testing.T) (*TronBackend, [21]byte) {
	t.Helper()
	b, witness, recipient := newPebbleArchiveBackend(t)
	parent := b.chain.genesisBlock.Hash()
	for i := int64(1); i <= 2; i++ {
		block := buildTransferBlock(t, i, i*3000, parent, witness, i*500)
		if err := b.chain.InsertBlock(block); err != nil {
			t.Fatalf("InsertBlock %d: %v", i, err)
		}
		parent = block.Hash()
	}
	return b, recipient
}

func TestArchiveBatchLeaseRetry_TransientBusySucceedsAndUnlocksBatchMu(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)

	ctx, release := b.BeginBatchContext(context.Background())
	defer release()
	batch := archiveBatchFromContext(ctx)

	var attempts atomic.Int32
	var lockProbeErr atomic.Value
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		n := attempts.Add(1)
		// Prove batch.mu is NOT held during capture or backoff.
		if !batch.mu.TryLock() {
			lockProbeErr.Store("batch.mu held during captureBaseFn")
		} else {
			batch.mu.Unlock()
		}
		if n <= 2 {
			return nil, true, snapshots.ErrHistoryReadLeaseBusy
		}
		return b.captureSharedArchiveBase(ctx, requiredBlock)
	}

	bal, err := b.GetBalanceAtContext(ctx, recipient, 1)
	if err != nil || bal != 500 {
		t.Fatalf("GetBalanceAtContext = (%d, %v), want (500, nil)", bal, err)
	}
	if v := lockProbeErr.Load(); v != nil {
		t.Fatal(v)
	}
	if got := attempts.Load(); got != 3 {
		t.Fatalf("capture attempts = %d, want 3", got)
	}
}

func TestArchiveBatchLeaseRetry_BudgetExhaustedAndNoSiblingRetryStorm(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)

	ctx, release := b.BeginBatchContext(context.Background())
	defer release()
	batch := archiveBatchFromContext(ctx)
	batch.retryBudget = 60 * time.Millisecond

	firstAttemptEntered := make(chan struct{})
	var firstOnce sync.Once
	var attempts atomic.Int32
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		attempts.Add(1)
		firstOnce.Do(func() { close(firstAttemptEntered) })
		return nil, true, snapshots.ErrHistoryReadLeaseBusy
	}

	const workers = 6
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, errs[0] = b.GetBalanceAtContext(ctx, recipient, 1)
	}()

	// Wait until worker 0 owns the singleflight capture before launching siblings.
	<-firstAttemptEntered
	for i := 1; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = b.GetBalanceAtContext(ctx, recipient, 1)
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if !errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
			t.Fatalf("worker %d err = %v, want ErrHistoryReadLeaseBusy", i, err)
		}
	}
	attemptsAfterWave := attempts.Load()
	if attemptsAfterWave < 2 {
		t.Fatalf("expected retries before budget exhaustion, got attempts=%d", attemptsAfterWave)
	}

	// A follow-up item on the same failed batch must fail fast using batch.captureErr
	// instead of launching another full retry budget storm.
	if _, err := b.GetBalanceAtContext(ctx, recipient, 1); !errors.Is(err, snapshots.ErrHistoryReadLeaseBusy) {
		t.Fatalf("follow-up err = %v, want ErrHistoryReadLeaseBusy", err)
	}
	if attempts.Load() != attemptsAfterWave {
		t.Fatalf("follow-up item re-ran capture: attempts %d -> %d", attemptsAfterWave, attempts.Load())
	}
}

func TestArchiveBatchLeaseRetry_ContextCancelDuringBackoff(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)

	parentCtx, cancel := context.WithCancel(context.Background())
	ctx, release := b.BeginBatchContext(parentCtx)
	defer release()
	batch := archiveBatchFromContext(ctx)

	var attempts atomic.Int32
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		if attempts.Add(1) == 1 {
			// Cancel while retryHistoryReadLeaseBusy is sleeping.
			time.AfterFunc(5*time.Millisecond, cancel)
		}
		return nil, true, snapshots.ErrHistoryReadLeaseBusy
	}

	started := time.Now()
	_, err := b.GetBalanceAtContext(ctx, recipient, 1)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("GetBalanceAtContext err = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("canceled backoff took %v, want prompt exit", elapsed)
	}
}

func TestArchiveBatchLeaseRetry_ConcurrentWorkersSingleflightCoalesceSuccess(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)

	ctx, release := b.BeginBatchContext(context.Background())
	defer release()
	batch := archiveBatchFromContext(ctx)

	entered := make(chan struct{})
	proceed := make(chan struct{})
	var captureCalls atomic.Int32
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		n := captureCalls.Add(1)
		if n == 1 {
			close(entered)
			<-proceed
			return nil, true, snapshots.ErrHistoryReadLeaseBusy
		}
		return b.captureSharedArchiveBase(ctx, requiredBlock)
	}

	const workers = 8
	bals := make([]int64, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		bals[0], errs[0] = b.GetBalanceAtContext(ctx, recipient, 1)
	}()

	<-entered
	for i := 1; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			bals[i], errs[i] = b.GetBalanceAtContext(ctx, recipient, 1)
		}()
	}
	// Give sibling workers time to enter the singleflight wait path, then release.
	time.Sleep(10 * time.Millisecond)
	close(proceed)
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil || bals[i] != 500 {
			t.Fatalf("worker %d = (%d, %v), want (500, nil)", i, bals[i], errs[i])
		}
	}
	// Exactly 2 calls: attempt 1 returned ErrHistoryReadLeaseBusy, attempt 2 succeeded;
	// all 7 sibling workers coalesced onto that single capture.
	if got := captureCalls.Load(); got != 2 {
		t.Fatalf("captureBaseFn calls = %d, want 2", got)
	}
}

func TestArchiveBatchLeaseRetry_ConcurrentCloseDuringCaptureNoLeak(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)

	ctx, release := b.BeginBatchContext(context.Background())
	batch := archiveBatchFromContext(ctx)

	entered := make(chan struct{})
	allowFinish := make(chan struct{})
	var closeCount atomic.Int32
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		close(entered)
		<-allowFinish
		snap, handled, err := b.captureSharedArchiveBase(ctx, requiredBlock)
		if err != nil || !handled || snap == nil {
			return snap, handled, err
		}
		origClose := snap.closeFn
		snap.closeFn = func() {
			closeCount.Add(1)
			if origClose != nil {
				origClose()
			}
		}
		return snap, handled, nil
	}

	done := make(chan struct{})
	var bal int64
	var err error
	go func() {
		defer close(done)
		bal, err = b.GetBalanceAtContext(ctx, recipient, 1)
	}()

	<-entered
	// Close the batch while capture is still in flight; close() must NOT block on capture.
	release()
	close(allowFinish)
	<-done

	// Archive call falls back cleanly to an unbatched snapshot after batch closure.
	if err != nil || bal != 500 {
		t.Fatalf("GetBalanceAtContext after concurrent batch close = (%d, %v), want (500, nil)", bal, err)
	}
	// The discarded batch snapshot must have been closed exactly once (zero leak).
	if got := closeCount.Load(); got != 1 {
		t.Fatalf("captured snapshot closeFn count = %d, want 1", got)
	}
	batch.mu.Lock()
	leakedBase := batch.base
	batch.mu.Unlock()
	if leakedBase != nil {
		t.Fatal("closed batch retained non-nil base snapshot")
	}
}

func TestArchiveBatchLeaseRetry_RealColdManagerAndRetry(t *testing.T) {
	b, recipient := seedPebbleArchiveBatchChain(t)
	coldDir := t.TempDir()
	if err := snapshots.PublishManifest(coldDir, snapshots.NewManifest(0, 0, nil)); err != nil {
		t.Fatalf("PublishManifest: %v", err)
	}
	coldMgr, err := snapshots.OpenManager(coldDir)
	if err != nil {
		t.Fatalf("OpenManager: %v", err)
	}
	b.SetStateColdHistory(coldMgr)

	ctx, release := b.BeginBatchContext(context.Background())
	defer release()
	batch := archiveBatchFromContext(ctx)

	// Simulate transient busy lease on first attempt, then delegate to real
	// captureSharedArchiveBase which pins the real cold Manager + Pebble MVCC view.
	var attempts atomic.Int32
	batch.captureBaseFn = func(ctx context.Context, requiredBlock uint64) (*sharedArchiveBaseSnapshot, bool, error) {
		if attempts.Add(1) == 1 {
			return nil, true, snapshots.ErrHistoryReadLeaseBusy
		}
		return b.captureSharedArchiveBase(ctx, requiredBlock)
	}

	bal, err := b.GetBalanceAtContext(ctx, recipient, 1)
	if err != nil || bal != 500 {
		t.Fatalf("GetBalanceAtContext = (%d, %v), want (500, nil)", bal, err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts = %d, want 2", attempts.Load())
	}
}
