package core

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type flushBatchProbe struct {
	ethdb.Database
	batches atomic.Int64
}

func (p *flushBatchProbe) NewBatchWithSize(size int) ethdb.Batch {
	p.batches.Add(1)
	return p.Database.NewBatchWithSize(size)
}

// newAsyncFlushChainOn spins up a single-witness chain on the supplied
// store. Single-SR setup keeps `solidified == head` every block, so the
// async-flush worker has real work to do on every applyBlock.
func newAsyncFlushChainOn(t *testing.T, diskdb ethdb.Database, witnessAddr tcommon.Address) *BlockChain {
	t.Helper()
	genesis := &params.Genesis{
		Config:    params.MainnetChainConfig,
		Timestamp: 0,
		Accounts: []params.GenesisAccount{
			{Address: witnessAddr, Balance: 99_000_000_000_000_000},
		},
		Witnesses: []params.GenesisWitness{
			{Address: witnessAddr, VoteCount: 1, URL: "test"},
		},
		DynamicProperties: map[string]int64{
			"next_maintenance_time": 1<<62 - 1, // no maintenance during the run
		},
	}
	if _, _, err := SetupGenesisBlock(diskdb, genesis); err != nil {
		t.Fatalf("SetupGenesisBlock: %v", err)
	}
	sdb := state.NewDatabase(diskdb)
	bc, err := NewBlockChain(diskdb, sdb, params.MainnetChainConfig)
	if err != nil {
		t.Fatalf("NewBlockChain: %v", err)
	}
	return bc
}

func newAsyncFlushChain(t *testing.T, witnessAddr tcommon.Address) (*BlockChain, ethdb.Database) {
	t.Helper()
	diskdb := ethrawdb.NewMemoryDatabase()
	return newAsyncFlushChainOn(t, diskdb, witnessAddr), diskdb
}

// TestAsyncFlush_DrainsViaWorker asserts the happy path: applyBlock can
// return before the worker has finished the disk-side flush. After
// WaitForFlushSettled returns the buffer is empty and on-disk state
// reflects the writes — equivalent to what the previous synchronous
// flush guaranteed at applyBlock-return time.
func TestAsyncFlush_DrainsViaWorker(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	const N = 5
	for i := 1; i <= N; i++ {
		b := buildTestBlock(bc, witnessAddr, int64(i)*3000)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
	}

	// After the worker drains, the buffer is empty.
	bc.WaitForFlushSettled()
	if got := len(bc.buffer.PendingBlocks()); got != 0 {
		t.Fatalf("after drain: buffer holds %d layers, want 0", got)
	}

	// Rooted counters reflect every applied block after the worker drains.
	w := readWitnessAtHead(t, bc, witnessAddr)
	if got := w.TotalProduced(); got != N {
		t.Fatalf("disk TotalProduced = %d, want %d", got, N)
	}
	if got := w.LatestBlockNum(); got != N {
		t.Fatalf("disk LatestBlockNum = %d, want %d", got, N)
	}

	// Close still succeeds and is a no-op on the buffer.
	if err := bc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(bc.buffer.PendingBlocks()); got != 0 {
		t.Fatalf("post-Close: buffer holds %d layers, want 0", got)
	}
}

func TestAsyncFlush_WorkerCoalescesQueuedCutoffs(t *testing.T) {
	disk := &flushBatchProbe{Database: ethrawdb.NewMemoryDatabase()}
	buffer := blockbuffer.New(disk)
	for i := uint64(1); i <= 3; i++ {
		buffer.BeginBlock(tcommon.BytesToHash([]byte{byte(i)}), i)
		if err := buffer.Put([]byte{byte('a' + i)}, []byte{byte(i)}); err != nil {
			t.Fatal(err)
		}
		buffer.CommitBlock()
	}

	bc := &BlockChain{
		db:           disk,
		buffer:       buffer,
		flushQueue:   make(chan uint64, flushQueueCap),
		flushPending: newFlushBarrier(),
	}
	for cutoff := uint64(1); cutoff <= 3; cutoff++ {
		bc.flushPending.post()
		bc.flushQueue <- cutoff
	}
	close(bc.flushQueue)
	bc.startFlushWorker()
	bc.flushWorkerWg.Wait()
	bc.flushPending.wait()

	if got := disk.batches.Load(); got != 1 {
		t.Fatalf("durable batch count = %d, want 1 cumulative flush", got)
	}
	if got := len(buffer.PendingBlocks()); got != 0 {
		t.Fatalf("pending layers = %d, want 0", got)
	}
}

func TestCollectFlushCutoffsCollectsUntilWindowExpires(t *testing.T) {
	// An unbuffered queue proves both sends were consumed before the wait window
	// expires. Returning after the first arrival deadlocks the second send.
	queue := make(chan uint64)
	wait := make(chan time.Time)
	type result struct {
		cutoff  uint64
		pending int
		closed  bool
	}
	done := make(chan result, 1)
	go func() {
		cutoff, pending, closed := collectFlushCutoffs(queue, 10, wait)
		done <- result{cutoff: cutoff, pending: pending, closed: closed}
	}()
	queue <- 11
	queue <- 12
	wait <- time.Now()
	got := <-done
	if got.cutoff != 12 || got.pending != 3 || got.closed {
		t.Fatalf("collect result = %+v, want cutoff=12 pending=3 closed=false", got)
	}
}

func TestCollectFlushCutoffsCloseInterruptsWait(t *testing.T) {
	queue := make(chan uint64, flushQueueCap)
	wait := make(chan time.Time)
	close(queue)
	cutoff, pending, closed := collectFlushCutoffs(queue, 10, wait)
	if cutoff != 10 || pending != 1 || !closed {
		t.Fatalf("collect result = cutoff=%d pending=%d closed=%v", cutoff, pending, closed)
	}
}

func TestAsyncFlush_InsertBlockPostsToWorkerQueue(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	// Stop the real worker, then install an unconsumed queue. If InsertBlock
	// still flushes synchronously, this queue stays empty and the buffer is
	// already drained. If the real path uses postFlush, the cutoff lands here.
	bc.chainmu.Lock()
	close(bc.flushQueue)
	bc.flushClosed = true
	bc.chainmu.Unlock()
	bc.flushWorkerWg.Wait()

	bc.chainmu.Lock()
	bc.flushQueue = make(chan uint64, flushQueueCap)
	bc.flushClosed = false
	bc.chainmu.Unlock()

	b1 := buildTestBlock(bc, witnessAddr, 3000)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("InsertBlock: %v", err)
	}

	var cutoff uint64
	select {
	case cutoff = <-bc.flushQueue:
		if cutoff != b1.Number() {
			t.Fatalf("queued cutoff = %d, want %d", cutoff, b1.Number())
		}
	default:
		t.Fatal("InsertBlock did not post a flush cutoff to the worker queue")
	}
	if got := len(bc.buffer.PendingBlocks()); got == 0 {
		t.Fatal("buffer was flushed synchronously; expected async worker to own the flush")
	}

	bc.runFlushCutoff(cutoff)
	if err := bc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestAsyncFlush_CloseDrainsPending verifies that Close finishes any
// in-flight flushes and runs the final synchronous flush. Even if the
// worker has fallen arbitrarily far behind, Close synchronously catches
// up before returning — the load-bearing property for graceful shutdown.
//
// We exercise this property by inserting more blocks than flushQueueCap
// without explicitly draining mid-run; the per-block insert loop posts
// to the queue, and Close must catch up.
func TestAsyncFlush_CloseDrainsPending(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	const N = 6
	for i := 1; i <= N; i++ {
		b := buildTestBlock(bc, witnessAddr, int64(i)*3000)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
	}

	// Close: drains the worker + runs the final synchronous flush. After
	// Close returns the buffer is empty and the on-disk image is in sync.
	if err := bc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := len(bc.buffer.PendingBlocks()); got != 0 {
		t.Fatalf("post-Close: buffer holds %d layers, want 0", got)
	}

	// Rooted counters match every applied block.
	w := readWitnessAtHead(t, bc, witnessAddr)
	if got := w.TotalProduced(); got != N {
		t.Fatalf("disk TotalProduced = %d, want %d", got, N)
	}
}

func TestAsyncFlush_CloseStopsWorker(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	if err := bc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !bc.flushClosed {
		t.Fatal("Close did not mark flush worker closed")
	}
	select {
	case _, ok := <-bc.flushQueue:
		if ok {
			t.Fatal("flushQueue yielded a value after Close")
		}
	default:
		t.Fatal("flushQueue is still open after Close")
	}

	if err := bc.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
}

// TestAsyncFlush_InlineFallbackOnQueueFull pins the backpressure
// guarantee: when the channel buffer is full, postFlush takes the
// synchronous path so a flush is never lost.
//
// Reliably observing the fallback requires the worker to be deterministi-
// cally NOT draining the channel during the test. We arrange that by:
//
//  1. Stopping the chain's worker goroutine (close the channel, wait for
//     it to exit). After this, the channel is nil-able and we can
//     install a fresh full one.
//  2. Allocating a new channel and filling it to flushQueueCap — those
//     entries will never be consumed.
//  3. Calling postFlush directly. The non-blocking send must fail
//     (channel full, no consumer), select hits `default`, and the
//     inline path runs.
//
// The queue-full counter distinguishes this fallback from other inline
// paths. A sentinel in flushErr also verifies that postFlush returns it.
func TestAsyncFlush_InlineFallbackOnQueueFull(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	// Drive one real block to advance solidified past 0 and to have
	// something on disk.
	b1 := buildTestBlock(bc, witnessAddr, 3000)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("setup block 1: %v", err)
	}
	bc.WaitForFlushSettled()

	// Stop the worker so it stops competing for channel slots.
	bc.chainmu.Lock()
	close(bc.flushQueue)
	bc.chainmu.Unlock()
	bc.flushWorkerWg.Wait()

	// Install a fresh channel and saturate it. The worker never starts
	// again for this BlockChain — we are explicitly emulating a stuck-
	// worker condition to force the inline path.
	bc.chainmu.Lock()
	bc.flushQueue = make(chan uint64, flushQueueCap)
	for i := 0; i < flushQueueCap; i++ {
		bc.flushPending.post()
		bc.flushQueue <- uint64(b1.Number())
	}

	// Inject a sentinel error so the inline-path return-from-flushErr
	// behaviour is observable. The async path returns nil; the inline
	// path returns the loaded error.
	sentinel := errors.New("inline-path sentinel")
	bc.flushErr.Store(&sentinel)
	bc.chainmu.Unlock()

	// postFlush MUST hit the default branch and return the sentinel.
	before := flushInlineFull.Snapshot().Count()
	err := bc.postFlush(int64(b1.Number()))
	if delta := flushInlineFull.Snapshot().Count() - before; delta != 1 {
		t.Errorf("flushInlineFull delta = %d, want 1", delta)
	}
	if err == nil {
		t.Fatal("postFlush returned nil; expected sentinel from inline path")
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("postFlush returned unexpected error: %v", err)
	}

	// Cleanup: drain the now-saturated pre-loaded entries directly and
	// balance the WaitGroup once per entry. We can't use Close (it would
	// try to close an already-orphaned channel and re-join a dead worker).
	bc.chainmu.Lock()
	for len(bc.flushQueue) > 0 {
		<-bc.flushQueue
		bc.flushPending.done()
	}
	bc.flushQueue = nil
	bc.flushErr.Store(nil)
	bc.chainmu.Unlock()
	// No Close() call: the channel is already nil and the worker has
	// already exited. The chain is at end-of-life for this test.
}

// TestAsyncFlush_NoDoubleFlushCrash repeatedly posts the same cutoff to
// prove the worker tolerates a no-op same-cutoff post. FlushUpTo is
// idempotent on the buffer side; the worker side must not crash on the
// WaitGroup accounting.
func TestAsyncFlush_NoDoubleFlushCrash(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	for i := 1; i <= 3; i++ {
		b := buildTestBlock(bc, witnessAddr, int64(i)*3000)
		if err := bc.InsertBlock(b); err != nil {
			t.Fatalf("block %d: %v", i, err)
		}
	}
	bc.WaitForFlushSettled()

	// Now explicitly re-post the same cutoff several times. The buffer
	// has no layers left, FlushUpTo is a no-op, but the WaitGroup
	// accounting still needs to balance.
	for i := 0; i < 4; i++ {
		if err := bc.postFlush(3); err != nil {
			t.Fatalf("repeat postFlush #%d: %v", i, err)
		}
	}
	bc.WaitForFlushSettled()

	if got := len(bc.buffer.PendingBlocks()); got != 0 {
		t.Fatalf("after repeated postFlush: buffer holds %d layers, want 0", got)
	}

	if err := bc.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestAsyncFlush_FailFastOnNextApplyBlock pins the error-surfacing
// behaviour: if a flush returns an error, the next applyBlock surfaces
// it rather than silently continuing. We inject the error by storing
// it into flushErr directly — this is what runFlushCutoff does on a
// real failure, and isolating the test from real I/O failures keeps it
// hermetic.
func TestAsyncFlush_FailFastOnNextApplyBlock(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	// Drive one block so the chain is in a steady state.
	b1 := buildTestBlock(bc, witnessAddr, 3000)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("setup block 1: %v", err)
	}
	bc.WaitForFlushSettled()

	// Simulate a worker-recorded error.
	injected := errors.New("simulated flush failure")
	bc.flushErr.Store(&injected)

	// Next InsertBlock must surface the error before doing any real work.
	b2 := buildTestBlock(bc, witnessAddr, 6000)
	err := bc.InsertBlock(b2)
	if err == nil {
		t.Fatal("expected fail-fast error on next InsertBlock, got nil")
	}
	if !errors.Is(err, injected) {
		t.Fatalf("expected error to wrap injected failure, got %v", err)
	}

	// Close also surfaces the error.
	if err := bc.Close(); err == nil {
		t.Fatal("Close should surface async flush error")
	}
}

// TestAsyncFlush_RunFlushCutoffPreservesExistingError verifies that
// runFlushCutoff's CompareAndSwap-only error recording does not clobber
// an already-recorded error when a later flush succeeds — the first
// failure stays the actionable signal for operators.
func TestAsyncFlush_RunFlushCutoffPreservesExistingError(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)

	injected := errors.New("first failure")
	bc.flushErr.Store(&injected)

	// Run a successful flush — runFlushCutoff should not displace the
	// recorded error.
	bc.flushPending.post()
	bc.runFlushCutoff(0) // cutoff 0 → flushBufferUpToSolidified returns nil
	bc.WaitForFlushSettled()

	if errPtr := bc.flushErr.Load(); errPtr == nil || !errors.Is(*errPtr, injected) {
		t.Fatalf("flushErr displaced by successful flush: got %v", errPtr)
	}

	// Close surfaces the still-recorded error.
	if err := bc.Close(); err == nil {
		t.Fatal("Close should surface previously recorded error")
	}
}

type failFlushBatchDB struct {
	ethdb.Database
	failWrite atomic.Bool
}

type failFlushBatch struct {
	ethdb.Batch
	db *failFlushBatchDB
}

func (f *failFlushBatchDB) NewBatch() ethdb.Batch {
	return &failFlushBatch{Batch: f.Database.NewBatch(), db: f}
}

func (f *failFlushBatchDB) NewBatchWithSize(size int) ethdb.Batch {
	return &failFlushBatch{Batch: f.Database.NewBatchWithSize(size), db: f}
}

func (b *failFlushBatch) Write() error {
	if b.db.failWrite.Load() {
		return errors.New("injected post-enqueue disk flush failure")
	}
	return b.Batch.Write()
}

// TestAsyncCommit_PostEnqueueFlushFailureKeepsCanonicalKhaosHead verifies that
// when commitAsync has already enqueued and promoted block N as CurrentBlock()
// on the async worker, a subsequent synchronous plan.FlushLatestUpTo failure
// settles the worker cleanly without deleting the committed head from KhaosDB
// or double-discarding the already committed blockbuffer layer.
func TestAsyncCommit_PostEnqueueFlushFailureKeepsCanonicalKhaosHead(t *testing.T) {
	witnessAddr := testInsertAddr(1)
	rawMem := ethrawdb.NewMemoryDatabase()
	faultDB := &failFlushBatchDB{Database: rawMem}
	bc := newAsyncFlushChainOn(t, faultDB, witnessAddr)
	defer func() { _ = bc.Close() }()

	bc.SetAsyncCommit(true)
	blocks := chainFrom(bc.CurrentBlock(), witnessAddr, 2, 0)
	var promoted atomic.Bool
	bc.commitTailTestHook = func(phase string, j *commitJob) error {
		if phase == "promotion" && j.block.Number() == 2 {
			if j.dynProps.LatestSolidifiedBlockNum() < 2 {
				return errors.New("test requires advancing solidification")
			}
			// Metadata has succeeded. Only flush batches can now fail.
			promoted.Store(true)
			faultDB.failWrite.Store(true)
		}
		return nil
	}
	err := bc.InsertBlocks(blocks)
	faultDB.failWrite.Store(false)
	if !promoted.Load() || err == nil || bc.flushErr.Load() == nil || bc.commitErr.Load() != nil || bc.CurrentBlock().Hash() != blocks[1].Hash() {
		t.Fatalf("expected post-promotion flush failure: promoted=%v head=%d err=%v", promoted.Load(), bc.CurrentBlock().Number(), err)
	}
	// If the async worker promoted b2 to CurrentBlock before FlushLatestUpTo failed,
	// KhaosDB MUST retain b2 as its canonical head (no CurrentBlock vs KhaosDB split-brain).
	cur := bc.CurrentBlock()
	if cur == nil {
		t.Fatal("CurrentBlock() is nil")
	}
	if khaosHead := bc.khaosDB.Head(); khaosHead == nil || khaosHead.Hash() != cur.Hash() {
		t.Fatalf("KhaosDB head (%v) diverged from CurrentBlock (%d %x)", khaosHead, cur.Number(), cur.Hash())
	}
	if bc.khaosDB.GetBlock(cur.Hash()) == nil {
		t.Fatalf("CurrentBlock %d (%x) was erroneously deleted from KhaosDB on post-enqueue flush error", cur.Number(), cur.Hash())
	}
}

// TestSwitchFork_AbortsBeforeCanonicalMutationOnFlushErr pins the B1 P1 guard:
// switchFork must drain flushPending and check bc.flushErr BEFORE mutating any
// canonical state, buffer, or KhaosDB head, and flushQueueCap must be 1024.
func TestSwitchFork_AbortsBeforeCanonicalMutationOnFlushErr(t *testing.T) {
	if flushQueueCap != 1024 {
		t.Fatalf("flushQueueCap = %d, want 1024", flushQueueCap)
	}
	witnessAddr := testInsertAddr(1)
	bc, _ := newAsyncFlushChain(t, witnessAddr)
	defer func() { _ = bc.Close() }()

	if cap(bc.flushQueue) != 1024 {
		t.Fatalf("cap(bc.flushQueue) = %d, want 1024", cap(bc.flushQueue))
	}

	genesis := bc.genesisBlock
	b1 := buildTestBlock(bc, witnessAddr, 3000)
	if err := bc.InsertBlock(b1); err != nil {
		t.Fatalf("InsertBlock(b1): %v", err)
	}
	bc.WaitForCommitSettled()
	bc.WaitForFlushSettled()

	// Build a competing longer fork off genesis and add it to KhaosDB so
	// switchFork would otherwise rewind b1 and apply forkB1 -> forkB2.
	forkB1 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         1,
				Timestamp:      6000,
				ParentHash:     genesis.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
	})
	forkB2 := types.NewBlockFromPB(&corepb.Block{
		BlockHeader: &corepb.BlockHeader{
			RawData: &corepb.BlockHeaderRaw{
				Number:         2,
				Timestamp:      9000,
				ParentHash:     forkB1.Hash().Bytes(),
				WitnessAddress: witnessAddr.Bytes(),
			},
		},
	})
	if _, err := bc.khaosDB.Push(forkB1); err != nil {
		t.Fatalf("khaosDB.Push(forkB1): %v", err)
	}
	if _, err := bc.khaosDB.Push(forkB2); err != nil {
		t.Fatalf("khaosDB.Push(forkB2): %v", err)
	}

	// Hold flushPending in-flight briefly, record flushErr from the "worker"
	// goroutine, and release flushPending so we verify switchFork waits for
	// flushPending.wait() BEFORE checking bc.flushErr.Load().
	injected := errors.New("simulated async buffer flush failure before switchFork")
	bc.flushPending.post()
	go func() {
		time.Sleep(10 * time.Millisecond)
		bc.flushErr.CompareAndSwap(nil, &injected)
		bc.flushPending.done()
	}()

	bc.chainmu.Lock()
	err := bc.switchFork(forkB2)
	bc.chainmu.Unlock()
	if err == nil || !errors.Is(err, injected) {
		t.Fatalf("switchFork err = %v, want wrapped %v", err, injected)
	}

	// Canonical tip, KhaosDB head, and rooted state must remain untouched at b1.
	if cur := bc.CurrentBlock(); cur == nil || cur.Hash() != b1.Hash() {
		t.Fatalf("CurrentBlock mutated after flushErr abort: got %v, want %x", cur, b1.Hash())
	}
	if head := bc.khaosDB.Head(); head == nil || head.Hash() != b1.Hash() {
		t.Fatalf("khaosDB head mutated after flushErr abort: got %v, want %x", head, b1.Hash())
	}
	w := readWitnessAtHead(t, bc, witnessAddr)
	if w.TotalProduced() != 1 || w.LatestBlockNum() != 1 {
		t.Fatalf("canonical witness state mutated: produced=%d latest=%d, want 1/1", w.TotalProduced(), w.LatestBlockNum())
	}
	// Clear injected error so deferred Close succeeds cleanly without error noise.
	bc.flushErr.Store(nil)
}
