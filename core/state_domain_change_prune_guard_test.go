package core

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/types"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

func TestStateDomainChangePruneGuardOnlyBusyAllowsFallback(t *testing.T) {
	for _, name := range []string{"index", "chain"} {
		t.Run(name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			unlock := f.bc.stateHistoryIndexMu.Unlock
			if name == "index" {
				f.bc.stateHistoryIndexMu.Lock()
			} else {
				f.bc.chainmu.Lock()
				unlock = f.bc.chainmu.Unlock
			}
			called := false
			ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error { called = true; return nil })
			unlock()
			if ran || err != nil || called {
				t.Fatalf("busy ran=%v err=%v called=%v", ran, err, called)
			}
			assertStateDomainChangeGuardUnlocked(t, f)
			ran, err = f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error { called = true; return nil })
			if !ran || err != nil || !called {
				t.Fatalf("retry ran=%v err=%v called=%v", ran, err, called)
			}
		})
	}
}

func TestStateDomainChangePruneGuardReadyIsOnlyALockHint(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	for _, name := range []string{"index", "chain"} {
		t.Run(name, func(t *testing.T) {
			unlock := f.bc.stateHistoryIndexMu.Unlock
			if name == "index" {
				f.bc.stateHistoryIndexMu.Lock()
			} else {
				f.bc.chainmu.Lock()
				unlock = f.bc.chainmu.Unlock
			}
			ready, err := f.bc.TryStateDomainChangePruneGuardReady(context.Background())
			unlock()
			if ready || err != nil {
				t.Fatalf("busy %s hint = %v, %v", name, ready, err)
			}
		})
	}
	ready, err := f.bc.TryStateDomainChangePruneGuardReady(context.Background())
	if !ready || err != nil {
		t.Fatalf("uncontended hint = %v, %v", ready, err)
	}
	assertStateDomainChangeGuardUnlocked(t, f)
	// A ready hint does not validate proof state or authorize a callback.
	called := false
	admitted, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, common.Hash{9}, func() error {
		called = true
		return nil
	})
	if admitted || err == nil || called {
		t.Fatalf("changed proof after ready hint: admitted=%v err=%v called=%v", admitted, err, called)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	ready, err = f.bc.TryStateDomainChangePruneGuardReady(ctx)
	if ready || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled hint = %v, %v", ready, err)
	}
}

func TestStateDomainChangePruneGuardRejectsUnprovenWork(t *testing.T) {
	for _, entry := range []string{"try", "queued"} {
		t.Run(entry, func(t *testing.T) {
			for _, name := range []string{"zero-through", "proof-behind", "zero-hash", "nil-work", "closed", "history-disabled", "nil-config", "head", "solidified", "missing-proof", "proof-replaced", "missing-through", "missing-finish", "missing-index", "finish-behind", "index-behind", "finish-hash", "index-hash", "unbound-finish", "unbound-index", "read-error", "canceled"} {
				t.Run(name, func(t *testing.T) {
					f := newPostingPruneGuardFixture(t)
					ctx := context.Background()
					through, proofHead, proofHash := uint64(2), uint64(4), f.blocks[4].Hash()
					called := false
					work := func() error { called = true; return nil }
					switch name {
					case "zero-through":
						through = 0
					case "proof-behind":
						proofHead = 1
					case "zero-hash":
						proofHash = common.Hash{}
					case "nil-work":
						work = nil
					case "closed":
						f.bc.closed.Store(true)
						defer f.bc.closed.Store(false)
					case "history-disabled":
						f.bc.config.HistoryEnabled = false
					case "nil-config":
						cfg := f.bc.config
						f.bc.config = nil
						defer func() { f.bc.config = cfg }()
					case "head":
						f.bc.currentBlock.Store(f.blocks[3])
					case "solidified":
						dp := f.bc.cachedDynProps()
						dp.SetLatestSolidifiedBlockNum(1)
						f.bc.storeDynPropsCache(dp)
					case "missing-proof", "missing-through":
						store := rawdb.NewMemoryDatabase()
						defer func() { _ = store.Close() }()
						for _, block := range f.blocks {
							if name == "missing-proof" && block.Number() == 4 || name == "missing-through" && block.Number() == 2 {
								continue
							}
							if err := rawdb.WriteBlock(store, block); err != nil {
								t.Fatal(err)
							}
						}
						f.bc.chaindb = rawdb.NewChainDB(store, nil)
					case "proof-replaced":
						replacement := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4, Timestamp: 99}}})
						if err := rawdb.WriteBlock(f.db, replacement); err != nil {
							t.Fatal(err)
						}
					case "read-error":
						f.db.readErr = errors.New("injected proof read error")
						defer func() { f.db.readErr = nil }()
					case "canceled":
						var cancel context.CancelFunc
						ctx, cancel = context.WithCancel(ctx)
						cancel()
					default:
						stage := rawdb.StageFinish
						if name == "missing-index" || name == "index-behind" || name == "index-hash" || name == "unbound-index" {
							stage = rawdb.StageStateHistoryIndex
						}
						var err error
						switch name {
						case "missing-finish", "missing-index":
							err = rawdb.DeleteStageProgress(f.db, stage)
						case "finish-behind", "index-behind":
							err = rawdb.WriteStageProgressWithHash(f.db, stage, 1, f.blocks[1].Hash())
						case "finish-hash", "index-hash":
							err = rawdb.WriteStageProgressWithHash(f.db, stage, 6, common.Hash{0xee})
						case "unbound-finish", "unbound-index":
							err = rawdb.WriteStageProgress(f.db, stage, 6)
						}
						if err != nil {
							t.Fatal(err)
						}
					}
					invoke := f.bc.TryWithStateDomainChangePruneGuard
					if entry == "queued" {
						invoke = f.bc.WithStateDomainChangePruneGuard
					}
					ran, err := invoke(ctx, through, proofHead, proofHash, work)
					if ran || err == nil || called {
						t.Fatalf("rejected ran=%v err=%v called=%v", ran, err, called)
					}
					assertStateDomainChangeGuardUnlocked(t, f)
				})
			}
			var bc *BlockChain
			invoke := bc.TryWithStateDomainChangePruneGuard
			if entry == "queued" {
				invoke = bc.WithStateDomainChangePruneGuard
			}
			if ran, err := invoke(context.Background(), 2, 4, common.Hash{1}, func() error { return nil }); ran || err == nil {
				t.Fatalf("nil chain ran=%v err=%v", ran, err)
			}

		})
	}
}

func assertStateDomainChangeGuardUnlocked(t *testing.T, f postingPruneGuardFixture) {
	t.Helper()
	if !f.bc.stateHistoryIndexMu.TryLock() {
		t.Fatal("index lock leaked")
	}
	f.bc.stateHistoryIndexMu.Unlock()
	if !f.bc.chainmu.TryLock() {
		t.Fatal("chain lock leaked")
	}
	f.bc.chainmu.Unlock()
}

func TestStateDomainChangePruneGuardHoldsLocksThroughFlush(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	f.db.beforeWrite = func() error {
		if f.bc.chainmu.TryLock() {
			f.bc.chainmu.Unlock()
			return errors.New("chain lock missing at write")
		}
		if f.bc.stateHistoryIndexMu.TryLock() {
			f.bc.stateHistoryIndexMu.Unlock()
			return errors.New("index lock missing at write")
		}
		close(entered)
		<-release
		// A later async writer can publish an unrelated immutable block key
		// without taking chainmu. The selected old range must leave it intact.
		return f.db.Put([]byte("newer-history-fixture"), []byte{9})
	}
	done := make(chan error, 1)
	go func() {
		ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error {
			batch := f.db.NewBatch()
			if err := batch.Put([]byte("guard-flush-fixture"), []byte{1}); err != nil {
				return err
			}
			return batch.Write()
		})
		if !ran && err == nil {
			err = errors.New("work not entered")
		}
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("guard before write: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("guard did not reach write")
	}
	closed, oldWriter := make(chan error, 1), make(chan struct{})
	go func() { closed <- f.bc.Close() }()
	go func() { f.bc.chainmu.Lock(); close(oldWriter); f.bc.chainmu.Unlock() }()
	// Direct TryLock assertions inside the blocked Write prove exclusion;
	// completion channels check both waiters can finish after work returns.
	unblock()
	for name, ch := range map[string]<-chan error{"guard": done, "close": closed} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s blocked", name)
		}
	}
	select {
	case <-oldWriter:
	case <-time.After(5 * time.Second):
		t.Fatal("old writer lock leaked")
	}
	if value, err := f.db.Get([]byte("guard-flush-fixture")); err != nil || len(value) != 1 {
		t.Fatalf("work flush value=%x err=%v", value, err)
	}
	if value, err := f.db.Get([]byte("newer-history-fixture")); err != nil || len(value) != 1 {
		t.Fatalf("newer row value=%x err=%v", value, err)
	}
}

type stateDomainChangeGuardReadHookDB struct {
	ethdb.KeyValueStore
	once      sync.Once
	beforeGet func()
}

func (db *stateDomainChangeGuardReadHookDB) Get(key []byte) ([]byte, error) {
	db.once.Do(db.beforeGet)
	return db.KeyValueStore.Get(key)
}

func TestStateDomainChangePruneGuardCancelAndBatchErrorReleaseLocks(t *testing.T) {
	for _, name := range []string{"cancel-during-proof", "batch-error", "callback-canceled"} {
		t.Run(name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			want := errors.New("injected batch failure")
			switch name {
			case "cancel-during-proof":
				db := &stateDomainChangeGuardReadHookDB{KeyValueStore: f.db, beforeGet: cancel}
				f.bc.db, f.bc.chaindb = db, rawdb.NewChainDB(db, nil)
				want = context.Canceled
			case "callback-canceled":
				want = context.Canceled
			}
			f.db.beforeWrite = func() error { return want }
			called := false
			ran, err := f.bc.TryWithStateDomainChangePruneGuard(ctx, 2, 4, f.blocks[4].Hash(), func() error {
				called = true
				if name == "callback-canceled" {
					cancel()
					return ctx.Err()
				}
				batch := f.db.NewBatch()
				if err := batch.Put([]byte("failed-fixture"), []byte{1}); err != nil {
					return err
				}
				return batch.Write()
			})
			if !errors.Is(err, want) || ran != called || called == (name == "cancel-during-proof") {
				t.Fatalf("ran=%v called=%v err=%v want=%v", ran, called, err, want)
			}
			if ok, err := f.db.Has([]byte("failed-fixture")); err != nil || ok {
				t.Fatalf("failed write visible=%v err=%v", ok, err)
			}
			assertStateDomainChangeGuardUnlocked(t, f)
		})
	}
}

func TestStateDomainChangePruneGuardRejectsUnsettledOrFailedPrefix(t *testing.T) {
	for _, name := range []string{"inflight", "committed", "commit-error", "flush-error", "nil-buffer", "newer-layer"} {
		t.Run(name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			fail := errors.New("injected async failure")
			switch name {
			case "inflight", "committed", "newer-layer":
				height := uint64(2)
				if name == "newer-layer" {
					height = 5
				}
				f.bc.buffer.BeginBlock(f.blocks[height].Hash(), height)
				if name != "inflight" {
					f.bc.buffer.CommitBlock()
				}
				defer f.bc.buffer.Discard()
			case "commit-error":
				f.bc.commitErr.Store(&fail)
				defer f.bc.commitErr.Store(nil)
			case "flush-error":
				f.bc.flushErr.Store(&fail)
				defer f.bc.flushErr.Store(nil)
			case "nil-buffer":
				buffer := f.bc.buffer
				f.bc.buffer = nil
				defer func() { f.bc.buffer = buffer }()
			}
			// Fixture Finish and index are already durably visible at block 6;
			// this alone must not authorize deletion across a retained old layer.
			called := false
			ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error { called = true; return nil })
			if name == "newer-layer" {
				if !ran || !called || err != nil {
					t.Fatalf("newer layer rejected: ran=%v called=%v err=%v", ran, called, err)
				}
			} else if ran || called || err == nil {
				t.Fatalf("unsafe prefix ran=%v called=%v err=%v", ran, called, err)
			}
			assertStateDomainChangeGuardUnlocked(t, f)
		})
	}
}

type stateDomainChangeGuardBatchStore struct {
	rawdb.StateKVLatestStore
	batch ethdb.Batch
}

func (s stateDomainChangeGuardBatchStore) Put(key, value []byte) error {
	return s.batch.Put(key, value)
}
func (s stateDomainChangeGuardBatchStore) Delete(key []byte) error { return s.batch.Delete(key) }
func (s stateDomainChangeGuardBatchStore) DeleteRange(start, end []byte) error {
	return s.batch.DeleteRange(start, end)
}

func TestStateDomainChangePruneGuardRangeLeavesNewerAsyncRows(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	write := func(height uint64) error {
		return rawdb.WriteStateDomainChangeBlockRows(f.db.KeyValueStore, []*rawdb.StateDomainChange{{
			BlockNum: height, Seq: 1, TxNum: height, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 1},
		}})
	}
	for _, height := range []uint64{1, 2, 5} {
		if err := write(height); err != nil {
			t.Fatal(err)
		}
	}
	f.db.beforeWrite = func() error { return write(6) }
	var stats rawdb.StateDomainChangeDeleteStats
	ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error {
		batch := f.db.NewBatch()
		defer batch.Close()
		var err error
		stats, err = rawdb.DeleteStateDomainChangeBlocksWithOptions(stateDomainChangeGuardBatchStore{StateKVLatestStore: f.db, batch: batch}, []uint64{1, 2}, rawdb.StateDomainChangeDeleteOptions{EnableRangeDelete: true, MinRangeBlocks: 2})
		if err != nil {
			return err
		}
		return batch.Write()
	})
	if !ran || err != nil || stats.RangeRuns != 1 || stats.RangeRows != 2 {
		t.Fatalf("range ran=%v stats=%+v err=%v", ran, stats, err)
	}
	for _, height := range []uint64{1, 2, 5, 6} {
		_, exists, err := rawdb.ReadStateDomainChange(f.db, height, 1)
		if err != nil || exists != (height > 2) {
			t.Fatalf("block %d exists=%v err=%v", height, exists, err)
		}
	}
}

func TestPruneGuardsHandleExpiredBoundaryBelowLowestBlockNum(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	// Simulate block expiry advancing StageChainBlockExpiry to block 3 and
	// deleting expired canonical block/hash rows for blocks 1..2 while blocks
	// 3..4 remain canonical.
	if err := rawdb.WriteStageProgress(f.db, rawdb.StageChainBlockExpiry, 3); err != nil {
		t.Fatal(err)
	}
	for _, height := range []uint64{1, 2} {
		if err := rawdb.DeleteBlockNumberHash(f.db, height); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteBlockBody(f.db, height); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.bc.LowestBlockNum(); got != 3 {
		t.Fatalf("LowestBlockNum() = %d, want 3", got)
	}

	called := false
	ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error {
		called = true
		return nil
	})
	if err != nil || !ran || !called {
		t.Fatalf("range guard below LowestBlockNum failed: ran=%v called=%v err=%v", ran, called, err)
	}

	// Posting prune should also succeed when prunedThrough < LowestBlockNum(),
	// anchoring on the verified canonical proofHead hash instead of the expired
	// block hash.
	chunk, nextAnchor, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, postingPruneGuardLimits(),
	)
	if err != nil {
		t.Fatalf("posting prune below LowestBlockNum failed: %v", err)
	}
	if chunk.RowsDeleted != 2 || !chunk.Complete || nextAnchor != f.blocks[4].Hash() {
		t.Fatalf("unexpected expired-boundary posting prune result: chunk=%+v anchor=%x want=%x", chunk, nextAnchor, f.blocks[4].Hash())
	}

	// Fail closed if the lowest canonical block itself is missing.
	if err := rawdb.DeleteBlockNumberHash(f.db, 3); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteBlockBody(f.db, 3); err != nil {
		t.Fatal(err)
	}
	if ran, err := f.bc.TryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error { return nil }); err == nil || ran {
		t.Fatalf("range guard with corrupt lowest block unexpectedly succeeded: ran=%v err=%v", ran, err)
	}
	if _, _, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, postingPruneGuardLimits(),
	); err == nil {
		t.Fatal("posting prune with corrupt lowest block unexpectedly succeeded")
	}
}

func TestPostingPruneGuardProofExpiredAndAnchorStabilityAcrossBlockExpiry(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	// Add a third stale posting row so a 1-row-per-chunk sweep spans two
	// rolling block-expiry advancements before completing.
	if err := rawdb.WriteStateDomainChangePostingIndex(f.db, &rawdb.StateDomainChange{
		BlockNum: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 2},
	}); err != nil {
		t.Fatal(err)
	}

	// Activate rolling block expiry at height 1 (prunedThrough=2 >= lowest=1).
	if err := rawdb.WriteStageProgress(f.db, rawdb.StageChainBlockExpiry, 1); err != nil {
		t.Fatal(err)
	}
	oneRow := rawdb.StateChangePostingPruneLimits{
		MaxScannedRows: 1, MaxScannedBytes: 1 << 20, MaxDeleteBytes: 1 << 20, MaxDuration: time.Second,
	}
	chunk1, anchor1, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, oneRow,
	)
	if err != nil || chunk1.Complete || len(chunk1.NextCursor) == 0 || anchor1 != f.blocks[4].Hash() {
		t.Fatalf("chunk1 under active expiry failed: chunk=%+v anchor=%x want=%x err=%v", chunk1, anchor1, f.blocks[4].Hash(), err)
	}

	// Advance expiry past prunedThrough (lowest=3) while proofHead=4 stays intact.
	// Resuming with anchor1 must NOT trigger a spurious BoundaryChanged reset.
	if err := rawdb.WriteStageProgress(f.db, rawdb.StageChainBlockExpiry, 3); err != nil {
		t.Fatal(err)
	}
	for _, h := range []uint64{1, 2} {
		if err := rawdb.DeleteBlockNumberHash(f.db, h); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteBlockBody(f.db, h); err != nil {
			t.Fatal(err)
		}
	}
	chunk2, anchor2, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), anchor1, chunk1.NextCursor, oneRow,
	)
	if err != nil || chunk2.Complete || len(chunk2.NextCursor) == 0 || anchor2 != f.blocks[4].Hash() {
		t.Fatalf("chunk2 after prunedThrough expired failed: chunk=%+v anchor=%x err=%v", chunk2, anchor2, err)
	}

	// Advance expiry past proofHead=4 (lowest=5). Calling with the retired proof
	// must classify as ErrStateChangePostingPruneProofExpired (not a generic error).
	if err := rawdb.WriteStageProgress(f.db, rawdb.StageChainBlockExpiry, 5); err != nil {
		t.Fatal(err)
	}
	for _, h := range []uint64{3, 4} {
		if err := rawdb.DeleteBlockNumberHash(f.db, h); err != nil {
			t.Fatal(err)
		}
		if err := rawdb.DeleteBlockBody(f.db, h); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), anchor2, chunk2.NextCursor, oneRow,
	); !errors.Is(err, ErrStateChangePostingPruneProofExpired) {
		t.Fatalf("expired proofHead err = %v, want ErrStateChangePostingPruneProofExpired", err)
	}

	// Refreshing proofHead/proofHash/anchor to canonical block 6 allows the
	// resumed cursor to finish the sweep cleanly.
	chunk3, anchor3, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 6, f.blocks[6].Hash(), f.blocks[6].Hash(), chunk2.NextCursor, postingPruneGuardLimits(),
	)
	if err != nil || !chunk3.Complete || anchor3 != f.blocks[6].Hash() {
		t.Fatalf("chunk3 after proof refresh failed: chunk=%+v anchor=%x err=%v", chunk3, anchor3, err)
	}
	if rows := postingPruneGuardRows(t, f.db); len(rows) != 1 {
		t.Fatalf("remaining posting rows after resumed sweep = %d, want 1 (height 5)", len(rows))
	}

	// Corrupting the lowest canonical block itself must still fail closed with
	// a non-ProofExpired error.
	if err := rawdb.DeleteBlockNumberHash(f.db, 5); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.DeleteBlockBody(f.db, 5); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), anchor2, chunk2.NextCursor, oneRow,
	); err == nil || errors.Is(err, ErrStateChangePostingPruneProofExpired) {
		t.Fatalf("corrupt lowest block err = %v, want non-ProofExpired error", err)
	}
}

func TestPostingPruneClassifiesConcurrentProofExpiryRace(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	if err := rawdb.WriteStateDomainChangePostingIndex(f.db, &rawdb.StateDomainChange{
		BlockNum: 2, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 2},
	}); err != nil {
		t.Fatal(err)
	}
	oneRow := rawdb.StateChangePostingPruneLimits{
		MaxScannedRows: 1, MaxScannedBytes: 1 << 20, MaxDeleteBytes: 1 << 20, MaxDuration: time.Second,
	}
	chunk1, anchor1, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, oneRow,
	)
	if err != nil || chunk1.Complete || len(chunk1.NextCursor) == 0 {
		t.Fatalf("chunk1 failed: chunk=%+v err=%v", chunk1, err)
	}

	// Simulate rolling block expiry retiring proofHead=4 AFTER LowestBlockNum()
	// was initially observed as 0 (and after warmPostingPruneProofCache) but
	// BEFORE the authoritative lookup(4) under chainmu executes.
	var calls atomic.Int32
	base := f.db
	hooked := &postingProofRaceDB{
		KeyValueStore: base,
		onReadBlock4: func() {
			// Call 1 is warmPostingPruneProofCache (pre-lock); call 2 is the
			// authoritative lookup(proofHead) under chainmu after LowestBlockNum().
			if calls.Add(1) == 2 {
				_ = rawdb.WriteStageProgress(base, rawdb.StageChainBlockExpiry, 5)
				_ = rawdb.DeleteBlockNumberHash(base, 4)
				_ = rawdb.DeleteBlockBody(base, 4)
			}
		},
	}
	f.bc.chaindb = rawdb.NewChainDB(hooked, nil)
	if _, _, err := f.bc.PruneStateChangePostingChunk(
		context.Background(), 2, 4, f.blocks[4].Hash(), anchor1, chunk1.NextCursor, oneRow,
	); !errors.Is(err, ErrStateChangePostingPruneProofExpired) {
		t.Fatalf("concurrent proof expiry race err = %v, want ErrStateChangePostingPruneProofExpired", err)
	}
}

type postingProofRaceDB struct {
	ethdb.KeyValueStore
	onReadBlock4 func()
}

func (d *postingProofRaceDB) GetWithPresence(key []byte) ([]byte, bool, error) {
	if len(key) == 10 && key[0] == 'b' && key[1] == '-' && binary.BigEndian.Uint64(key[2:]) == 4 {
		d.onReadBlock4()
	}
	if r, ok := d.KeyValueStore.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		return r.GetWithPresence(key)
	}
	ok, err := d.KeyValueStore.Has(key)
	if err != nil || !ok {
		return nil, false, err
	}
	v, err := d.KeyValueStore.Get(key)
	return v, err == nil, err
}

func stateDomainChangeGuardMetricCounts(m *stateDomainChangePruneGuardMetrics) map[string]int64 {
	return map[string]int64{
		"attempts": m.attempts.Snapshot().Count(), "busy_index": m.busyIndex.Snapshot().Count(),
		"busy_chain": m.busyChain.Snapshot().Count(), "admitted": m.admitted.Snapshot().Count(),
		"prefix_unsettled": m.prefixUnsettled.Snapshot().Count(), "proof_errors": m.proofErrors.Snapshot().Count(),
		"other_errors": m.otherErrors.Snapshot().Count(), "work_errors": m.workErrors.Snapshot().Count(),
	}
}

func assertStateDomainChangeGuardMetricPartition(t *testing.T, m *stateDomainChangePruneGuardMetrics) {
	t.Helper()
	c := stateDomainChangeGuardMetricCounts(m)
	sum := c["busy_index"] + c["busy_chain"] + c["admitted"] + c["prefix_unsettled"] + c["proof_errors"] + c["other_errors"]
	if c["attempts"] != sum || c["work_errors"] > c["admitted"] {
		t.Fatalf("guard metric partition: %+v", c)
	}
}

func TestStateDomainChangePruneGuardMetricsClassifyEachAttempt(t *testing.T) {
	for _, tc := range []struct{ name, outcome string }{
		{"busy-index", "busy_index"}, {"busy-chain", "busy_chain"}, {"admitted", "admitted"},
		{"prefix", "prefix_unsettled"}, {"invalid-proof", "proof_errors"}, {"head-behind", "proof_errors"},
		{"proof-read-error", "proof_errors"}, {"stage-behind", "proof_errors"}, {"stage-hash", "proof_errors"},
		{"canceled", "other_errors"}, {"canceled-during-proof", "other_errors"}, {"closed", "other_errors"},
		{"commit-error", "other_errors"}, {"flush-error", "other_errors"}, {"nil-work", "other_errors"},
		{"nil-db", "other_errors"}, {"work-error", "admitted"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			observation := newStateDomainChangePruneGuardMetrics(metrics.NewRegistry())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			through := uint64(2)
			injected := errors.New("injected guard metrics failure")
			called := false
			work := func() error { called = true; return nil }
			switch tc.name {
			case "busy-index":
				f.bc.stateHistoryIndexMu.Lock()
				defer f.bc.stateHistoryIndexMu.Unlock()
			case "busy-chain":
				f.bc.chainmu.Lock()
				defer f.bc.chainmu.Unlock()
			case "prefix":
				f.bc.buffer.BeginBlock(f.blocks[2].Hash(), 2)
				defer f.bc.buffer.Discard()
			case "invalid-proof":
				through = 5
			case "head-behind":
				f.bc.currentBlock.Store(f.blocks[3])
			case "proof-read-error":
				f.db.readErr = injected
				defer func() { f.db.readErr = nil }()
			case "stage-behind":
				if err := rawdb.WriteStageProgressWithHash(f.db, rawdb.StageFinish, 1, f.blocks[1].Hash()); err != nil {
					t.Fatal(err)
				}
			case "stage-hash":
				if err := rawdb.WriteStageProgressWithHash(f.db, rawdb.StageStateHistoryIndex, 6, common.Hash{99}); err != nil {
					t.Fatal(err)
				}
			case "canceled":
				cancel()
			case "canceled-during-proof":
				db := &stateDomainChangeGuardReadHookDB{KeyValueStore: f.db, beforeGet: cancel}
				f.bc.db, f.bc.chaindb = db, rawdb.NewChainDB(db, nil)
			case "closed":
				f.bc.closed.Store(true)
				defer f.bc.closed.Store(false)
			case "commit-error":
				f.bc.commitErr.Store(&injected)
				defer f.bc.commitErr.Store(nil)
			case "flush-error":
				f.bc.flushErr.Store(&injected)
				defer f.bc.flushErr.Store(nil)
			case "nil-work":
				work = nil
			case "nil-db":
				f.bc.db = nil
				defer func() { f.bc.db = f.db }()
			case "work-error":
				work = func() error { called = true; return injected }
			}
			ran, err := f.bc.tryWithStateDomainChangePruneGuard(ctx, through, 4, f.blocks[4].Hash(), work, observation)
			wantCalled := tc.outcome == "admitted"
			wantErr := tc.name != "admitted" && tc.outcome != "busy_index" && tc.outcome != "busy_chain"
			if ran != wantCalled || called != wantCalled || (err != nil) != wantErr {
				t.Fatalf("semantic result ran=%v called=%v err=%v", ran, called, err)
			}
			counts := stateDomainChangeGuardMetricCounts(observation)
			for name, count := range counts {
				want := int64(0)
				if name == "attempts" || name == tc.outcome || name == "work_errors" && tc.name == "work-error" {
					want = 1
				}
				if count != want {
					t.Fatalf("%s=%d want %d; all=%+v", name, count, want, counts)
				}
			}
			assertStateDomainChangeGuardMetricPartition(t, observation)
		})
	}
}

func TestStateDomainChangePruneGuardMetricsPublishBeforeWorkReturns(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	observation := newStateDomainChangePruneGuardMetrics(metrics.NewRegistry())
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	injected := errors.New("failed work must still be counted")
	done := make(chan error, 1)
	go func() {
		_, err := f.bc.tryWithStateDomainChangePruneGuard(context.Background(), 2, 4, f.blocks[4].Hash(), func() error {
			close(entered)
			<-release
			return injected
		}, observation)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("work did not start")
	}
	counts := stateDomainChangeGuardMetricCounts(observation)
	if counts["attempts"] != 1 || counts["admitted"] != 1 || counts["work_errors"] != 0 {
		t.Fatalf("metrics unavailable until work/pass succeeds: %+v", counts)
	}
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, injected) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("work did not finish")
	}
	if observation.workErrors.Snapshot().Count() != 1 {
		t.Fatal("failed work not counted")
	}
	assertStateDomainChangeGuardMetricPartition(t, observation)
	assertStateDomainChangeGuardUnlocked(t, f)
}

func TestStateDomainChangePruneGuardMetricsConcurrentAndIsolatedRegistries(t *testing.T) {
	first, second := newPostingPruneGuardFixture(t), newPostingPruneGuardFixture(t)
	registry := metrics.NewRegistry()
	one := newStateDomainChangePruneGuardMetrics(registry)
	two := newStateDomainChangePruneGuardMetrics(metrics.NewRegistry())
	first.bc.stateHistoryIndexMu.Lock()
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ran, err := first.bc.tryWithStateDomainChangePruneGuard(context.Background(), 2, 4, first.blocks[4].Hash(), func() error { return nil }, one)
			if ran || err != nil {
				t.Errorf("busy guard ran=%v err=%v", ran, err)
			}
		}()
	}
	wg.Wait()
	first.bc.stateHistoryIndexMu.Unlock()
	if one.attempts.Snapshot().Count() != 32 || one.busyIndex.Snapshot().Count() != 32 {
		t.Fatal(stateDomainChangeGuardMetricCounts(one))
	}
	if two.attempts.Snapshot().Count() != 0 {
		t.Fatal("second registry contaminated")
	}
	ran, err := second.bc.tryWithStateDomainChangePruneGuard(context.Background(), 2, 4, second.blocks[4].Hash(), func() error { return nil }, two)
	if !ran || err != nil || two.admitted.Snapshot().Count() != 1 || one.admitted.Snapshot().Count() != 0 {
		t.Fatalf("isolated guard ran=%v err=%v", ran, err)
	}
	// Re-registering in the same registry retains totals; separate registries
	// have independent counters even though the exported names are identical.
	again := newStateDomainChangePruneGuardMetrics(registry)
	if again.attempts != one.attempts || again.attempts.Snapshot().Count() != 32 {
		t.Fatal("registration reset totals")
	}
	all := registry.GetAll()
	if len(all) != 14 {
		t.Fatalf("registered %d metrics, want 14", len(all))
	}
	for name, value := range stateDomainChangeGuardMetricCounts(one) {
		row := all[stateDomainChangePruneGuardMetricPrefix+name]
		if count, ok := row["count"].(int64); !ok || count != value {
			t.Fatalf("counter %s JSON export=%+v", name, row)
		}
		if _, ok := row["value"]; ok {
			t.Fatalf("counter %s exported as gauge", name)
		}
	}
	for _, name := range []string{"queued/attempts", "queued/chain_busy", "queued/chain_wait/total_ns", "queued/chain_held/total_ns"} {
		row := all[stateDomainChangePruneGuardMetricPrefix+name]
		if value, ok := row["count"].(int64); !ok || value != 0 {
			t.Fatalf("unused queued counter %s=%+v", name, row)
		}
		if _, ok := row["value"]; ok {
			t.Fatalf("queued counter %s exported as gauge", name)
		}
	}
	for _, name := range []string{"queued/chain_wait/max_ns", "queued/chain_held/max_ns"} {
		row := all[stateDomainChangePruneGuardMetricPrefix+name]
		if value, ok := row["value"].(int64); !ok || value != 0 {
			t.Fatalf("unused queued gauge %s=%+v", name, row)
		}
		if _, ok := row["count"]; ok {
			t.Fatalf("queued gauge %s exported as counter", name)
		}
	}
	assertStateDomainChangeGuardMetricPartition(t, one)
	assertStateDomainChangeGuardMetricPartition(t, two)
}
