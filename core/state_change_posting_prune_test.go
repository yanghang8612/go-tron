package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ethrawdb "github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

type postingPruneGuardDB struct {
	ethdb.KeyValueStore
	beforeWrite func() error
	readErr     error
}

func (db *postingPruneGuardDB) Get(key []byte) ([]byte, error) {
	if db.readErr != nil {
		return nil, db.readErr
	}
	return db.KeyValueStore.Get(key)
}

func (db *postingPruneGuardDB) NewBatch() ethdb.Batch {
	return &postingPruneGuardBatch{Batch: db.KeyValueStore.NewBatch(), db: db}
}

type postingPruneGuardBatch struct {
	ethdb.Batch
	db *postingPruneGuardDB
}

func (b *postingPruneGuardBatch) Write() error {
	if b.db.beforeWrite != nil {
		if err := b.db.beforeWrite(); err != nil {
			return err
		}
	}
	return b.Batch.Write()
}

type postingPruneGuardFixture struct {
	bc     *BlockChain
	db     *postingPruneGuardDB
	blocks []*types.Block
}

func newPostingPruneGuardFixture(t *testing.T) postingPruneGuardFixture {
	t.Helper()
	store := ethrawdb.NewMemoryDatabase()
	cfg := cloneMainnetChainConfig()
	cfg.HistoryEnabled = true
	_, _, err := SetupGenesisBlock(store, &params.Genesis{Config: cfg})
	if err != nil {
		t.Fatal(err)
	}
	bc, err := NewBlockChain(store, state.NewDatabase(store), cfg)
	if err != nil {
		t.Fatal(err)
	}
	db := &postingPruneGuardDB{KeyValueStore: store}
	bc.db, bc.chaindb = db, rawdb.NewChainDB(db, nil)
	t.Cleanup(func() {
		db.readErr, db.beforeWrite = nil, nil
		if err := bc.Close(); err != nil {
			t.Errorf("close chain: %v", err)
		}
		_ = store.Close()
	})
	blocks := []*types.Block{bc.CurrentBlock()}
	for height := uint64(1); height <= 6; height++ {
		block := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: int64(height), Timestamp: int64(height * 3000), ParentHash: blocks[height-1].Hash().Bytes(),
		}}})
		if err := rawdb.WriteBlock(store, block); err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, block)
	}
	bc.currentBlock.Store(blocks[6])
	dp := bc.cachedDynProps()
	dp.SetLatestSolidifiedBlockNum(6)
	bc.storeDynPropsCache(dp)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(store, stage, 6, blocks[6].Hash()); err != nil {
			t.Fatal(err)
		}
	}
	for _, height := range []uint64{1, 2, 5} {
		if err := putPostingPruneGuardRow(store, height); err != nil {
			t.Fatal(err)
		}
	}
	return postingPruneGuardFixture{bc: bc, db: db, blocks: blocks}
}

func putPostingPruneGuardRow(db ethdb.KeyValueWriter, height uint64) error {
	return rawdb.WriteStateDomainChangePostingIndex(db, &rawdb.StateDomainChange{
		BlockNum: height, FlatDomain: rawdb.StateFlatDomainAccountLatest, Owner: common.Address{0x41, 1},
	})
}

func postingPruneGuardLimits() rawdb.StateChangePostingPruneLimits {
	return rawdb.StateChangePostingPruneLimits{MaxScannedRows: 10, MaxScannedBytes: 1 << 20, MaxDeleteBytes: 1 << 20, MaxDuration: time.Second}
}

func (f postingPruneGuardFixture) prune(ctx context.Context, anchor common.Hash, cursor []byte, limits rawdb.StateChangePostingPruneLimits) (rawdb.StateChangePostingPruneChunkResult, common.Hash, error) {
	return f.bc.PruneStateChangePostingChunk(ctx, 2, 4, f.blocks[4].Hash(), anchor, cursor, limits)
}

func postingPruneGuardRows(t *testing.T, db ethdb.Iteratee) [][]byte {
	t.Helper()
	v3Prefix, _, _, _ := rawdb.StateHistoryPostingKeyspaceBounds()
	v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
	var rows [][]byte
	for _, prefix := range [][]byte{v3Prefix, v4Prefix} {
		it := db.NewIterator(prefix, nil)
		for it.Next() {
			rows = append(rows, bytes.Clone(it.Key()))
		}
		err := it.Error()
		it.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	return rows
}

func TestStateChangePostingPruneGuardSuccessAndNewerWriter(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	limits := postingPruneGuardLimits()
	limits.MaxScannedRows = 1
	first, anchor, err := f.prune(context.Background(), common.Hash{}, nil, limits)
	if err != nil || first.RowsDeleted != 1 || anchor != f.blocks[2].Hash() || first.Complete {
		t.Fatalf("first chunk=%+v anchor=%x err=%v", first, anchor, err)
	}
	// The async writer need not take chainmu: its strictly newer singleton uses
	// a different immutable key even for the same account digest.
	f.db.beforeWrite = func() error { return putPostingPruneGuardRow(f.db.KeyValueStore, 6) }
	second, nextAnchor, err := f.prune(context.Background(), anchor, first.NextCursor, postingPruneGuardLimits())
	if err != nil || second.RowsDeleted != 1 || !second.Complete || nextAnchor != anchor {
		t.Fatalf("second chunk=%+v anchor=%x err=%v", second, nextAnchor, err)
	}
	if rows := postingPruneGuardRows(t, f.db); len(rows) != 2 {
		t.Fatalf("remaining postings=%d, want both newer rows", len(rows))
	}
}

func TestStateChangePostingPruneGuardDefersWithoutMutation(t *testing.T) {
	for _, name := range []string{"index-lock", "closed", "head", "solidified", "missing-finish", "missing-index", "finish-behind-proof", "index-behind-H"} {
		t.Run(name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			switch name {
			case "index-lock":
				f.bc.stateHistoryIndexMu.Lock()
				defer f.bc.stateHistoryIndexMu.Unlock()
			case "closed":
				f.bc.closed.Store(true)
				defer f.bc.closed.Store(false)
			case "head":
				f.bc.currentBlock.Store(f.blocks[3])
			case "solidified":
				dp := f.bc.cachedDynProps()
				dp.SetLatestSolidifiedBlockNum(1)
				f.bc.storeDynPropsCache(dp)
			case "missing-finish", "missing-index":
				stage := rawdb.StageFinish
				if name == "missing-index" {
					stage = rawdb.StageStateHistoryIndex
				}
				if err := rawdb.DeleteStageProgress(f.db, stage); err != nil {
					t.Fatal(err)
				}
			case "finish-behind-proof", "index-behind-H":
				stage, height := rawdb.StageFinish, uint64(3)
				if name == "index-behind-H" {
					stage, height = rawdb.StageStateHistoryIndex, 1
				}
				if err := rawdb.WriteStageProgressWithHash(f.db, stage, height, f.blocks[height].Hash()); err != nil {
					t.Fatal(err)
				}
			}
			cursor := postingPruneGuardRows(t, f.db)[0]
			result, anchor, err := f.prune(context.Background(), f.blocks[2].Hash(), cursor, postingPruneGuardLimits())
			if !errors.Is(err, ErrStateChangePostingPruneDeferred) || result.RowsDeleted != 0 || result.RowsScanned != 0 || result.Complete || !bytes.Equal(result.NextCursor, cursor) || anchor != f.blocks[2].Hash() {
				t.Fatalf("deferred chunk=%+v anchor=%x err=%v", result, anchor, err)
			}
			if len(postingPruneGuardRows(t, f.db)) != 3 {
				t.Fatal("deferred chunk mutated postings")
			}
		})
	}
}

func TestStateChangePostingPruneGuardRejectsProofAndStageErrors(t *testing.T) {
	for _, name := range []string{"proof-replaced", "anchor-replaced", "finish-hash", "index-hash", "unbound-finish", "unbound-index", "read-error", "canceled"} {
		t.Run(name, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			ctx := context.Background()
			anchor := common.Hash{}
			var want error
			switch name {
			case "proof-replaced":
				replacement := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{Number: 4, Timestamp: 99}}})
				if err := rawdb.WriteBlock(f.db, replacement); err != nil {
					t.Fatal(err)
				}
				want = ErrStateChangePostingPruneBoundaryChanged
			case "anchor-replaced":
				anchor, want = common.Hash{0xee}, ErrStateChangePostingPruneBoundaryChanged
			case "finish-hash", "index-hash", "unbound-finish", "unbound-index":
				stage := rawdb.StageFinish
				if name == "index-hash" || name == "unbound-index" {
					stage = rawdb.StageStateHistoryIndex
				}
				var err error
				if name == "unbound-finish" || name == "unbound-index" {
					err = rawdb.WriteStageProgress(f.db, stage, 6)
				} else {
					err = rawdb.WriteStageProgressWithHash(f.db, stage, 6, common.Hash{0xee})
				}
				if err != nil {
					t.Fatal(err)
				}
			case "read-error":
				want = errors.New("injected read error")
				f.db.readErr = want
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				want = context.Canceled
			}
			result, returnedAnchor, err := f.prune(ctx, anchor, nil, postingPruneGuardLimits())
			if err == nil || want != nil && !errors.Is(err, want) || errors.Is(err, ErrStateChangePostingPruneDeferred) || result.RowsScanned != 0 || returnedAnchor != anchor {
				t.Fatalf("rejected chunk=%+v anchor=%x err=%v want=%v", result, returnedAnchor, err, want)
			}
			f.db.readErr = nil
			if len(postingPruneGuardRows(t, f.db)) != 3 {
				t.Fatal("rejected proof mutated postings")
			}
		})
	}
}

func TestStateChangePostingPruneGuardHoldsLocksThroughWriteAndClose(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.db.beforeWrite = func() error {
		if f.bc.chainmu.TryLock() {
			f.bc.chainmu.Unlock()
			return errors.New("chain lock released before batch write")
		}
		if f.bc.stateHistoryIndexMu.TryLock() {
			f.bc.stateHistoryIndexMu.Unlock()
			return errors.New("index lock released before batch write")
		}
		once.Do(func() { close(entered); <-release })
		return nil
	}
	pruned := make(chan error, 1)
	go func() {
		_, _, err := f.prune(context.Background(), common.Hash{}, nil, postingPruneGuardLimits())
		pruned <- err
	}()
	select {
	case <-entered:
	case err := <-pruned:
		t.Fatalf("prune returned before barrier: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("prune did not reach batch write")
	}
	_, _, err := f.prune(context.Background(), common.Hash{}, nil, postingPruneGuardLimits())
	if !errors.Is(err, ErrStateChangePostingPruneDeferred) {
		close(release)
		t.Fatalf("concurrent chunk err=%v", err)
	}
	closed := make(chan error, 1)
	go func() { closed <- f.bc.Close() }()
	// Close must acquire the same outer lock; the active write's direct lock
	// assertions above establish exclusion without a timing-based sleep.
	close(release)
	for name, ch := range map[string]<-chan error{"prune": pruned, "close": closed} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not finish", name)
		}
	}
}

func TestStateChangePostingPruneGuardBatchFailureAndRewind(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	limits := postingPruneGuardLimits()
	limits.MaxScannedRows = 1
	first, anchor, err := f.prune(context.Background(), common.Hash{}, nil, limits)
	if err != nil {
		t.Fatal(err)
	}
	fail := errors.New("injected batch error")
	f.db.beforeWrite = func() error { return fail }
	failed, failedAnchor, err := f.prune(context.Background(), anchor, first.NextCursor, limits)
	if !errors.Is(err, fail) || failed.RowsDeleted != 0 || !bytes.Equal(failed.NextCursor, first.NextCursor) || failedAnchor != anchor {
		t.Fatalf("failed chunk=%+v anchor=%x err=%v", failed, failedAnchor, err)
	}
	f.db.beforeWrite = nil
	f.bc.chainmu.Lock()
	err = f.bc.rewindStateHistoryIndexStageLocked(1, f.blocks[1].Hash())
	f.bc.chainmu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = f.prune(context.Background(), anchor, first.NextCursor, limits)
	if !errors.Is(err, ErrStateChangePostingPruneDeferred) || len(postingPruneGuardRows(t, f.db)) != 2 {
		t.Fatalf("rewound stage allowed prune: %v", err)
	}
	if err := rawdb.WriteStageProgressWithHash(f.db, rawdb.StageStateHistoryIndex, 6, f.blocks[6].Hash()); err != nil {
		t.Fatal(err)
	}
	retried, _, err := f.prune(context.Background(), anchor, first.NextCursor, limits)
	if err != nil || retried.RowsDeleted != 1 {
		t.Fatalf("retry chunk=%+v err=%v", retried, err)
	}
}

func TestStateChangePostingPruneGuardInvalidProof(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	cursor := postingPruneGuardRows(t, f.db)[0]
	if result, _, err := f.prune(context.Background(), common.Hash{}, cursor, postingPruneGuardLimits()); err == nil || result.RowsScanned != 0 || !bytes.Equal(result.NextCursor, cursor) {
		t.Fatalf("unanchored resume chunk=%+v err=%v", result, err)
	}
	for _, proof := range []struct {
		h, head uint64
		hash    common.Hash
	}{{0, 4, f.blocks[4].Hash()}, {3, 2, f.blocks[2].Hash()}, {2, 4, common.Hash{}}} {
		t.Run(fmt.Sprintf("%d-%d-%x", proof.h, proof.head, proof.hash), func(t *testing.T) {
			result, _, err := f.bc.PruneStateChangePostingChunk(context.Background(), proof.h, proof.head, proof.hash, common.Hash{}, nil, postingPruneGuardLimits())
			if err == nil || result.RowsScanned != 0 || errors.Is(err, ErrStateChangePostingPruneDeferred) {
				t.Fatalf("invalid proof chunk=%+v err=%v", result, err)
			}
		})
	}
}

type postingPruneGuardCallResult struct {
	chunk  rawdb.StateChangePostingPruneChunkResult
	anchor common.Hash
	err    error
	timing StateChangePostingPruneTimings
}

func TestStateChangePostingPruneGuardAdmissionAfterQueuedLock(t *testing.T) {
	for _, mode := range []string{"success", "gate-lost", "pressure-changed", "canceled"} {
		t.Run(mode, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			gate := maintenance.NewHeavyWorkGate()
			if !gate.CanTryAcquire() {
				t.Fatal("initial gate hint rejected")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var calls atomic.Int32
			var pressureReady atomic.Bool
			pressureReady.Store(true)
			admit := func() (func(), bool) {
				calls.Add(1)
				if f.bc.chainmu.TryLock() {
					f.bc.chainmu.Unlock()
					t.Error("admission ran without chain lock")
				}
				if f.bc.stateHistoryIndexMu.TryLock() {
					f.bc.stateHistoryIndexMu.Unlock()
					t.Error("admission ran without index lock")
				}
				if !pressureReady.Load() {
					return nil, false
				}
				return gate.TryAcquire()
			}
			writes := 0
			f.db.beforeWrite = func() error {
				writes++
				if gate.CanTryAcquire() {
					t.Error("lease ended before batch write")
				}
				return nil
			}
			done := make(chan postingPruneGuardCallResult, 1)
			f.bc.chainmu.Lock()
			unlocked, joined := false, false
			var otherRelease func()
			defer func() {
				cancel()
				if !unlocked {
					f.bc.chainmu.Unlock()
				}
				if otherRelease != nil {
					otherRelease()
				}
				if !joined {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("admission waiter leaked")
					}
				}
			}()
			awaitPostingPruneGuardWaiter(t, f, done, func() {
				go func() {
					chunk, anchor, timing, err := f.bc.PruneStateChangePostingChunkWithAdmission(ctx, 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, postingPruneGuardLimits(), admit)
					done <- postingPruneGuardCallResult{chunk: chunk, anchor: anchor, err: err, timing: timing}
				}()
			})
			if calls.Load() != 0 {
				t.Fatal("admission acquired a lease before the chain handoff")
			}
			var ok bool
			otherRelease, ok = gate.TryAcquire()
			if !ok {
				t.Fatal("queued chain waiter prevented other maintenance admission")
			}
			// The gate owner may itself need chainmu. The posting waiter must not
			// wait for that owner while holding chainmu; it must decline immediately.
			if mode != "gate-lost" {
				otherRelease()
				otherRelease = nil
			}
			if mode == "pressure-changed" {
				pressureReady.Store(false)
			}
			if mode == "canceled" {
				cancel()
			}
			f.bc.chainmu.Unlock()
			unlocked = true
			var out postingPruneGuardCallResult
			select {
			case out = <-done:
				joined = true
			case <-time.After(5 * time.Second):
				t.Fatal("gate owner and chain waiter failed to make progress")
			}
			if out.timing.ChainWait <= 0 || out.timing.ChainHeld <= 0 {
				t.Fatalf("missing lock timing: %+v", out.timing)
			}
			if mode == "success" {
				if out.err != nil || out.chunk.RowsDeleted != 2 || writes != 1 || out.timing.GateHeld <= 0 || out.timing.Proof <= 0 || out.chunk.ScanDuration <= 0 || out.chunk.WriteDuration <= 0 {
					t.Fatalf("successful observed chunk=%+v writes=%d", out, writes)
				}
			} else {
				want := ErrStateChangePostingPruneDeferred
				if mode == "canceled" {
					want = context.Canceled
					if calls.Load() != 0 {
						t.Fatal("canceled waiter performed admission")
					}
				}
				if !errors.Is(out.err, want) || out.chunk.RowsScanned != 0 || out.chunk.RowsDeleted != 0 || writes != 0 || out.timing.Proof != 0 || out.timing.GateHeld != 0 || out.chunk.ScanDuration != 0 || out.chunk.WriteDuration != 0 || len(postingPruneGuardRows(t, f.db)) != 3 {
					t.Fatalf("rejected observed chunk=%+v writes=%d", out, writes)
				}
			}
			if otherRelease != nil {
				otherRelease()
				otherRelease = nil
			}
			if !gate.CanTryAcquire() || !f.bc.stateHistoryIndexMu.TryLock() {
				t.Fatal("admission leaked gate or index lock")
			}
			f.bc.stateHistoryIndexMu.Unlock()
			if err := f.bc.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestStateChangePostingLiveFilterRaceSafetyPreSweepAndMidSweep(t *testing.T) {
	bc, _, history := newDirectHistoryIntegrationChain(t, false, false)
	blocks := directIntegrationBlocks(t, bc.CurrentBlock(), 4, 0, 100)
	if err := bc.InsertBlocks(blocks); err != nil {
		t.Fatal(err)
	}
	bc.WaitForFlushSettled()
	if err := bc.EnsureStateHistoryIndexStage(); err != nil {
		t.Fatal(err)
	}
	proofBlock := blocks[len(blocks)-1]
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageFinish, proofBlock.Number(), proofBlock.Hash()); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, proofBlock.Number(), proofBlock.Hash()); err != nil {
		t.Fatal(err)
	}
	dp := bc.cachedDynProps()
	dp.SetLatestSolidifiedBlockNum(int64(proofBlock.Number()))
	bc.storeDynPropsCache(dp)

	// Helper to find a ContractStorage key whose posting key falls in a desired
	// hash byte range so mid-sweep writes are guaranteed strictly behind cursor.
	makeChange := func(label string, blockNum uint64, ownerByte byte, suffix []byte) *rawdb.StateDomainChange {
		return &rawdb.StateDomainChange{
			BlockNum:   blockNum,
			FlatDomain: rawdb.StateFlatDomainKVLatest,
			Owner:      common.Address{0x41, ownerByte},
			Domain:     kvdomains.ContractStorage,
			Key:        append([]byte(label+"-"), suffix...),
		}
	}
	findKeyInHashRange := func(label string, blockNum uint64, ownerByte byte, minFirst, maxFirst byte) (*rawdb.StateDomainChange, []byte) {
		tmp := ethrawdb.NewMemoryDatabase()
		defer tmp.Close()
		for i := 0; i < 4096; i++ {
			ch := makeChange(label, blockNum, ownerByte, []byte{byte(i >> 8), byte(i)})
			if err := rawdb.WriteStateDomainChangePostingIndex(tmp, ch); err != nil {
				t.Fatal(err)
			}
			var (
				postingKey  []byte
				postingHash [32]byte
			)
			if err := rawdb.ScanStateChangePostingFrames(context.Background(), tmp, func(row rawdb.StateChangePostingFrameCursor) error {
				postingKey = bytes.Clone(row.Key)
				postingHash = row.Hash
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			firstHashByte := postingHash[0]
			if err := tmp.Delete(postingKey); err != nil {
				t.Fatal(err)
			}
			if firstHashByte >= minFirst && firstHashByte <= maxFirst {
				return ch, postingKey
			}
		}
		t.Fatalf("failed to find key %q in hash range [%#x, %#x]", label, minFirst, maxFirst)
		return nil, nil
	}

	orphanCh, _ := findKeyInHashRange("orphan", 1, 0x81, 0x00, 0x3f)
	midDurableStale, midDurableStaleKey := findKeyInHashRange("mid-durable", 1, 0x82, 0x00, 0x3f)
	midOverlayStale, midOverlayStaleKey := findKeyInHashRange("mid-overlay", 1, 0x83, 0x00, 0x3f)
	preOverlayFlushedCh, preOverlayFlushedKey := findKeyInHashRange("pre-overlay-flushed", 5, 0x84, 0x00, 0x3f)
	preOverlayKeptCh, preOverlayKeptKey := findKeyInHashRange("pre-overlay-kept", 5, 0x85, 0x00, 0x3f)
	liveDurableCh, _ := findKeyInHashRange("live-durable", 5, 0x86, 0xc0, 0xff)
	midDirCh, _ := findKeyInHashRange("mid-dir-live", 6, 0x87, 0x00, 0xff)

	// 1. Seed durable rows BEFORE the sweep/filter exists.
	for _, ch := range []*rawdb.StateDomainChange{orphanCh, midDurableStale, midOverlayStale, liveDurableCh} {
		if err := rawdb.WriteStateDomainChangePostingIndex(bc.db, ch); err != nil {
			t.Fatal(err)
		}
	}
	// Seed pre-sweep overlay keys BEFORE registering LiveFilter:
	// put their directory rows durably in history, delete their durable postings
	// so ZERO durable postings exist for them, and put their ONLY live postings
	// inside committed bc.buffer layers!
	preOverlayHashes := map[[32]byte]struct{}{}
	v4Prefix, _ := rawdb.StateHistoryPostingV4KeyspaceBounds()
	for _, k := range [][]byte{preOverlayFlushedKey, preOverlayKeptKey} {
		var h [32]byte
		if bytes.HasPrefix(k, v4Prefix) {
			copy(h[:], k[len(v4Prefix)+8:len(v4Prefix)+8+32])
		} else {
			copy(h[:], k[len("state-change-posting-v3-"):len("state-change-posting-v3-")+32])
		}
		preOverlayHashes[h] = struct{}{}
	}
	for _, ch := range []*rawdb.StateDomainChange{preOverlayFlushedCh, preOverlayKeptCh} {
		staleCopy := *ch
		staleCopy.BlockNum = 1
		if err := rawdb.WriteStateDomainChangePostingIndex(bc.db, &staleCopy); err != nil {
			t.Fatal(err)
		}
	}
	if err := rawdb.ScanStateChangePostingFrames(context.Background(), history, func(row rawdb.StateChangePostingFrameCursor) error {
		if _, match := preOverlayHashes[row.Hash]; match {
			return history.Delete(row.Key)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	// Write preOverlayFlushedCh into committed layer N+1 and preOverlayKeptCh into layer N+2 BEFORE filter activation.
	flushHeight := proofBlock.Number() + 1
	bc.buffer.BeginBlock(common.Hash{0xb1}, flushHeight)
	if err := rawdb.WriteStateDomainChangePostingIndex(bc.buffer, preOverlayFlushedCh); err != nil {
		t.Fatal(err)
	}
	bc.buffer.CommitBlock()

	keepHeight := proofBlock.Number() + 2
	bc.buffer.BeginBlock(common.Hash{0xb2}, keepHeight)
	if err := rawdb.WriteStateDomainChangePostingIndex(bc.buffer, preOverlayKeptCh); err != nil {
		t.Fatal(err)
	}
	bc.buffer.CommitBlock()

	// 2. Start sweep: allocate and register LiveFilter (like PostingPruneWorker).
	liveFilter := rawdb.NewStateChangeLivePostingFilter(64 << 10)
	unreg := rawdb.RegisterLivePostingFilter(liveFilter)
	defer unreg()

	gate := maintenance.NewHeavyWorkGate()
	admit := StateChangePostingPruneAdmission(gate.TryAcquire)
	limits := postingPruneGuardLimits()
	limits.MaxScannedRows = 1
	limits.LiveFilter = liveFilter

	// 3. Sweep postings 1 row at a time. Once cursor passes midDurableStale,
	//    midOverlayStale, AND preOverlayFlushedKey (still strictly mid-sweep
	//    before liveDurableCh in [0xc0,0xff]):
	//    - Flush layer flushHeight from bc.buffer -> bc.db (dropping it from bc.buffer behind cursor!).
	//    - Write NEW live postings for midDurableStale (to durable bc.db) and midOverlayStale (to bc.buffer).
	var anchor common.Hash
	var cursor []byte
	injectedMidSweep := false
	for step := 0; step < 128; step++ {
		res, nextAnchor, _, err := bc.PruneStateChangePostingChunkWithAdmission(
			context.Background(), 2, proofBlock.Number(), proofBlock.Hash(), anchor, cursor, limits, admit,
		)
		if err != nil {
			t.Fatalf("posting step %d err=%v", step, err)
		}
		anchor = nextAnchor
		cursor = bytes.Clone(res.NextCursor)
		if !injectedMidSweep && !res.Complete &&
			bytes.Compare(cursor, midDurableStaleKey) > 0 &&
			bytes.Compare(cursor, midOverlayStaleKey) > 0 &&
			bytes.Compare(cursor, preOverlayFlushedKey) > 0 {
			// Move pre-sweep overlay layer to durable DB and drop from bc.buffer behind cursor!
			if err := bc.buffer.FlushUpTo(flushHeight, bc.db); err != nil {
				t.Fatalf("FlushUpTo(%d): %v", flushHeight, err)
			}
			// Write new durable posting strictly behind the posting cursor.
			midDurableLive := *midDurableStale
			midDurableLive.BlockNum = 6
			if err := rawdb.WriteStateDomainChangePostingIndex(bc.db, &midDurableLive); err != nil {
				t.Fatalf("mid-sweep durable write: %v", err)
			}
			// Write new overlay posting strictly behind the posting cursor.
			midOverlayLive := *midOverlayStale
			midOverlayLive.BlockNum = 6
			bc.buffer.BeginBlock(common.Hash{0xb3}, keepHeight+1)
			if err := rawdb.WriteStateDomainChangePostingIndex(bc.buffer, &midOverlayLive); err != nil {
				t.Fatalf("mid-sweep overlay write: %v", err)
			}
			bc.buffer.CommitBlock()
			injectedMidSweep = true
		}
		if res.Complete {
			break
		}
	}
	if !injectedMidSweep {
		t.Fatal("test setup did not trigger mid-sweep injection behind posting cursor")
	}

	// 4. Directory sweep using LiveFilter (zero SeekPrefix). Also inject a new
	//    posting mid-directory-phase to verify live filter stays active through directoryPhase.
	cursor = nil
	injectedMidDir := false
	for step := 0; step < 128; step++ {
		res, nextAnchor, _, err := bc.PruneStateChangeDirectoryChunkWithAdmission(
			context.Background(), 2, proofBlock.Number(), proofBlock.Hash(), anchor, cursor, limits, admit,
		)
		if err != nil {
			t.Fatalf("directory step %d err=%v", step, err)
		}
		anchor = nextAnchor
		cursor = bytes.Clone(res.NextCursor)
		if !injectedMidDir && !res.Complete {
			if err := rawdb.WriteStateDomainChangePostingIndex(bc.db, midDirCh); err != nil {
				t.Fatalf("mid-directory write: %v", err)
			}
			injectedMidDir = true
		}
		if res.Complete {
			break
		}
	}

	// 5. Verify exact directory survival: orphan deleted, ALL 6 protected keys retained!
	presentLabels := make(map[string]bool)
	if err := rawdb.ScanStateChangeKeyDirectory(context.Background(), history, func(row rawdb.StateChangeDirectoryCursor) error {
		for _, label := range []string{
			"orphan-", "mid-durable-", "mid-overlay-",
			"pre-overlay-flushed-", "pre-overlay-kept-",
			"live-durable-", "mid-dir-live-",
		} {
			if bytes.Contains(row.Key, []byte(label)) {
				presentLabels[label] = true
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if presentLabels["orphan-"] {
		t.Fatal("orphan directory row was not deleted")
	}
	for _, want := range []string{
		"mid-durable-", "mid-overlay-",
		"pre-overlay-flushed-", "pre-overlay-kept-",
		"live-durable-", "mid-dir-live-",
	} {
		if !presentLabels[want] {
			t.Fatalf("protected directory row %q was falsely deleted", want)
		}
	}
}

func TestCompactStateHistoryPostingSliceKeyspaceGuardAndNoChainMu(t *testing.T) {
	bc, _, history := newDirectHistoryIntegrationChain(t, false, false)

	// Reject out-of-keyspace ranges.
	changeStart, changeLimit := rawdb.StateHistoryKeyspaceBounds()
	if _, err := bc.CompactStateHistoryPostingSlice(context.Background(), changeStart, changeLimit); err == nil {
		t.Fatal("accepted changeset range for posting slice compaction")
	}
	if _, err := bc.CompactStateHistoryPostingSlice(context.Background(), nil, nil); err == nil {
		t.Fatal("accepted nil range for posting slice compaction")
	}

	// Canceled context fails promptly.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	slices := rawdb.StateHistoryPostingCompactSlices()
	if _, err := bc.CompactStateHistoryPostingSlice(canceledCtx, slices[0].Start, slices[0].End); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled compact err=%v, want context.Canceled", err)
	}

	// Seed a directory-only key and flush history SSTs so the directory slice is
	// non-empty while trailing posting-v3/v4 slices lie past Largest.UserKey and
	// real Pebble EstimateDiskUsage returns 0 for them.
	_, _, dirStart, dirLimit := rawdb.StateHistoryPostingKeyspaceBounds()
	dirKey := append(bytes.Clone(dirStart), []byte("compact-slice-dir-key")...)
	if err := bc.db.Put(dirKey, []byte{1}); err != nil {
		t.Fatal(err)
	}
	if err := history.Compact(dirStart, dirLimit); err != nil {
		t.Fatal(err)
	}

	// Hold bc.chainmu while running CompactStateHistoryPostingSlice to prove it
	// never acquires chainmu and cannot block live block import.
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()

	var compactedCount, emptyCount int
	for _, s := range slices {
		compacted, err := bc.CompactStateHistoryPostingSlice(context.Background(), s.Start, s.End)
		if err != nil {
			t.Fatalf("CompactStateHistoryPostingSlice(%s): %v", s.Name, err)
		}
		if compacted {
			compactedCount++
		} else {
			emptyCount++
		}
	}
	if compactedCount == 0 || emptyCount == 0 {
		t.Fatalf("expected both compacted and empty slices, got compacted=%d empty=%d", compactedCount, emptyCount)
	}

	t.Run("DeterministicEstimatorBranches", func(t *testing.T) {
		target := slices[0]
		compacted, err := bc.compactStateHistoryPostingSliceWithEstimator(
			context.Background(),
			target.Start,
			target.End,
			func(_, _ []byte) (uint64, error) { return 0, nil },
		)
		if err != nil || compacted {
			t.Fatalf("zero estimate = (%v, %v), want (false, nil)", compacted, err)
		}
		compacted, err = bc.compactStateHistoryPostingSliceWithEstimator(
			context.Background(),
			target.Start,
			target.End,
			func(_, _ []byte) (uint64, error) { return 4096, nil },
		)
		if err != nil || !compacted {
			t.Fatalf("non-zero estimate = (%v, %v), want (true, nil)", compacted, err)
		}
		compacted, err = bc.compactStateHistoryPostingSliceWithEstimator(
			context.Background(),
			target.Start,
			target.End,
			func(_, _ []byte) (uint64, error) { return 0, errors.New("estimate unavailable") },
		)
		if err != nil || !compacted {
			t.Fatalf("error estimate fallback = (%v, %v), want (true, nil)", compacted, err)
		}
	})
}

func TestStateChangeDirectoryPruneDirectHistoryPebbleSafety(t *testing.T) {
	// MemoryDB lacks pinned blockbuffer snapshots -> must return ErrStateChangeDirectoryPruneUnsupported without mutation.
	f := newPostingPruneGuardFixture(t)
	gate := maintenance.NewHeavyWorkGate()
	admit := StateChangePostingPruneAdmission(gate.TryAcquire)
	_, _, _, err := f.bc.PruneStateChangeDirectoryChunkWithAdmission(context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, postingPruneGuardLimits(), admit)
	if !errors.Is(err, ErrStateChangeDirectoryPruneUnsupported) || !gate.CanTryAcquire() {
		t.Fatalf("memorydb directory prune err=%v gate=%v", err, gate.CanTryAcquire())
	}

	// Real dual-Pebble DirectHistoryStore + blockbuffer.
	bc, _, history := newDirectHistoryIntegrationChain(t, false, false)
	blocks := directIntegrationBlocks(t, bc.CurrentBlock(), 4, 0, 100)
	if err := bc.InsertBlocks(blocks); err != nil {
		t.Fatal(err)
	}
	bc.WaitForFlushSettled()
	if err := bc.EnsureStateHistoryIndexStage(); err != nil {
		t.Fatal(err)
	}
	proofBlock := blocks[len(blocks)-1]
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageFinish, proofBlock.Number(), proofBlock.Hash()); err != nil {
		t.Fatal(err)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, proofBlock.Number(), proofBlock.Hash()); err != nil {
		t.Fatal(err)
	}
	dp := bc.cachedDynProps()
	dp.SetLatestSolidifiedBlockNum(int64(proofBlock.Number()))
	bc.storeDynPropsCache(dp)

	// 1. Seed one orphan directory row (no posting anywhere), one durable
	//    directory row (with posting in history Pebble), and one overlay-only
	//    directory row (directory row in history Pebble, posting ONLY in live
	//    unflushed blockbuffer overlay).
	orphanChange := &rawdb.StateDomainChange{
		BlockNum: 1, FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner: common.Address{0x41, 0x99}, Domain: kvdomains.ContractStorage, Key: []byte("orphan-dir"),
	}
	durableChange := &rawdb.StateDomainChange{
		BlockNum: 2, FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner: common.Address{0x41, 0x98}, Domain: kvdomains.ContractStorage, Key: []byte("durable-dir"),
	}
	overlayChange := &rawdb.StateDomainChange{
		BlockNum: 3, FlatDomain: rawdb.StateFlatDomainKVLatest,
		Owner: common.Address{0x41, 0x97}, Domain: kvdomains.ContractStorage, Key: []byte("overlay-dir"),
	}
	for _, ch := range []*rawdb.StateDomainChange{orphanChange, durableChange, overlayChange} {
		if err := rawdb.WriteStateDomainChangePostingIndex(bc.db, ch); err != nil {
			t.Fatal(err)
		}
	}
	var dirKeys [][]byte
	if err := rawdb.ScanStateChangeKeyDirectory(context.Background(), history, func(row rawdb.StateChangeDirectoryCursor) error {
		if bytes.Contains(row.Key, []byte("orphan-dir")) || bytes.Contains(row.Key, []byte("durable-dir")) || bytes.Contains(row.Key, []byte("overlay-dir")) {
			dirKeys = append(dirKeys, bytes.Clone(row.Key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(dirKeys) != 3 {
		t.Fatalf("expected 3 seeded directory keys, got %d", len(dirKeys))
	}
	var orphanDirKey, durableDirKey, overlayDirKey []byte
	for _, k := range dirKeys {
		switch {
		case bytes.Contains(k, []byte("orphan-dir")):
			orphanDirKey = k
		case bytes.Contains(k, []byte("durable-dir")):
			durableDirKey = k
		case bytes.Contains(k, []byte("overlay-dir")):
			overlayDirKey = k
		}
	}
	// Resolve exact posting hashes for orphanChange and overlayChange so we
	// remove only their durable postings without touching real chain state
	// postings flushed from blocks 1..4.
	targetHashes := make(map[[32]byte]struct{}, 2)
	for _, ch := range []*rawdb.StateDomainChange{orphanChange, overlayChange} {
		tmp := ethrawdb.NewMemoryDatabase()
		if err := rawdb.WriteStateDomainChangePostingIndex(tmp, ch); err != nil {
			tmp.Close()
			t.Fatal(err)
		}
		if err := rawdb.ScanStateChangePostingFrames(context.Background(), tmp, func(row rawdb.StateChangePostingFrameCursor) error {
			targetHashes[row.Hash] = struct{}{}
			return nil
		}); err != nil {
			tmp.Close()
			t.Fatal(err)
		}
		tmp.Close()
	}
	if len(targetHashes) != 2 {
		t.Fatalf("expected 2 target posting hashes, got %d", len(targetHashes))
	}
	if err := rawdb.ScanStateChangePostingFrames(context.Background(), history, func(row rawdb.StateChangePostingFrameCursor) error {
		if _, match := targetHashes[row.Hash]; match {
			return history.Delete(row.Key)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	bc.buffer.BeginBlock(common.Hash{0xaa}, proofBlock.Number()+1)
	if err := rawdb.WriteStateDomainChangePostingIndex(bc.buffer, overlayChange); err != nil {
		t.Fatal(err)
	}
	bc.buffer.CommitBlock()

	var anchor common.Hash
	var cursor []byte
	var totalDeleted uint64
	for step := 0; step < 32; step++ {
		res, nextAnchor, timing, dirErr := bc.PruneStateChangeDirectoryChunkWithAdmission(
			context.Background(), 2, proofBlock.Number(), proofBlock.Hash(), anchor, cursor, postingPruneGuardLimits(), admit,
		)
		if dirErr != nil {
			t.Fatalf("step %d directory prune err=%v", step, dirErr)
		}
		if timing.ChainHeld <= 0 || timing.GateHeld <= 0 {
			t.Fatalf("step %d missing timings: %+v", step, timing)
		}
		anchor = nextAnchor
		cursor = res.NextCursor
		totalDeleted += res.RowsDeleted
		if res.Complete {
			break
		}
	}
	if totalDeleted != 1 {
		t.Fatalf("directory deleted rows = %d, want 1", totalDeleted)
	}
	if exists, err := bc.db.Has(orphanDirKey); err != nil || exists {
		t.Fatalf("orphan directory row still exists=%v err=%v", exists, err)
	}
	if exists, err := bc.db.Has(durableDirKey); err != nil || !exists {
		t.Fatalf("durable protected directory row missing exists=%v err=%v", exists, err)
	}
	if exists, err := bc.db.Has(overlayDirKey); err != nil || !exists {
		t.Fatalf("overlay protected directory row missing exists=%v err=%v", exists, err)
	}
}

func TestStateChangePostingPruneGuardObservedFailureReleasesLease(t *testing.T) {
	for _, mode := range []string{"proof-read", "write", "missing-admission", "missing-lease"} {
		t.Run(mode, func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			gate := maintenance.NewHeavyWorkGate()
			boom := errors.New("injected observed failure")
			admit := StateChangePostingPruneAdmission(gate.TryAcquire)
			switch mode {
			case "proof-read":
				f.db.readErr = boom
			case "write":
				f.db.beforeWrite = func() error {
					// Exercise a measurable failed write phase even on clocks
					// whose resolution exceeds this in-memory error callback.
					time.Sleep(100 * time.Microsecond)
					return boom
				}
			case "missing-admission":
				admit = nil
			case "missing-lease":
				admit = func() (func(), bool) { return nil, true }
			}
			out, _, timing, err := f.bc.PruneStateChangePostingChunkWithAdmission(context.Background(), 2, 4, f.blocks[4].Hash(), common.Hash{}, nil, postingPruneGuardLimits(), admit)
			if err == nil || out.RowsDeleted != 0 || len(out.NextCursor) != 0 || !gate.CanTryAcquire() {
				t.Fatalf("failure leaked progress/lease: out=%+v timing=%+v err=%v", out, timing, err)
			}
			if mode == "proof-read" && (!errors.Is(err, boom) || timing.Proof <= 0 || timing.GateHeld <= 0 || out.ScanDuration != 0 || out.WriteDuration != 0) {
				t.Fatalf("proof failure timing=%+v chunk=%+v err=%v", timing, out, err)
			}
			if mode == "write" && (!errors.Is(err, boom) || out.ScanDuration <= 0 || out.WriteDuration <= 0 || timing.GateHeld <= 0) {
				t.Fatalf("write failure timing=%+v chunk=%+v err=%v", timing, out, err)
			}
		})
	}
}

// The caller holds chainmu. Ownership of the outer mutex establishes that the
// worker passed the initial context check and is now entering/waiting for the
// chain lock. The probe itself can briefly make the outer TryLock fail; retry
// only that completed admission instead of depending on a scheduling sleep.
func awaitPostingPruneGuardWaiter(t *testing.T, f postingPruneGuardFixture, done chan postingPruneGuardCallResult, start func()) {
	t.Helper()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	start()
	for {
		if !f.bc.stateHistoryIndexMu.TryLock() {
			return
		}
		f.bc.stateHistoryIndexMu.Unlock()
		select {
		case out := <-done:
			if !errors.Is(out.err, ErrStateChangePostingPruneDeferred) {
				done <- out // Preserve the result for the caller's cleanup.
				t.Fatalf("call returned before acquiring the held chain lock: %v", out.err)
			}
			start()
		case <-deadline.C:
			t.Fatal("prune did not reach the held chain lock")
		default:
			runtime.Gosched()
		}
	}
}

func TestStateChangePostingPruneGuardQueuedHandoffAndCancellation(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", canceled), func(t *testing.T) {
			f := newPostingPruneGuardFixture(t)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			writes := 0
			f.db.beforeWrite = func() error { writes++; return nil }
			done := make(chan postingPruneGuardCallResult, 1)
			f.bc.chainmu.Lock()
			released, joined := false, false
			defer func() {
				cancel()
				if !released {
					f.bc.chainmu.Unlock()
				}
				if !joined {
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						t.Error("queued prune did not exit during cleanup")
					}
				}
			}()
			awaitPostingPruneGuardWaiter(t, f, done, func() {
				go func() {
					chunk, anchor, err := f.prune(ctx, common.Hash{}, nil, postingPruneGuardLimits())
					done <- postingPruneGuardCallResult{chunk: chunk, anchor: anchor, err: err}
				}()
			})
			if canceled {
				cancel()
			}
			// The existing holder finishes. The admitted waiter must take this
			// boundary instead of returning the former immediate chain deferral.
			f.bc.chainmu.Unlock()
			released = true
			var out postingPruneGuardCallResult
			select {
			case out = <-done:
				joined = true
			case <-time.After(5 * time.Second):
				t.Fatal("queued prune did not finish after the holder released")
			}
			if canceled {
				if !errors.Is(out.err, context.Canceled) || out.chunk.RowsScanned != 0 || out.chunk.RowsDeleted != 0 || out.chunk.Complete || out.anchor != (common.Hash{}) || writes != 0 || len(postingPruneGuardRows(t, f.db)) != 3 {
					t.Fatalf("canceled waiter=%+v writes=%d", out, writes)
				}
			} else if out.err != nil || out.chunk.RowsDeleted != 2 || !out.chunk.Complete || out.anchor != f.blocks[2].Hash() || writes != 1 || len(postingPruneGuardRows(t, f.db)) != 1 {
				t.Fatalf("queued waiter=%+v writes=%d", out, writes)
			}
			if !f.bc.stateHistoryIndexMu.TryLock() {
				t.Fatal("queued call leaked the index lock")
			}
			f.bc.stateHistoryIndexMu.Unlock()
			if !f.bc.chainmu.TryLock() {
				t.Fatal("queued call leaked the chain lock")
			}
			f.bc.chainmu.Unlock()
			closed := make(chan error, 1)
			go func() { closed <- f.bc.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not finish after the queued call")
			}
		})
	}
}

func TestBlockChainPruneStateChangePostingV4EpochsWithAdmission(t *testing.T) {
	f := newPostingPruneGuardFixture(t)
	// Seed canonical blocks at high epoch heights (epoch 1 = 65536..131071, epoch 2 = 131072..).
	// Write epoch-0 (block 100), epoch-1 (block 70000), and epoch-2 (block 150000) v4 postings.
	const (
		prunedThrough = uint64(131071) // expiredEndEpoch = 2 (epochs 0 and 1 wholly expired)
		proofHeight   = uint64(150000)
	)
	writeSynthBlock := func(height uint64) *types.Block {
		b := types.NewBlockFromPB(&corepb.Block{BlockHeader: &corepb.BlockHeader{RawData: &corepb.BlockHeaderRaw{
			Number: int64(height), Timestamp: int64(height * 3000), ParentHash: f.blocks[6].Hash().Bytes(),
		}}})
		if err := rawdb.WriteBlock(f.db.KeyValueStore, b); err != nil {
			t.Fatal(err)
		}
		return b
	}
	_ = writeSynthBlock(prunedThrough)
	proofBlock := writeSynthBlock(proofHeight)
	f.bc.currentBlock.Store(proofBlock)
	dp := f.bc.cachedDynProps()
	dp.SetLatestSolidifiedBlockNum(int64(proofHeight))
	f.bc.storeDynPropsCache(dp)
	for _, stage := range []rawdb.StageID{rawdb.StageFinish, rawdb.StageStateHistoryIndex} {
		if err := rawdb.WriteStageProgressWithHash(f.db.KeyValueStore, stage, proofHeight, proofBlock.Hash()); err != nil {
			t.Fatal(err)
		}
	}
	for _, h := range []uint64{100, 70000, 150000} {
		if err := putPostingPruneGuardRow(f.db.KeyValueStore, h); err != nil {
			t.Fatal(err)
		}
	}

	admit := func() (func(), bool) { return func() {}, true }

	// Wrong proof hash must fail closed with ErrStateChangePostingPruneBoundaryChanged.
	if _, _, err := f.bc.PruneStateChangePostingV4EpochsWithAdmission(
		context.Background(), prunedThrough, proofHeight, common.Hash{0xee}, admit,
	); !errors.Is(err, ErrStateChangePostingPruneBoundaryChanged) {
		t.Fatalf("wrong proof hash err=%v, want ErrStateChangePostingPruneBoundaryChanged", err)
	}

	// Valid proof drops epochs 0 and 1 in O(1) while preserving epoch 2 (150000).
	res, _, err := f.bc.PruneStateChangePostingV4EpochsWithAdmission(
		context.Background(), prunedThrough, proofHeight, proofBlock.Hash(), admit,
	)
	if err != nil {
		t.Fatalf("PruneStateChangePostingV4EpochsWithAdmission: %v", err)
	}
	if res.V4RangeDeletes != 1 || res.V4EpochsDropped != 2 {
		t.Fatalf("got V4RangeDeletes=%d V4EpochsDropped=%d, want 1/2", res.V4RangeDeletes, res.V4EpochsDropped)
	}
	if res.V4DeletedStartEpoch != 0 || res.V4DeletedEndEpoch != 2 {
		t.Fatalf("got deleted epoch range [%d,%d), want [0,2)", res.V4DeletedStartEpoch, res.V4DeletedEndEpoch)
	}
	slices, err := rawdb.StateHistoryPostingV4EpochCompactSlices(res.V4DeletedStartEpoch, res.V4DeletedEndEpoch)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochCompactSlices: %v", err)
	}
	if len(slices) != 2 {
		t.Fatalf("got %d per-epoch slices, want 2", len(slices))
	}
	ep2Start, _, err := rawdb.StateHistoryPostingV4EpochRangeBounds(2, 3)
	if err != nil {
		t.Fatalf("StateHistoryPostingV4EpochRangeBounds(2,3): %v", err)
	}
	for i, s := range slices {
		if bytes.Compare(s.End, ep2Start) > 0 {
			t.Fatalf("slice %d end %x overlaps retained epoch 2 start %x", i, s.End, ep2Start)
		}
		if _, err := f.bc.CompactStateHistoryPostingSlice(context.Background(), s.Start, s.End); err != nil {
			t.Fatalf("CompactStateHistoryPostingSlice(%d): %v", i, err)
		}
	}
	rows := postingPruneGuardRows(t, f.db)
	if len(rows) != 1 {
		t.Fatalf("surviving posting rows = %d, want 1 (block 150000 only)", len(rows))
	}

	// Re-running at the same boundary is a zero-tombstone no-op.
	res2, _, err := f.bc.PruneStateChangePostingV4EpochsWithAdmission(
		context.Background(), prunedThrough, proofHeight, proofBlock.Hash(), admit,
	)
	if err != nil || res2.V4RangeDeletes != 0 || res2.V4EpochsDropped != 0 || res2.V4DeletedStartEpoch != 0 || res2.V4DeletedEndEpoch != 0 {
		t.Fatalf("idempotent re-run = %+v err=%v, want 0/0/0/0/nil", res2, err)
	}
}
