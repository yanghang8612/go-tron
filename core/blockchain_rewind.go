package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/consensus"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/forks"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
	"github.com/tronprotocol/go-tron/core/state"
	"github.com/tronprotocol/go-tron/core/state/domains"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
	"github.com/tronprotocol/go-tron/core/types"
	"github.com/tronprotocol/go-tron/params"
)

const restartSyncReplayBatchSize = 1000

var (
	storedReplayPrefetchBatchesCounter   = metrics.NewRegisteredCounter("core/stored_replay/prefetch_batches", nil)
	storedReplayPrefetchWaitNanosCounter = metrics.NewRegisteredCounter("core/stored_replay/prefetch_wait/nanos", nil)
	storedReplayPreparedTxCounter        = metrics.NewRegisteredCounter("core/stored_replay/prepared_transactions", nil)
)

// RestartSyncProgress is emitted by RestartSyncFromHeight after each major
// phase and replayed block. Block is meaningful for replay/done phases.
type RestartSyncProgress struct {
	Phase  string
	Block  uint64
	Target uint64
}

// RestartSyncOptions constrains an offline recovery operation.
type RestartSyncOptions struct {
	// RequireIncremental forbids resetting materialized state and replaying
	// from genesis when the bounded inverse-delta path is unavailable.
	RequireIncremental bool
}

// ReplayStoredBlocksToHeight advances materialized state from the current head
// using canonical block bytes that are already present in the hot database or
// freezer. It is an offline startup operation for resuming an interrupted
// reset+replay: callers must invoke it before P2P, producer, PBFT, and regular
// API lifecycles start. Unlike RestartSyncFromHeight it never resets state and
// never fetches from peers.
func (bc *BlockChain) ReplayStoredBlocksToHeight(height uint64, progressFn func(RestartSyncProgress)) error {
	return bc.replayStoredBlocksToHeight(height, restartSyncReplayBatchSize, progressFn)
}

func (bc *BlockChain) replayStoredBlocksToHeight(height uint64, batchSize uint64, progressFn func(RestartSyncProgress)) error {
	if bc == nil {
		return errors.New("stored replay: nil blockchain")
	}
	if batchSize == 0 {
		return errors.New("stored replay: zero batch size")
	}
	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	current := bc.CurrentBlock()
	if current == nil {
		return errors.New("stored replay: current block is nil")
	}
	if height < current.Number() {
		return fmt.Errorf("stored replay: target height %d is below current head %d", height, current.Number())
	}
	target := rawdb.ReadBlock(bc.chaindb, height)
	if target == nil {
		return fmt.Errorf("stored replay: canonical block %d not found", height)
	}
	emit := func(phase string, block uint64) {
		if progressFn != nil {
			progressFn(RestartSyncProgress{Phase: phase, Block: block, Target: height})
		}
	}
	if height == current.Number() {
		emit("done", height)
		return nil
	}
	if err := preflightStoredReplayRange(bc.chaindb, current, height, target.Hash()); err != nil {
		return fmt.Errorf("stored replay: preflight: %w", err)
	}
	if bc.archiveJournal != nil {
		popBulk := bc.archiveJournal.PushBulkSyncMode()
		defer popBulk()
	}

	type loadedBatch struct {
		start  uint64
		end    uint64
		blocks []*types.Block
		err    error
	}
	load := func(start uint64, parent *types.Block) loadedBatch {
		end := start + batchSize - 1
		if end < start || end > height {
			end = height
		}
		result := loadedBatch{start: start, end: end, blocks: make([]*types.Block, 0, end-start+1)}
		for n := start; n <= end; n++ {
			block := rawdb.ReadStoredBlockForReplay(bc.chaindb, n)
			if block == nil {
				result.err = fmt.Errorf("stored replay: block %d not found", n)
				return result
			}
			if len(result.blocks) > 0 {
				parent = result.blocks[len(result.blocks)-1]
			}
			if block.Number() != parent.Number()+1 {
				result.err = fmt.Errorf("stored replay: block %d has number %d, want %d", n, block.Number(), parent.Number()+1)
				return result
			}
			if block.ParentHash() != parent.Hash() {
				result.err = fmt.Errorf("stored replay: block %d parent mismatch: have %x want %x", n, block.ParentHash(), parent.Hash())
				return result
			}
			// Build the immutable transaction wrappers and their two execution-hot
			// memos while this batch is still on the prefetch goroutine. Hash and
			// contract decoding are pure sync.Once computations; canonical execution
			// later observes the same wrapper instances, values, and cached errors.
			transactions := block.Transactions()
			for _, tx := range transactions {
				_ = tx.Hash()
				_, _ = tx.DecodedContract()
			}
			storedReplayPreparedTxCounter.Inc(int64(len(transactions)))
			result.blocks = append(result.blocks, block)
		}
		return result
	}

	batch := load(current.Number()+1, current)
	for {
		if batch.err != nil {
			return batch.err
		}
		var prefetched <-chan loadedBatch
		if batch.end < height {
			prefetch := make(chan loadedBatch, 1)
			nextStart := batch.end + 1
			nextParent := batch.blocks[len(batch.blocks)-1]
			storedReplayPrefetchBatchesCounter.Inc(1)
			go func() {
				prefetch <- load(nextStart, nextParent)
			}()
			prefetched = prefetch
		}

		if err := bc.insertStoredBlocks(batch.blocks); err != nil {
			if prefetched != nil {
				<-prefetched
			}
			var rangeErr *InsertBlocksError
			if errors.As(err, &rangeErr) && rangeErr.BlockNumber != 0 {
				return fmt.Errorf("stored replay: apply block %d: %w", rangeErr.BlockNumber, err)
			}
			return fmt.Errorf("stored replay: apply range %d-%d: %w", batch.start, batch.end, err)
		}
		emit("replay", batch.end)
		if prefetched == nil {
			break
		}
		waitStart := time.Now()
		batch = <-prefetched
		storedReplayPrefetchWaitNanosCounter.Inc(time.Since(waitStart).Nanoseconds())
	}

	emit("flush", height)
	bc.WaitForFlushSettled()
	if errPtr := bc.flushErr.Load(); errPtr != nil {
		return fmt.Errorf("stored replay: async flush failed: %w", *errPtr)
	}
	if err := bc.buffer.Flush(bc.db); err != nil {
		return fmt.Errorf("stored replay: flush replay buffer: %w", err)
	}
	bc.buffer.Discard()
	final := bc.CurrentBlock()
	if final == nil || final.Number() != height || final.Hash() != target.Hash() {
		if final == nil {
			return errors.New("stored replay: final head is nil")
		}
		return fmt.Errorf("stored replay: final head mismatch: got #%d %x want #%d %x", final.Number(), final.Hash(), height, target.Hash())
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("stored replay: sync completion: %w", err)
	}
	emit("done", height)
	return nil
}

// insertStoredBlocks applies an offline replay batch while marking its existing
// canonical bodies as immutable preserved input. It mirrors InsertBlocks'
// locking and error surface; only metadata persistence differs.
func (bc *BlockChain) insertStoredBlocks(blocks []*types.Block) error {
	if len(blocks) == 0 {
		return nil
	}
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return ErrBlockChainClosed
	}
	return bc.insertBlocksLocked(blocks)
}

// RestartSyncFromHeight rewinds the local materialized state to height and
// leaves the chain ready to request height+1 from peers.
//
// This is an operator-initiated offline startup operation, driven only by the
// explicit --sync.restart-from flag. Call it before P2P, producer, PBFT, and
// API hooks are registered; it intentionally replays canonical blocks through
// the same staged range importer used by sync and therefore would otherwise
// re-fire apply hooks.
//
// Fast incremental path: when changesets covering (height, currentHead] are
// present, the chain is rewound via inverse-delta commitment unwind
// (domains.UnwindCommitment) rather than reset+genesis+replay.
// The gate is canIncrementalUnwind; false forces the conservative path.
//
// TAPOS ring restoration (incremental path): before publishing the rewound cut,
// each orphan-overwritten TAPOS slot in (height, currentHead] is restored to
// its last canonical predecessor at or below height (handling 65,536-slot
// wrap-around) or deleted when height < slot. Missing canonical predecessor
// blocks fail the unwind explicitly rather than leaving stale TAPOS entries.
func (bc *BlockChain) RestartSyncFromHeight(height uint64, genesis *params.Genesis, ancient rawdb.AncientWriter, progressFn func(RestartSyncProgress)) error {
	return bc.RestartSyncFromHeightWithOptions(height, genesis, ancient, progressFn, RestartSyncOptions{})
}

// RestartSyncFromHeightWithOptions applies the same restart operation with
// explicit recovery constraints, checked before any reset fallback.
func (bc *BlockChain) RestartSyncFromHeightWithOptions(height uint64, genesis *params.Genesis, ancient rawdb.AncientWriter, progressFn func(RestartSyncProgress), opts RestartSyncOptions) (retErr error) {
	if bc == nil {
		return errors.New("restart sync: nil blockchain")
	}
	if genesis == nil || genesis.Config == nil {
		return errors.New("restart sync: genesis with chain config is required")
	}

	bc.insertSessionGate.Lock()
	defer bc.insertSessionGate.Unlock()
	resumeCold := bc.acquireColdWorkersPause()
	defer resumeCold()
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.archiveSnapshotMu.Lock()
	defer bc.archiveSnapshotMu.Unlock()
	if bc.commitPending != nil {
		bc.WaitForCommitSettled()
	}
	if errPtr := bc.commitErr.Load(); errPtr != nil {
		return fmt.Errorf("restart sync: pending async commit failed: %w", *errPtr)
	}

	bc.beginHeadStateTransition()
	defer bc.endHeadStateTransition()
	if bc.sidecars != nil {
		bc.sidecars.Reset()
	}

	current := bc.CurrentBlock()
	if current == nil {
		return errors.New("restart sync: current block is nil")
	}
	if height > current.Number() {
		return fmt.Errorf("restart sync: target height %d exceeds current head %d", height, current.Number())
	}
	if err := preflightRestartSyncAncientBounds(bc.LowestBlockNum(), ancient, height); err != nil {
		return fmt.Errorf("restart sync: %w", err)
	}
	if err := preflightRestartSyncAncientBounds(0, bc.chaindb.AncientReader, height); err != nil {
		return fmt.Errorf("restart sync: %w", err)
	}
	if err := bc.preflightColdRewind(height, ancient); err != nil {
		return fmt.Errorf("restart sync: %w", err)
	}
	target, err := readRestartSyncBlock(bc.chaindb, height, fmt.Sprintf("canonical block %d not found", height))
	if err != nil {
		return fmt.Errorf("restart sync: %w", err)
	}

	emit := func(phase string, block uint64) {
		if progressFn != nil {
			progressFn(RestartSyncProgress{Phase: phase, Block: block, Target: height})
		}
	}

	bc.reorgEpoch.Add(1)
	bc.solidifiedReorgEpoch.Add(1)
	bc.invalidateArchiveCaches()

	emit("reset", 0)
	if bc.oldRewardVICache != nil {
		bc.oldRewardVICache.Reset()
	}
	if bc.readAheadCaches != nil {
		bc.readAheadCaches.Reset()
	}
	bc.WaitForFlushSettled()
	if errPtr := bc.flushErr.Load(); errPtr != nil {
		return fmt.Errorf("restart sync: pending async flush failed: %w", *errPtr)
	}

	materializedHead := current.Number()

	// P1-02: Same-height restart is an explicit no-op (never fall through to
	// destructive reset+replay or reject RequireIncremental when HEAD is
	// already at the requested canonical target).
	if height == materializedHead {
		if target.Hash() != current.Hash() {
			return fmt.Errorf("restart sync: canonical block %d hash mismatch: have %x want %x", height, target.Hash(), current.Hash())
		}
		emit("done", height)
		return nil
	}

	// Fast incremental path: skip reset+replay when changesets cover the full
	// (height, materializedHead] window.
	if bc.canIncrementalUnwind(height, materializedHead) {
		if err := bc.incrementalUnwindTo(target, materializedHead, ancient, emit); err != nil {
			return fmt.Errorf("restart sync: incremental unwind to %d: %w", height, err)
		}
		bc.durableSolidifiedFloor.Store(0)
		bc.advanceSolidifiedFloor(bc.cachedDynProps().LatestSolidifiedBlockNum(), height)
		emit("done", height)
		return nil
	}
	if opts.RequireIncremental {
		return errors.New("restart sync: incremental unwind required but complete same-cycle source history is unavailable")
	}

	// Conservative reset+replay path (always correct; taken when history is off
	// or changeset window is incomplete).
	// Check the complete stored replay source before touching mutable state or
	// the ancient head. Once staging routes have moved old history out of the
	// source DB, discovering a missing body halfway through replay would leave
	// no safe inverse-delta path back to the old state.
	if _, err := preflightRestartSyncBlocks(bc.chaindb, height, target.Hash()); err != nil {
		return fmt.Errorf("restart sync: preflight stored blocks: %w", err)
	}
	scratchGenesisDB := rawdb.NewMemoryDatabase()
	defer scratchGenesisDB.Close()
	genesisBlock, genesisRoot, genesisDP, preGenesisErr := genesisBlockAndStateRoot(genesis, state.NewDatabase(rawdb.WrapKeyValueStore(scratchGenesisDB)))
	if preGenesisErr != nil {
		return fmt.Errorf("restart sync: rebuild genesis state: %w", preGenesisErr)
	}
	if bc.genesisBlock != nil && genesisBlock.Hash() != bc.genesisBlock.Hash() {
		return errors.New("restart sync: genesis hash mismatch after rebuild")
	}
	if err := writeGenesisMaterializedState(scratchGenesisDB, genesis, genesisBlock, genesisRoot, genesisDP); err != nil {
		return fmt.Errorf("restart sync: stage genesis state: %w", err)
	}
	if err := rawdb.WriteCanonicalStageProgressWithHash(scratchGenesisDB, 0, genesisBlock.Hash()); err != nil {
		return fmt.Errorf("restart sync: stage genesis canonical progress: %w", err)
	}

	// P1-02: Identify authenticated retained cold state/call-trace prefixes
	// <= height BEFORE resetting mutable state so full replay suppresses
	// journal recapture on blocks already covered by surviving cold segments
	// and never generates partially overlapping extents that stall ColdWorkers.
	retainedStateTo, retainedCTTo, err := bc.authenticatedRetainedColdPrefixLocked(height)
	if err != nil {
		return fmt.Errorf("restart sync: verify retained cold prefix: %w", err)
	}

	// A custom network can predeploy contracts on top of its genesis
	// recipe. If genesis is still the durable cut, preserve that authenticated
	// state in place instead of replacing it with a partial reconstruction.
	if height == 0 {
		restored, err := bc.retainMaterializedGenesis(target, materializedHead, scratchGenesisDB, genesisRoot, ancient, emit)
		if err != nil {
			return err
		}
		if restored {
			emit("done", 0)
			return nil
		}
	}
	expected, err := authenticateReplayInputs(bc.chaindb, genesisRoot, target)
	if err != nil {
		return err
	}
	// P1-01: Persist durable reset/replay intent strictly BEFORE resetting
	// ArchiveJournal, truncating ancient, or resetting mutable state. Keep the
	// marker durable across the entire reset+replay and clear it ONLY after
	// replay, flush, cold rewind, and stage reconciliation are synced on disk.
	if err := rawdb.WriteStateCommitmentRestoreMarker(bc.db); err != nil {
		return fmt.Errorf("restart sync: write reset intent marker: %w", err)
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("restart sync: sync reset intent marker: %w", err)
	}
	bc.buffer.Discard()
	defer func() { bc.recordCommitFailure(retErr) }()
	bc.durableSolidifiedFloor.Store(0)
	if bc.resetReplayTestHook != nil {
		if err := bc.resetReplayTestHook("after_intent"); err != nil {
			return err
		}
	}

	if bc.archiveJournal != nil {
		// P1-08: Force bulk-sync limits (no live-tip activeIndex / .ctip chunks)
		// throughout offline full replay.
		popBulk := bc.archiveJournal.PushBulkSyncMode()
		defer popBulk()
		if err := bc.archiveJournal.Reset(); err != nil {
			return fmt.Errorf("restart sync: reset archive journal: %w", err)
		}
		if bc.resetReplayTestHook != nil {
			if err := bc.resetReplayTestHook("after_journal_reset"); err != nil {
				return err
			}
		}
	}
	if ancient != nil {
		if _, err := ancient.TruncateHead(height + 1); err != nil {
			return fmt.Errorf("restart sync: truncate ancient head to %d: %w", height+1, err)
		}
		if err := ancient.Sync(); err != nil {
			return fmt.Errorf("restart sync: sync ancient truncate: %w", err)
		}
	}
	if err := rawdb.ResetMutableStateKeepingRestoreMarkerAbove(bc.db, height); err != nil {
		return fmt.Errorf("restart sync: reset mutable state: %w", err)
	}
	if bc.resetReplayTestHook != nil {
		if err := bc.resetReplayTestHook("after_reset_mutable"); err != nil {
			return err
		}
	}

	emit("genesis", 0)
	if err := copyScratchGenesisToDB(bc.db, scratchGenesisDB); err != nil {
		return fmt.Errorf("restart sync: write genesis state: %w", err)
	}
	if err := bc.resetRuntimeStateLocked(genesisBlock, genesisRoot); err != nil {
		return err
	}

	return bc.replayFromGenesisAndFinalizeLocked(height, target, retainedStateTo, retainedCTTo, emit, expected)
}

func (bc *BlockChain) retainMaterializedGenesis(target *types.Block, from uint64, scratch ethdb.KeyValueReader, rebuilt tcommon.Hash, ancient rawdb.AncientWriter, emit func(string, uint64)) (_ bool, retErr error) {
	root, ok, err := rawdb.ReadGenesisStateRootStrict(bc.db)
	if err != nil || !ok || root == rebuilt {
		return false, err
	}
	h, ok, err := rawdb.ReadStateCommitmentHead(bc.db)
	if err != nil || !ok || h.BlockNum != 0 || h.BlockHash != target.Hash() || h.Root != root || h.TxNum != 0 {
		return false, err
	}
	wire, recipe, ok, err := rawdb.ReadStateGenesisRecipe(bc.db)
	if err != nil || !ok || wire != h.BlockHash {
		return false, err
	}
	_, supplied, ok, err := rawdb.ReadStateGenesisRecipe(scratch)
	if err != nil || !ok || !bytes.Equal(supplied, recipe) {
		return false, err
	}
	stored, ok, err := rawdb.ReadBlockStateRootStrict(bc.chaindb, target.Hash())
	if err != nil || !ok || stored != root {
		return false, err
	}
	latest, ok, err := rawdb.ReadLatestDomainCommitmentRoot(bc.db)
	if err != nil || !ok || latest != root {
		return false, err
	}
	if err := verifyCanonicalStagePipelineHead(bc.db, 0, h.BlockHash); err != nil {
		return false, err
	}
	var orphans []*types.Block
	for n := from; n > 0; n-- {
		b, err := readRestartSyncBlock(bc.chaindb, n, "missing uncommitted block")
		if err != nil {
			return false, err
		}
		orphans = append(orphans, b)
	}
	if err := rawdb.WriteStateCommitmentUnwindCleanup(bc.db, from, 0); err != nil {
		return false, err
	}
	defer func() { bc.recordCommitFailure(retErr) }()
	if err := syncKeyValueStore(bc.db); err != nil {
		return false, err
	}
	bc.buffer.Discard()
	if err := bc.resetRuntimeStateLocked(target, root); err != nil {
		return false, err
	}
	bc.durableSolidifiedFloor.Store(0)
	if err := bc.cleanupOrphanedMetadataAboveHead(0); err != nil {
		return false, err
	}
	return true, bc.completeUnwindCleanup(target, from, 0, true, ancient, orphans, emit)
}

func authenticateReplayInputs(chain *rawdb.ChainDB, genesisRoot tcommon.Hash, target *types.Block) (*tcommon.Hash, error) {
	if root, ok, err := rawdb.ReadGenesisStateRootStrict(chain); err != nil {
		return nil, err
	} else if ok && root != genesisRoot {
		return nil, errors.New("reset replay: internal genesis root mismatch")
	}
	root, ok, err := rawdb.ReadBlockStateRootStrict(chain, target.Hash())
	if err != nil || !ok {
		return nil, err
	}
	return &root, nil
}

func (bc *BlockChain) replayFromGenesisAndFinalizeLocked(
	height uint64,
	target *types.Block,
	retainedStateTo uint64,
	retainedCTTo uint64,
	emit func(string, uint64), expected *tcommon.Hash,
) error {
	if bc.archiveJournal != nil {
		prevState := bc.replaySuppressJournalStateThrough
		prevCT := bc.replaySuppressJournalCallTraceThrough
		bc.replaySuppressJournalStateThrough = retainedStateTo
		bc.replaySuppressJournalCallTraceThrough = retainedCTTo
		defer func() {
			bc.replaySuppressJournalStateThrough = prevState
			bc.replaySuppressJournalCallTraceThrough = prevCT
		}()
	}

	for start := uint64(1); start <= height; {
		end := start + restartSyncReplayBatchSize - 1
		if end < start || end > height {
			end = height
		}
		blocks := make([]*types.Block, 0, end-start+1)
		for n := start; n <= end; n++ {
			block, err := readRestartSyncBlock(bc.chaindb, n, fmt.Sprintf("block %d not found during replay", n))
			if err != nil {
				return fmt.Errorf("restart sync: %w", err)
			}
			if len(blocks) == 0 {
				parent := bc.CurrentBlock()
				if block.Number() != parent.Number()+1 {
					return fmt.Errorf("restart sync: block %d has number %d, want %d", n, block.Number(), parent.Number()+1)
				}
				if block.ParentHash() != parent.Hash() {
					return fmt.Errorf("restart sync: block %d parent mismatch: have %x want %x", n, block.ParentHash(), parent.Hash())
				}
			} else {
				parent := blocks[len(blocks)-1]
				if block.Number() != parent.Number()+1 {
					return fmt.Errorf("restart sync: block %d has number %d, want %d", n, block.Number(), parent.Number()+1)
				}
				if block.ParentHash() != parent.Hash() {
					return fmt.Errorf("restart sync: block %d parent mismatch: have %x want %x", n, block.ParentHash(), parent.Hash())
				}
			}
			blocks = append(blocks, block)
		}
		if err := bc.insertBlocksLocked(blocks, nil); err != nil {
			var rangeErr *InsertBlocksError
			if errors.As(err, &rangeErr) {
				for i := 0; i < rangeErr.Index && i < len(blocks); i++ {
					emit("replay", blocks[i].Number())
				}
				if rangeErr.BlockNumber != 0 {
					return fmt.Errorf("restart sync: replay block %d: %w", rangeErr.BlockNumber, err)
				}
			}
			return fmt.Errorf("restart sync: replay block range %d-%d: %w", start, end, err)
		}
		for _, block := range blocks {
			emit("replay", block.Number())
		}
		start = end + 1
	}

	emit("flush", height)
	bc.WaitForFlushSettled()
	if errPtr := bc.flushErr.Load(); errPtr != nil {
		return fmt.Errorf("restart sync: async flush failed during replay: %w", *errPtr)
	}
	if err := bc.buffer.Flush(bc.db); err != nil {
		return fmt.Errorf("restart sync: flush replay buffer: %w", err)
	}
	bc.buffer.Discard()

	final := bc.CurrentBlock()
	if final == nil || final.Number() != height || final.Hash() != target.Hash() {
		if final == nil {
			return errors.New("restart sync: final head is nil")
		}
		return fmt.Errorf("restart sync: final head mismatch: got #%d %x want #%d %x", final.Number(), final.Hash(), height, target.Hash())
	}
	head, ok, err := rawdb.ReadStateCommitmentHead(bc.db)
	if err != nil {
		return fmt.Errorf("restart sync: read replay head: %w", err)
	}
	if !ok || head.BlockNum != height || head.BlockHash != final.Hash() {
		return fmt.Errorf("restart sync: durable replay head mismatch at %d", height)
	}
	latest, ok, err := rawdb.ReadLatestDomainCommitmentRoot(bc.db)
	if err != nil {
		return fmt.Errorf("restart sync: read replay commitment: %w", err)
	}
	if !ok || latest != head.Root {
		return fmt.Errorf("restart sync: latest domain root mismatch at %d", height)
	}
	if expected != nil {
		got, err := readRestartSyncStateRoot(bc.chaindb, final)
		if err != nil {
			return err
		}
		if got != *expected || head.Root != *expected {
			return fmt.Errorf("restart sync: replay target %d root mismatch: got %x (HEAD %x) want %x", height, got, head.Root, *expected)
		}
	}
	if err := writeHeadHashChecked(bc.db, final.Hash()); err != nil {
		return err
	}
	if err := clampDerivedStages(bc.db, bc.db, height, final.Hash()); err != nil {
		return err
	}
	if err := rewindCanonicalStagePipeline(bc.db, height, final.Hash()); err != nil {
		return fmt.Errorf("restart sync: rewind canonical stage progress: %w", err)
	}
	if bc.loadUnfrozenTxIndex() == nil {
		if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, height, final.Hash()); err != nil {
			return fmt.Errorf("restart sync: write tx lookup stage progress: %w", err)
		}
	}
	if bc.config != nil && bc.config.HistoryEnabled && bc.archiveJournal == nil {
		if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, height, final.Hash()); err != nil {
			return fmt.Errorf("restart sync: write state history index stage progress: %w", err)
		}
		if err := rawdb.DeleteStateHistoryIndexSkippedThrough(bc.db); err != nil {
			return fmt.Errorf("restart sync: clear state history index skipped-through: %w", err)
		}
	}
	if err := bc.resetRuntimeStateLocked(final, head.Root); err != nil {
		return err
	}
	if bc.archiveJournal != nil && bc.config != nil && bc.config.HistoryEnabled && retainedStateTo == 0 {
		if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
			if err := snapMgr.RetireAllStateHistorySegments(); err != nil {
				return fmt.Errorf("restart sync: retire superseded cold state history: %w", err)
			}
		}
	}
	if err := bc.rewindColdSnapshotsToWithTxNum(height, head.TxNum, true); err != nil {
		return fmt.Errorf("restart sync: rewind cold snapshots to %d: %w", height, err)
	}
	if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
		if m := snapMgr.Manifest(); m != nil {
			if err := snapshots.ClampSnapshotPruneStagesAbove(bc.db, bc.db, m, height); err != nil {
				return fmt.Errorf("restart sync: clamp snapshot prune stages to %d: %w", height, err)
			}
		}
	}
	if err := bc.reconcileColdBuildStagesLocked(height, final.Hash()); err != nil {
		return fmt.Errorf("restart sync: reconcile cold build stages to %d: %w", height, err)
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("restart sync: sync rewind completion: %w", err)
	}
	if err := rawdb.DeleteStateCommitmentRestoreMarker(bc.db); err != nil {
		return fmt.Errorf("restart sync: clear reset intent marker: %w", err)
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("restart sync: sync clear reset intent marker: %w", err)
	}
	emit("done", height)
	return nil
}

// ResumeResetReplayFromHeight recovers a database whose previous offline
// reset+replay crashed while StateCommitmentRestoreInProgress was active.
// Callers invoke this strictly BEFORE ordinary ArchiveJournal.Recover when
// --sync.restart-from is provided on startup. It verifies all stored blocks
// [0..height], resets ArchiveJournal and mutable state while keeping the
// durable restore marker set, replays [1..height] in bulk-sync mode while
// honoring authenticated retained cold prefixes, reconciles cold build stages,
// and clears the restore marker only after durable completion.
func ResumeResetReplayFromHeight(
	db ethdb.KeyValueStore,
	stateDB *state.Database,
	genesis *params.Genesis,
	chainCfg *params.ChainConfig,
	cfg BlockChainConfig,
	snapMgr *snapshots.Manager,
	wireChain func(*BlockChain),
	ancient rawdb.AncientWriter,
	height uint64,
	progressFn func(RestartSyncProgress),
) (*BlockChain, error) {
	if db == nil || stateDB == nil {
		return nil, errors.New("resume reset replay: db and stateDB are required")
	}
	if genesis == nil || genesis.Config == nil {
		return nil, errors.New("resume reset replay: genesis with chain config is required")
	}
	if chainCfg == nil {
		chainCfg = genesis.Config
	}
	pending, err := rawdb.StateCommitmentRestoreInProgress(db)
	if err != nil {
		return nil, fmt.Errorf("resume reset replay: read restore marker: %w", err)
	}
	if !pending {
		return nil, errors.New("resume reset replay: no pending reset/replay intent marker")
	}

	chainDB := rawdb.NewChainDB(db, cfg.Ancient)
	if snapMgr == nil {
		snapMgr = cfg.SnapshotManager
	}
	if err := preflightRestartSyncAncientBounds(0, cfg.Ancient, height); err != nil {
		return nil, err
	}
	if err := preflightRestartSyncAncientBounds(0, ancient, height); err != nil {
		return nil, fmt.Errorf("resume reset replay: %w", err)
	}
	target, err := readRestartSyncBlock(chainDB, height, fmt.Sprintf("canonical block %d not found", height))
	if err != nil {
		return nil, fmt.Errorf("resume reset replay: %w", err)
	}
	if _, err := preflightRestartSyncBlocks(chainDB, height, target.Hash()); err != nil {
		return nil, fmt.Errorf("resume reset replay: preflight stored blocks: %w", err)
	}

	storedGenesis, err := readRestartSyncBlock(chainDB, 0, "genesis block 0 not found")
	if err != nil {
		return nil, fmt.Errorf("resume reset replay: %w", err)
	}
	scratchGenesisDB := rawdb.NewMemoryDatabase()
	defer scratchGenesisDB.Close()
	genesisBlock, genesisRoot, genesisDP, preGenesisErr := genesisBlockAndStateRoot(genesis, state.NewDatabase(rawdb.WrapKeyValueStore(scratchGenesisDB)))
	if preGenesisErr != nil {
		return nil, fmt.Errorf("resume reset replay: rebuild genesis state: %w", preGenesisErr)
	}
	if genesisBlock.Hash() != storedGenesis.Hash() {
		return nil, errors.New("resume reset replay: genesis hash mismatch after rebuild")
	}
	if err := writeGenesisMaterializedState(scratchGenesisDB, genesis, genesisBlock, genesisRoot, genesisDP); err != nil {
		return nil, fmt.Errorf("resume reset replay: stage genesis state: %w", err)
	}
	if err := rawdb.WriteCanonicalStageProgressWithHash(scratchGenesisDB, 0, genesisBlock.Hash()); err != nil {
		return nil, fmt.Errorf("resume reset replay: stage genesis canonical progress: %w", err)
	}

	emit := func(phase string, block uint64) {
		if progressFn != nil {
			progressFn(RestartSyncProgress{Phase: phase, Block: block, Target: height})
		}
	}
	expected, err := authenticateReplayInputs(chainDB, genesisRoot, target)
	if err != nil {
		return nil, err
	}
	probe := &BlockChain{db: db, chaindb: chainDB, config: chainCfg, archiveJournal: cfg.ArchiveJournal}
	if snapMgr != nil {
		probe.stateCodeColdHistory = snapMgr
	}
	if err := probe.preflightColdRewind(height, ancient); err != nil {
		return nil, err
	}
	retainedStateTo, retainedCTTo, err := probe.authenticatedRetainedColdPrefixLocked(height)
	if err != nil {
		return nil, fmt.Errorf("resume reset replay: verify retained cold prefix: %w", err)
	}
	emit("reset", 0)
	if cfg.ArchiveJournal != nil {
		popBulk := cfg.ArchiveJournal.PushBulkSyncMode()
		defer popBulk()
		if err := cfg.ArchiveJournal.Reset(); err != nil {
			return nil, fmt.Errorf("resume reset replay: reset archive journal: %w", err)
		}
	}
	if ancient != nil {
		if _, err := ancient.TruncateHead(height + 1); err != nil {
			return nil, fmt.Errorf("resume reset replay: truncate ancient head to %d: %w", height+1, err)
		}
		if err := ancient.Sync(); err != nil {
			return nil, fmt.Errorf("resume reset replay: sync ancient truncate: %w", err)
		}
	}
	if err := rawdb.ResetMutableStateKeepingRestoreMarkerAbove(db, height); err != nil {
		return nil, fmt.Errorf("resume reset replay: reset mutable state: %w", err)
	}

	emit("genesis", 0)
	if err := copyScratchGenesisToDB(db, scratchGenesisDB); err != nil {
		return nil, fmt.Errorf("resume reset replay: write genesis state: %w", err)
	}

	resumeCfg := cfg
	resumeCfg.allowRestoreInProgress = true
	bc, err := NewBlockChainWithConfig(db, stateDB, chainCfg, resumeCfg)
	if err != nil {
		return nil, fmt.Errorf("resume reset replay: open genesis blockchain: %w", err)
	}
	if snapMgr != nil {
		bc.SetStateCodeColdHistory(snapMgr)
		bc.ChainDB().SetCallTraceColdReader(snapMgr)
	}
	if wireChain != nil {
		wireChain(bc)
	}

	bc.chainmu.Lock()
	bc.archiveSnapshotMu.Lock()
	replayErr := bc.replayFromGenesisAndFinalizeLocked(height, target, retainedStateTo, retainedCTTo, emit, expected)
	bc.archiveSnapshotMu.Unlock()
	bc.chainmu.Unlock()
	if replayErr != nil {
		bc.recordCommitFailure(replayErr)
		_ = bc.Close()
		return nil, replayErr
	}
	return bc, nil
}

// authenticatedRetainedColdPrefixLocked computes the longest contiguous cold
// state-history and CallTrace prefixes starting at block <= 1 whose active
// segments end at <= height and match canonical stored block hashes. Full
// replay suppresses ArchiveJournal recapture on these blocks so replay never
// creates partially overlapping journal extents that stall ColdWorkers.
func (bc *BlockChain) authenticatedRetainedColdPrefixLocked(height uint64) (stateCovered, callTraceCovered uint64, err error) {
	if bc == nil || bc.archiveJournal == nil || height == 0 {
		return 0, 0, nil
	}
	snapMgr := bc.rewindSnapshotManager()
	if snapMgr == nil {
		return 0, 0, nil
	}

	if bc.config != nil && bc.config.HistoryEnabled {
		coldTo, coldEndTx, spans, ok, covErr := snapMgr.StateHistoryColdRetainedPrefix(context.Background(), height)
		if covErr != nil {
			return 0, 0, covErr
		}
		if ok && coldTo > 0 && coldEndTx > 0 {
			verified := true
			if covTx, hasCov, err := snapMgr.CoveredStateDomainChangeTxRange(1, coldEndTx); err != nil {
				return 0, 0, err
			} else if !hasCov || covTx < coldEndTx {
				verified = false
			}
			for _, sp := range spans {
				if !verified {
					break
				}
				for _, blkNum := range []uint64{sp.FirstBlock, sp.LastBlock} {
					if blkNum == 0 {
						continue
					}
					tr, hasTr, trErr := snapMgr.StateTxRangeForBlockContext(context.Background(), blkNum)
					if trErr != nil {
						return 0, 0, trErr
					}
					if !hasTr || tr == nil {
						verified = false
						break
					}
					canonHash, hasCanon, hErr := rawdb.ReadBlockHashByNumberStrict(bc.chaindb, blkNum)
					if hErr != nil {
						return 0, 0, hErr
					}
					if !hasCanon || canonHash != tr.BlockHash {
						verified = false
						break
					}
				}
			}
			if verified {
				stateCovered = coldTo
			}
		}
	}

	if bc.config != nil && bc.config.CallTracesEnabled {
		if manifest := snapMgr.Manifest(); manifest != nil {
			type ctSpan struct {
				from, to uint64
				hash     string
			}
			var ctSpans []ctSpan
			for _, seg := range manifest.Segments {
				if seg.Kind != snapshots.SegmentCallTraceIndex || seg.NormalizedDataset() != snapshots.SegmentDatasetCallTraces {
					continue
				}
				if seg.ToTxNum > height {
					continue
				}
				ctSpans = append(ctSpans, ctSpan{from: seg.FromTxNum, to: seg.ToTxNum, hash: seg.SourceBlockHash})
			}
			sort.Slice(ctSpans, func(i, j int) bool {
				if ctSpans[i].from != ctSpans[j].from {
					return ctSpans[i].from < ctSpans[j].from
				}
				return ctSpans[i].to > ctSpans[j].to
			})
			var curTo uint64
			hasPrefix := false
			for _, sp := range ctSpans {
				hash, ok, err := rawdb.ReadBlockHashByNumberStrict(bc.chaindb, sp.to)
				if err != nil {
					return 0, 0, err
				}
				if !ok || sp.hash != hash.Hex() {
					break
				}
				if !hasPrefix {
					if sp.from > 1 {
						break
					}
					curTo = sp.to
					hasPrefix = true
					continue
				}
				if sp.from > curTo+1 {
					break
				}
				if sp.to > curTo {
					curTo = sp.to
				}
			}
			if hasPrefix {
				callTraceCovered = curTo
			}
		}
	}

	return stateCovered, callTraceCovered, nil
}

// reconcileColdBuildStagesLocked aligns rawdb.StageSnapshotBuild and
// rawdb.StageSnapshotCallTraceBuild with the rewound target height, surviving
// ArchiveJournal bounds, and actual surviving cold snapshot coverage, syncing
// chaindata WAL before returning. Called inside incrementalUnwindTo strictly
// BEFORE DeleteStateCommitmentUnwindCleanup (Codex P0-04) and at the end of
// full replay strictly BEFORE DeleteStateCommitmentRestoreMarker.
func (bc *BlockChain) reconcileColdBuildStagesLocked(height uint64, targetHash tcommon.Hash) error {
	if bc == nil || bc.db == nil {
		return nil
	}
	lookupHash := func(blockNum uint64) (tcommon.Hash, bool, error) {
		if blockNum == height && targetHash != (tcommon.Hash{}) {
			return targetHash, true, nil
		}
		return rawdb.ReadBlockHashByNumberStrict(bc.chaindb, blockNum)
	}
	writeOrDeleteStage := func(stage rawdb.StageID, wantBlock uint64, wantPresent bool) error {
		if !wantPresent || wantBlock == 0 {
			if err := rawdb.DeleteStageProgress(bc.db, stage); err != nil {
				return fmt.Errorf("delete %s after rewind to %d: %w", stage, height, err)
			}
			return nil
		}
		hash, ok, err := lookupHash(wantBlock)
		if err != nil {
			return fmt.Errorf("lookup canonical hash for %s block %d: %w", stage, wantBlock, err)
		}
		if !ok {
			return fmt.Errorf("canonical block %d missing while reconciling %s after rewind to %d", wantBlock, stage, height)
		}
		if err := rawdb.WriteStageProgressWithHash(bc.db, stage, wantBlock, hash); err != nil {
			return fmt.Errorf("write %s block %d after rewind to %d: %w", stage, wantBlock, height, err)
		}
		return nil
	}

	snapMgr := bc.rewindSnapshotManager()

	// 1. Reconcile StageSnapshotBuild.
	stateRow, hasStateRow, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageSnapshotBuild)
	if err != nil {
		return fmt.Errorf("read %s after rewind to %d: %w", rawdb.StageSnapshotBuild, height, err)
	}
	if height == 0 {
		if hasStateRow {
			if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, 0, false); err != nil {
				return err
			}
		}
	} else if bc.archiveJournal != nil {
		sv, release := bc.archiveJournal.PinStateView(height)
		jFrom, _, jHas := sv.Bounds()
		release()
		var maxCoverage uint64
		if snapMgr != nil {
			_, coldTo, _, hasCold, err := snapMgr.StateHistoryColdBlockCoverage(context.Background())
			if err != nil {
				return fmt.Errorf("inspect surviving cold state coverage after rewind to %d: %w", height, err)
			}
			if hasCold {
				maxCoverage = coldTo
			}
		}
		isArchiveMode := bc.config == nil || bc.config.EffectiveHistoryMode() == params.HistoryModeArchive
		var historyWindowBlocks uint64
		if bc.config != nil && bc.config.HistoryEnabled && !isArchiveMode {
			historyWindowBlocks = bc.config.EffectiveHistoryPruneWindow()
		}
		restoredCeiling, rcErr := bc.resolveRewindRestoredStateCeilingLocked(height, lookupHash, isArchiveMode)
		if rcErr != nil {
			return rcErr
		}
		if restoredCeiling > maxCoverage {
			maxCoverage = restoredCeiling
		}
		switch {
		case jHas && jFrom <= 1:
			if hasStateRow {
				if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, 0, false); err != nil {
					return err
				}
			}
		case jHas && jFrom > 1:
			desired := min(jFrom-1, height)
			if snapMgr != nil {
				withinRetention := isArchiveMode || historyWindowBlocks == 0 || height <= historyWindowBlocks || desired >= height-historyWindowBlocks
				if withinRetention && desired > maxCoverage {
					desired = maxCoverage
				}
			}
			if desired == 0 {
				if hasStateRow {
					if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, 0, false); err != nil {
						return err
					}
				}
			} else if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, desired, true); err != nil {
				return err
			}
		default:
			// Journal is empty through height: retain StageSnapshotBuild only
			// up to surviving cold coverage / verified restore ceiling (or
			// clamped stage strictly outside retention in rolling prune).
			var desired uint64
			if snapMgr != nil {
				if maxCoverage > 0 {
					desired = min(height, maxCoverage)
				}
				if !isArchiveMode && hasStateRow {
					clamped := min(stateRow.BlockNum, height)
					outsideRetention := historyWindowBlocks > 0 && height > historyWindowBlocks && clamped < height-historyWindowBlocks
					if outsideRetention && clamped > desired {
						desired = clamped
					}
				}
			} else if hasStateRow {
				desired = min(stateRow.BlockNum, height)
			}
			if desired == 0 {
				if hasStateRow {
					if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, 0, false); err != nil {
						return err
					}
				}
			} else if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, desired, true); err != nil {
				return err
			}
		}
	} else if hasStateRow && stateRow.BlockNum > height {
		if err := writeOrDeleteStage(rawdb.StageSnapshotBuild, height, true); err != nil {
			return err
		}
	}

	// 2. Reconcile StageSnapshotCallTraceBuild.
	ctRow, hasCTRow, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageSnapshotCallTraceBuild)
	if err != nil {
		return fmt.Errorf("read %s after rewind to %d: %w", rawdb.StageSnapshotCallTraceBuild, height, err)
	}
	if height == 0 {
		if hasCTRow {
			if err := writeOrDeleteStage(rawdb.StageSnapshotCallTraceBuild, 0, false); err != nil {
				return err
			}
		}
	} else if snapMgr != nil {
		ctFrom, ctTo, ctOK, ctErr := snapMgr.CallTraceColdCoverage()
		if ctErr != nil {
			return fmt.Errorf("inspect surviving cold call-trace coverage after rewind to %d: %w", height, ctErr)
		}
		if ctOK && ctFrom <= 1 && ctTo > 0 {
			if err := writeOrDeleteStage(rawdb.StageSnapshotCallTraceBuild, min(height, ctTo), true); err != nil {
				return err
			}
		} else if hasCTRow {
			if err := writeOrDeleteStage(rawdb.StageSnapshotCallTraceBuild, 0, false); err != nil {
				return err
			}
		}
	} else if hasCTRow && ctRow.BlockNum > height {
		if err := writeOrDeleteStage(rawdb.StageSnapshotCallTraceBuild, height, true); err != nil {
			return err
		}
	}

	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("sync reconciled cold build stages after rewind to %d: %w", height, err)
	}
	return nil
}

// resolveRewindRestoredStateCeilingLocked mirrors startup cold-coverage
// verification for snapshot-restored datadirs so incremental rewind does not
// drop a valid restored StageSnapshotBuild ceiling when cold V7 history is
// absent (latest-only / windowed restore) or trails behind the restored cut.
func (bc *BlockChain) resolveRewindRestoredStateCeilingLocked(
	height uint64,
	lookupHash func(uint64) (tcommon.Hash, bool, error),
	isArchiveMode bool,
) (uint64, error) {
	if bc == nil || bc.db == nil || height == 0 {
		return 0, nil
	}
	head, hasHead, err := rawdb.ReadStateCommitmentHead(bc.db)
	if err != nil {
		return 0, fmt.Errorf("read commitment head while reconciling %s: %w", rawdb.StageSnapshotBuild, err)
	}
	var restoredCeiling uint64
	installTx, hasInstall, err := rawdb.ReadStageProgress(bc.db, rawdb.StageSnapshotInstall)
	if err != nil {
		return 0, fmt.Errorf("read %s while reconciling %s: %w", rawdb.StageSnapshotInstall, rawdb.StageSnapshotBuild, err)
	}
	if hasInstall && installTx > 0 {
		if hasHead && head.BlockNum == height && head.TxNum > 0 && head.TxNum <= installTx {
			restoredCeiling = height
		} else {
			var bestCut uint64
			if itErr := rawdb.IterateStateTxRangesByBlockRange(bc.db, 1, height, func(tr *rawdb.StateTxRange) (bool, error) {
				if tr == nil || tr.BlockNum == 0 || tr.BlockNum > height || tr.EndTxNum != installTx {
					return true, nil
				}
				canonHash, ok, hErr := lookupHash(tr.BlockNum)
				if hErr != nil {
					return false, hErr
				}
				if ok && canonHash == tr.BlockHash && tr.BlockNum > bestCut {
					bestCut = tr.BlockNum
				}
				return true, nil
			}); itErr != nil {
				return 0, fmt.Errorf("scan restored install cut while reconciling %s: %w", rawdb.StageSnapshotBuild, itErr)
			}
			if bestCut > restoredCeiling {
				restoredCeiling = bestCut
			}
		}
	}
	if !isArchiveMode {
		expBlock, hasExp, expErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageChainBlockExpiry, lookupHash)
		if expErr != nil {
			return 0, fmt.Errorf("verify %s while reconciling %s: %w", rawdb.StageChainBlockExpiry, rawdb.StageSnapshotBuild, expErr)
		}
		if hasExp {
			if expCov := min(expBlock, height); expCov > restoredCeiling {
				restoredCeiling = expCov
			}
			var bestCut uint64
			if itErr := rawdb.IterateStateTxRangesByBlockRange(bc.db, 1, height, func(tr *rawdb.StateTxRange) (bool, error) {
				if tr == nil || tr.BlockNum == 0 || tr.BlockNum > height {
					return true, nil
				}
				canonHash, ok, hErr := lookupHash(tr.BlockNum)
				if hErr != nil {
					return false, hErr
				}
				if ok && canonHash == tr.BlockHash && tr.BlockNum > bestCut {
					bestCut = tr.BlockNum
				}
				return true, nil
			}); itErr != nil {
				return 0, fmt.Errorf("scan windowed restore cut while reconciling %s: %w", rawdb.StageSnapshotBuild, itErr)
			}
			if bestCut > restoredCeiling {
				restoredCeiling = bestCut
			}
		}
	}
	return restoredCeiling, nil
}

func copyScratchGenesisToDB(dst ethdb.KeyValueStore, scratch ethdb.Iteratee) error {
	batch := dst.NewBatch()
	defer batch.Close()
	it := scratch.NewIterator(nil, nil)
	for it.Next() {
		if err := batch.Put(it.Key(), it.Value()); err != nil {
			it.Release()
			return err
		}
	}
	err := it.Error()
	it.Release()
	if err != nil {
		return err
	}
	return batch.Write()
}

func preflightStoredReplayRange(db *rawdb.ChainDB, current *types.Block, targetHeight uint64, targetHash tcommon.Hash) error {
	if db == nil {
		return errors.New("missing chain database")
	}
	if current == nil {
		return errors.New("current block is nil")
	}
	prevHash := current.Hash()
	for n := current.Number() + 1; n <= targetHeight; n++ {
		raw, ok, err := rawdb.ReadBlockRawStrict(db, n)
		if err != nil {
			return fmt.Errorf("read block %d: %w", n, err)
		}
		if !ok {
			return fmt.Errorf("block %d not found", n)
		}
		id, parentHash, err := types.BlockHeaderSummaryFromRaw(raw)
		if err != nil {
			block := rawdb.ReadStoredBlockForReplay(db, n)
			if block == nil {
				return fmt.Errorf("decode block %d: %w", n, err)
			}
			id = types.BlockID{Num: block.Number(), Hash: block.Hash()}
			parentHash = block.ParentHash()
		}
		if id.Num != n {
			return fmt.Errorf("block %d has number %d, want %d", n, id.Num, n)
		}
		if parentHash != prevHash {
			return fmt.Errorf("block %d parent mismatch: have %x want %x", n, parentHash, prevHash)
		}
		prevHash = id.Hash
	}
	if prevHash != targetHash {
		return fmt.Errorf("target block hash changed during preflight: %x != %x", prevHash, targetHash)
	}
	return nil
}

// preflightRestartSyncAncientBounds fails closed before any mutable state or
// crash-guard marker is written if rewinding to height would cross expired
// block history or immutable ancient V2 / tail boundaries.
func preflightRestartSyncAncientBounds(lowestBlock uint64, ancient any, height uint64) error {
	if lowestBlock > 0 && height < lowestBlock {
		return fmt.Errorf("target height %d is below lowest retained block %d (expired block history)", height, lowestBlock)
	}
	if ancient == nil {
		return nil
	}
	targetAncientHead := height + 1
	if v2, ok := ancient.(interface{ V2Coverage() uint64 }); ok {
		if cov := v2.V2Coverage(); cov > 0 && height < cov-1 {
			return fmt.Errorf("target height %d requires ancient head %d below immutable V2 coverage %d (minimum rewind height %d)", height, targetAncientHead, cov, cov-1)
		}
	}
	if tailer, ok := ancient.(interface{ Tail() (uint64, error) }); ok {
		tail, err := tailer.Tail()
		if err != nil {
			return fmt.Errorf("read ancient tail: %w", err)
		}
		if tail > 0 && height < tail {
			return fmt.Errorf("target height %d is below ancient tail %d (minimum rewind height %d)", height, tail, tail)
		}
	}
	return nil
}

// preflightRestartSyncBlocks proves that the complete canonical replay input
// exists and forms one parent-linked chain. The digest is persisted with a
// staging RESETTING intent when that protocol is enabled; it also prevents a
// non-staging reset from first discovering a missing body after destruction.
func preflightRestartSyncBlocks(db *rawdb.ChainDB, height uint64, targetHash tcommon.Hash) ([32]byte, error) {
	var digest [32]byte
	if db == nil {
		return digest, errors.New("missing chain database")
	}
	h := sha256.New()
	var previous tcommon.Hash
	var heightRaw [8]byte
	for number := uint64(0); ; number++ {
		block, err := readRestartSyncBlock(db, number, fmt.Sprintf("canonical block %d not found", number))
		if err != nil {
			return digest, err
		}
		if number != 0 && block.ParentHash() != previous {
			return digest, fmt.Errorf("block %d parent mismatch during replay preflight", number)
		}
		previous = block.Hash()
		binary.BigEndian.PutUint64(heightRaw[:], number)
		_, _ = h.Write(heightRaw[:])
		_, _ = h.Write(previous[:])
		if number == height {
			break
		}
	}
	if previous != targetHash {
		return digest, fmt.Errorf("target block hash changed during replay preflight: %x != %x", previous, targetHash)
	}
	copy(digest[:], h.Sum(nil))
	return digest, nil
}

// canIncrementalUnwind reports whether RestartSyncFromHeight can rewind to
// height by inverse-delta commitment unwind instead of reset+replay.
//
// Requires changeset coverage for every block in (height, currentHead] (i.e.
// the window has not been pruned). The proxy: if height+1's StateTxRange row is
// present, pruning has not yet reached height+1, and — since pruning proceeds
// oldest-first — the entire window [height+1, currentHead] is covered. Normal
// imports only write these rows when HistoryEnabled is true, but the gate checks
// the data rather than the current config so restart can use an existing history
// window if the flag changed between runs.
//
// The current-cycle reward accumulator is intentionally non-rooted and not part
// of commitment changesets. A same-cycle rewind reverses its per-block voter
// rewards explicitly; a range crossing a maintenance boundary falls back to
// reset+replay because maintenance flushes and resets the accumulator.
//
// This is a pure optimization gate: false forces the always-correct reset+replay.
type rewindColdHistoryReader interface {
	StateTxRangeForBlockContext(ctx context.Context, blockNum uint64) (*rawdb.StateTxRange, bool, error)
	CoveredStateDomainChangeTxRange(fromTxNum, toTxNum uint64) (uint64, bool, error)
	IterateStateDomainChanges(fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error
}

type chainBlockHistorySource struct {
	buffer  *blockbuffer.Buffer
	sv      *archivejournal.StateView
	snapMgr rewindColdHistoryReader
	hotDB   ethdb.KeyValueReader
}

func (bc *BlockChain) openStateBlockHistorySource(maxBlock uint64) (*chainBlockHistorySource, func()) {
	if bc == nil || bc.archiveJournal == nil {
		return nil, func() {}
	}
	sv, release := bc.archiveJournal.PinStateView(maxBlock)
	var coldSrc rewindColdHistoryReader
	if mgr := bc.rewindSnapshotManager(); mgr != nil {
		coldSrc = mgr
	}
	return &chainBlockHistorySource{
		buffer:  bc.buffer,
		sv:      sv,
		snapMgr: coldSrc,
		hotDB:   bc.db,
	}, release
}

func (s *chainBlockHistorySource) ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if s == nil {
		return nil, false, nil
	}
	if s.buffer != nil {
		if lh, ok := s.buffer.LayerHistoryByBlock(blockNum); ok && lh.HasState() {
			if tr, ok := lh.TxRange(); ok {
				return tr, true, nil
			}
		}
	}
	if s.sv != nil {
		if tr, ok, err := s.sv.ReadStateTxRange(blockNum); err != nil {
			return nil, false, err
		} else if ok && tr != nil {
			return tr, true, nil
		}
	}
	if s.snapMgr != nil {
		if tr, ok, err := s.snapMgr.StateTxRangeForBlockContext(context.Background(), blockNum); err != nil {
			return nil, false, err
		} else if ok && tr != nil {
			return tr, true, nil
		}
	}
	if s.hotDB != nil {
		if tr, ok, err := rawdb.ReadStateTxRange(s.hotDB, blockNum); err != nil {
			return nil, false, err
		} else if ok && tr != nil {
			return tr, true, nil
		}
	}
	return nil, false, nil
}

func (s *chainBlockHistorySource) IterateBlockStateChanges(blockNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if s == nil {
		return fmt.Errorf("unwind history: nil state block history source")
	}
	if s.buffer != nil {
		if lh, ok := s.buffer.LayerHistoryByBlock(blockNum); ok && lh.HasState() {
			return lh.IterateStateChanges(fn)
		}
	}
	if s.sv != nil {
		if _, ok, err := s.sv.ReadStateTxRange(blockNum); err != nil {
			return err
		} else if ok {
			return s.sv.IterateBlockChanges(blockNum, fn)
		}
	}
	if s.snapMgr != nil {
		tr, ok, err := s.snapMgr.StateTxRangeForBlockContext(context.Background(), blockNum)
		if err != nil {
			return err
		}
		if !ok || tr == nil {
			return fmt.Errorf("unwind history: block %d state tx range missing in journal and cold snapshots", blockNum)
		}
		if tr.BeginTxNum == 0 || tr.EndTxNum < tr.BeginTxNum {
			return nil
		}
		covered, hasCov, err := s.snapMgr.CoveredStateDomainChangeTxRange(tr.BeginTxNum, tr.EndTxNum)
		if err != nil {
			return err
		}
		if !hasCov || covered < tr.EndTxNum {
			return fmt.Errorf("unwind history: cold snapshot state coverage %d < block %d end tx %d", covered, blockNum, tr.EndTxNum)
		}
		return s.snapMgr.IterateStateDomainChanges(tr.BeginTxNum, tr.EndTxNum, func(ch *rawdb.StateDomainChange) (bool, error) {
			if ch == nil || ch.BlockNum != blockNum {
				return true, nil
			}
			return fn(ch)
		})
	}
	return fmt.Errorf("unwind history: block %d missing from state history source", blockNum)
}

func (s *chainBlockHistorySource) hasCoverage(fromBlock, toBlock uint64) bool {
	if s == nil || fromBlock > toBlock {
		return false
	}
	// Peel off top blocks covered by unsolidified blockbuffer layers.
	remEnd := toBlock
	if s.buffer != nil {
		for remEnd >= fromBlock {
			lh, ok := s.buffer.LayerHistoryByBlock(remEnd)
			if !ok || !lh.HasState() {
				break
			}
			if remEnd == 0 {
				return true
			}
			remEnd--
		}
		if remEnd < fromBlock {
			return true
		}
	}
	// Peel off contiguous range covered by pinned ArchiveJournal StateView.
	if s.sv != nil {
		jFrom, jTo, ok := s.sv.Bounds()
		if ok && remEnd <= jTo && remEnd >= jFrom {
			startCheck := max(fromBlock, jFrom)
			for n := startCheck; n <= remEnd; n++ {
				if _, ok, err := s.sv.ReadStateTxRange(n); err != nil || !ok {
					return false
				}
			}
			if startCheck == fromBlock {
				return true
			}
			remEnd = startCheck - 1
		}
	}
	// Remaining bottom prefix [fromBlock, remEnd] must be covered by Cold V7.
	if s.snapMgr == nil {
		return false
	}
	firstTr, ok1, err1 := s.snapMgr.StateTxRangeForBlockContext(context.Background(), fromBlock)
	if err1 != nil || !ok1 || firstTr == nil {
		return false
	}
	lastTr, ok2, err2 := s.snapMgr.StateTxRangeForBlockContext(context.Background(), remEnd)
	if err2 != nil || !ok2 || lastTr == nil {
		return false
	}
	if lastTr.EndTxNum == 0 {
		return true
	}
	startTx := firstTr.BeginTxNum
	if startTx == 0 {
		// Scan forward in [fromBlock+1, remEnd] for the first non-empty block
		// with BeginTxNum > 0 rather than skipping cold coverage verification.
		foundStart := false
		for n := fromBlock + 1; n <= remEnd; n++ {
			tr, ok, err := s.snapMgr.StateTxRangeForBlockContext(context.Background(), n)
			if err != nil || !ok || tr == nil {
				return false
			}
			if tr.BeginTxNum > 0 {
				startTx = tr.BeginTxNum
				foundStart = true
				break
			}
		}
		if !foundStart {
			return false
		}
	}
	if lastTr.EndTxNum < startTx {
		return false
	}
	covered, hasCov, err := s.snapMgr.CoveredStateDomainChangeTxRange(startTx, lastTr.EndTxNum)
	return err == nil && hasCov && covered >= lastTr.EndTxNum
}

type unwindHistoryStore struct {
	*blockbuffer.Buffer
	src rawdb.StateBlockHistorySource
}

func (u unwindHistoryStore) ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return u.src.ReadStateTxRange(blockNum)
}

func (u unwindHistoryStore) IterateBlockStateChanges(blockNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return u.src.IterateBlockStateChanges(blockNum, fn)
}

func (bc *BlockChain) canIncrementalUnwind(height, currentHead uint64) bool {
	if err := bc.preflightColdRewind(height, nil); err != nil {
		return false
	}
	if height >= currentHead {
		return false // nothing to unwind, or invalid
	}
	if bc.archiveJournal != nil {
		src, release := bc.openStateBlockHistorySource(currentHead)
		defer release()
		if height > 0 {
			if _, ok, err := src.ReadStateTxRange(height); err != nil || !ok {
				return false
			}
		}
		if !src.hasCoverage(height+1, currentHead) {
			return false
		}
		return bc.canIncrementalUnwindCycleRewards(height, currentHead)
	}
	// Use height+1's StateTxRange as a coverage proxy. Pruning deletes both the
	// tx-range and its corresponding changeset rows together, so if the tx-range
	// for height+1 is present the changeset window is intact. For non-genesis
	// rewind targets, also require height's own StateTxRange so unwinding sets
	// the exact target HEAD.TxNum and leaves HEAD's cut intact for startup.
	nextRange, ok, err := rawdb.ReadStateTxRange(bc.db, height+1)
	if err != nil || !ok {
		return false
	}
	if prunedTx, hasPrune, pruneErr := rawdb.ReadStageProgress(bc.db, rawdb.StageSnapshotHotPrune); pruneErr != nil || (hasPrune && nextRange.EndTxNum <= prunedTx) {
		return false
	}
	if height > 0 {
		if _, ok, err := rawdb.ReadStateTxRange(bc.db, height); err != nil || !ok {
			return false
		}
	}
	return bc.canIncrementalUnwindCycleRewards(height, currentHead)
}

// walkUnwindStates builds historical latest views by applying owned before-images
// to one disposable overlay. A root alone is not an historical state reader.
func (bc *BlockChain) walkUnwindStates(height, currentHead uint64, visit func(uint64, *types.Block, *state.StateDB, *blockbuffer.Buffer) error) error {
	var (
		histSrc     *chainBlockHistorySource
		releaseHist = func() {}
	)
	if bc.archiveJournal != nil {
		histSrc, releaseHist = bc.openStateBlockHistorySource(currentHead)
	}
	defer releaseHist()
	view := blockbuffer.New(bc.buffer)
	view.SetBaseReadCacheSize(0)
	view.BeginBlock(tcommon.Hash{}, currentHead)
	defer view.Discard()
	for n := currentHead; ; n-- {
		block, err := readRestartSyncBlock(bc.chaindb, n, fmt.Sprintf("unwind state block %d missing", n))
		if err != nil {
			return err
		}
		root, err := readRestartSyncStateRoot(bc.chaindb, block)
		if err != nil {
			return err
		}
		db, err := bc.openState(root)
		if err != nil {
			return err
		}
		db.SetAccountKVIndexStore(view)
		db.SetStateCodeReader(view)
		if err = visit(n, block, db, view); err != nil {
			return err
		}
		if err = db.Error(); err != nil {
			return fmt.Errorf("read historical source at block %d: %w", n, err)
		}
		if n == height {
			return nil
		}
		if histSrc != nil {
			_, err = rawdb.CollectStateUnwindFromSource(view, histSrc, n, n-1)
		} else {
			_, err = rawdb.CollectStateUnwind(view, n, n-1)
		}
		if err != nil {
			return err
		}
	}
}

// Rewinding retires entire segments. Verify that the retained prefix
// survives in hot storage before permitting a cut through a cold extent.
func (bc *BlockChain) preflightColdRewind(height uint64, ancient rawdb.AncientWriter) error {
	mgr := bc.rewindSnapshotManager()
	if mgr == nil {
		return nil
	}
	var cov uint64
	for _, r := range []any{bc.chaindb.AncientReader, ancient} {
		if v, ok := r.(interface{ V2Coverage() uint64 }); ok {
			cov = max(cov, v.V2Coverage())
		}
	}
	tx, known := bc.resolveRewindTargetTxNum(height)
	if err := mgr.PreflightRewindManifestProgress(height, cov, tx, known); err != nil {
		return err
	}
	manifest := mgr.Manifest()
	if manifest == nil || height == 0 {
		return nil
	}
	for _, seg := range manifest.Segments {
		from, to := seg.FromTxNum, seg.ToTxNum
		gap := func() error {
			return fmt.Errorf("cannot rewind to block %d inside %s segment [%d,%d] without retained hot prefix", height, seg.Kind, from, to)
		}
		switch seg.Kind {
		case snapshots.SegmentHistory:
			if seg.NormalizedDataset() != snapshots.SegmentDatasetStateDomainChange {
				continue
			}
			if known && (from > tx || to <= tx) {
				continue
			}
			if bc.archiveJournal != nil {
				lo, hi, ok := uint64(0), uint64(0), false
				if bc.buffer != nil {
					sv, rel := bc.buffer.NewHotHistoryView(height)
					lo, hi, ok = sv.Bounds()
					rel()
				} else {
					sv, rel := bc.archiveJournal.PinStateView(height)
					lo, hi, ok = sv.Bounds()
					rel()
				}
				if ok && hi >= height {
					if lo <= 1 {
						continue
					}
					if end, ok := bc.resolveRewindTargetTxNum(lo - 1); ok && from > end {
						continue
					}
				}
			}
			// Legacy hot history is block keyed. Check all ranges back to the
			// first retained transaction of the straddling segment.
			if !known {
				return gap()
			}
			for n := height; n > 0; n-- {
				tr, ok, err := rawdb.ReadStateTxRange(bc.db, n)
				if err != nil {
					return err
				}
				if !ok || tr == nil {
					return gap()
				}
				if tr.BeginTxNum <= from {
					break
				}
			}
		case snapshots.SegmentCallTraceIndex:
			if from > height || to <= height {
				continue
			}
			if bc.archiveJournal != nil {
				lo, hi, ok := uint64(0), uint64(0), false
				if bc.buffer != nil {
					cv, rel := bc.buffer.PinCallTraceSnapshot(height)
					lo, hi, ok = cv.Bounds()
					rel()
				} else {
					cv, rel := bc.archiveJournal.PinCallTraceView(height)
					lo, hi, ok = cv.Bounds()
					rel()
				}
				if ok && hi >= height && lo <= max(from, 1) {
					continue
				}
			}
			if n, ok, err := rawdb.ReadStageProgress(bc.db, rawdb.StageCallTraceHotPrune); err != nil {
				return err
			} else if ok && n >= from {
				return gap()
			}
			for n := max(from, 1); n <= height; n++ {
				if _, ok, err := rawdb.ReadCallTraceBlock(bc.db, n); err != nil {
					return err
				} else if !ok {
					return gap()
				}
			}
		case snapshots.SegmentSectionBloom:
			if from > height || to <= height {
				continue
			}
			if n, ok, err := rawdb.ReadStageProgress(bc.db, rawdb.StageSnapshotSectionBloomPrune); err != nil {
				return err
			} else if ok && n >= from {
				return gap()
			}
			rowErr := mgr.IterateSectionBloomRows(from/rawdb.SectionBloomBlockPerSection, height/rawdb.SectionBloomBlockPerSection, func(section, bit uint64, _ []byte) error {
				_, found, err := rawdb.ReadSectionBloomStrict(bc.db, section, bit)
				if err != nil {
					return err
				}
				if !found {
					return gap()
				}
				return nil
			})
			if rowErr != nil {
				return rowErr
			}
		case snapshots.SegmentBalanceTrace, snapshots.SegmentChainFreezer, snapshots.SegmentChainIndex:
			if from > height || to <= height {
				continue
			}
			stage := rawdb.StageSnapshotChainLookupPrune
			if seg.Kind == snapshots.SegmentBalanceTrace {
				stage = rawdb.StageSnapshotBalanceTracePrune
			}
			if n, ok, err := rawdb.ReadStageProgress(bc.db, stage); err != nil {
				return err
			} else if ok && n >= from {
				return gap()
			}
			if seg.Kind != snapshots.SegmentBalanceTrace && from < cov {
				return gap()
			}
			// A progress row can be absent after a restore. Check hot-only
			// readers, otherwise the retiring segment could prove itself.
			hot := rawdb.NewChainDB(bc.db, nil)
			if n, ok, err := rawdb.ReadStageProgress(bc.db, rawdb.StageCallTraceHotPrune); err != nil {
				return err
			} else if ok && n >= from {
				return gap()
			}
			for n := max(from, 1); n <= height; n++ {
				if seg.Kind == snapshots.SegmentBalanceTrace {
					if _, found, err := rawdb.ReadBlockBalanceTraceStrict(bc.db, int64(n)); err != nil {
						return err
					} else if !found {
						return gap()
					}
					continue
				}
				blk, found, err := rawdb.ReadBlockStrict(hot, n)
				if err != nil {
					return err
				}
				if !found || blk == nil {
					return gap()
				}
				if seg.Kind == snapshots.SegmentChainFreezer {
					if len(blk.Transactions()) != 0 {
						if _, found, err := rawdb.ReadTransactionInfosByBlockStrict(hot, n); err != nil {
							return err
						} else if !found {
							return gap()
						}
					}
					continue
				}
				if num, found, err := rawdb.ReadBlockNumberStrict(hot, blk.Hash()); err != nil {
					return err
				} else if !found || num != n {
					return gap()
				}
				for _, tx := range blk.Transactions() {
					h := tx.Hash()
					num, found, err := rawdb.ReadHotTransactionIndexStrict(bc.db, h[:])
					if err != nil {
						return err
					}
					if !found || num != n {
						return gap()
					}
				}
			}
		}
	}
	return nil
}

func (bc *BlockChain) rewindSnapshotManager() *snapshots.Manager {
	if bc == nil {
		return nil
	}
	if mgr, ok := bc.stateCodeColdHistory.(*snapshots.Manager); ok && mgr != nil {
		return mgr
	}
	if bc.chaindb != nil {
		if mgr, ok := bc.chaindb.CallTraceColdReader().(*snapshots.Manager); ok && mgr != nil {
			return mgr
		}
	}
	return nil
}

func (bc *BlockChain) resolveRewindTargetTxNum(height uint64) (uint64, bool) {
	if bc == nil {
		return 0, false
	}
	if height == 0 {
		return 0, true
	}
	if head, ok, err := rawdb.ReadStateCommitmentHead(bc.db); err == nil && ok && head.BlockNum == height {
		return head.TxNum, true
	}
	if bc.archiveJournal != nil {
		src, release := bc.openStateBlockHistorySource(height)
		tr, ok, err := src.ReadStateTxRange(height)
		release()
		if err == nil && ok && tr != nil {
			return tr.EndTxNum, true
		}
	}
	if txRow, ok, err := rawdb.ReadStateTxRange(bc.db, height); err == nil && ok {
		return txRow.EndTxNum, true
	}
	if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
		if coldRow, ok, err := snapMgr.StateTxRangeForBlockContext(context.Background(), height); err == nil && ok && coldRow != nil {
			return coldRow.EndTxNum, true
		}
	}
	return 0, false
}

func (bc *BlockChain) rewindColdSnapshotsToWithTxNum(height, maxTxNum uint64, hasMaxTxNum bool) error {
	snapMgr := bc.rewindSnapshotManager()
	if snapMgr == nil {
		return nil
	}
	if !hasMaxTxNum {
		maxTxNum, hasMaxTxNum = bc.resolveRewindTargetTxNum(height)
	}
	return snapMgr.RewindManifestAbove(height, maxTxNum, hasMaxTxNum)
}

func (bc *BlockChain) rewindColdSnapshotsTo(height uint64) error {
	maxTxNum, hasMaxTxNum := bc.resolveRewindTargetTxNum(height)
	return bc.rewindColdSnapshotsToWithTxNum(height, maxTxNum, hasMaxTxNum)
}

// canIncrementalUnwindCycleRewards reports whether the non-rooted pending
// reward accumulator can be reversed alongside the rooted commitment. A
// maintenance boundary flushes and resets the accumulator, so only a range
// wholly contained in one cycle is safe to unwind arithmetically.
func (bc *BlockChain) canIncrementalUnwindCycleRewards(height, currentHead uint64) bool {
	var cycle int64
	return bc.walkUnwindStates(height, currentHead, func(n uint64, _ *types.Block, db *state.StateDB, view *blockbuffer.Buffer) error {
		dp, err := state.LoadDynamicPropertiesStrict(view, db)
		if err != nil {
			return err
		}
		if err := db.Error(); err != nil {
			return err
		}
		observed := dp.CurrentCycleNumber()
		if n == currentHead {
			cycle = observed
		}
		if observed != cycle {
			return errors.New("unwind crosses a maintenance cycle")
		}
		if bc.cycleRewards != nil && len(bc.cycleRewards.rewards) != 0 && cycle != bc.cycleRewards.cycle {
			return errors.New("pending reward cycle differs from current state")
		}
		return nil
	}) == nil
}

// cycleRewardsAfterIncrementalUnwind reconstructs the pending accumulator at
// target height by subtracting the exact voter portions paid by each removed
// block. All inputs are read from that block's post-state: proposal parameters,
// witness votes, and brokerage therefore match the values used by applyBlock.
// The caller's same-cycle preflight rules out maintenance flush/reset semantics.
// This function is read-only so any unsupported or inconsistent range fails
// before incrementalUnwindTo mutates durable state.
func (bc *BlockChain) cycleRewardsAfterIncrementalUnwind(height, currentHead uint64) (cycleRewardAccumulatorSnapshot, error) {
	if bc.cycleRewards == nil || len(bc.cycleRewards.rewards) == 0 {
		return cycleRewardAccumulatorSnapshot{}, nil
	}

	acc := &cycleRewardAccumulator{
		cycle:   bc.cycleRewards.cycle,
		rewards: copyCycleRewardMap(bc.cycleRewards.rewards),
	}
	err := bc.walkUnwindStates(height, currentHead, func(n uint64, block *types.Block, statedb *state.StateDB, view *blockbuffer.Buffer) error {
		if n == height {
			return nil
		}
		dp, err := state.LoadDynamicPropertiesStrict(view, statedb)
		if err != nil {
			return err
		}
		cycle := dp.CurrentCycleNumber()
		if cycle != acc.cycle {
			return fmt.Errorf("cycle reward unwind: block %d cycle %d differs from pending cycle %d", n, cycle, acc.cycle)
		}
		if !dp.ChangeDelegation() {
			return fmt.Errorf("cycle reward unwind: block %d has pending rewards with change_delegation disabled", n)
		}

		witness := block.WitnessAddress()
		if witness == (tcommon.Address{}) {
			return fmt.Errorf("cycle reward unwind: block %d has no witness", n)
		}
		if err := subtractPendingVoterReward(acc, statedb, cycle, witness, dp.WitnessPayPerBlock()); err != nil {
			return fmt.Errorf("cycle reward unwind: block %d producer reward: %w", n, err)
		}

		set := buildStandbyWitnessPaySet(view, statedb, cycle, dp.ConsensusLogicOptimization())
		if err := subtractPendingStandbyRewards(acc, set, dp.Witness127PayPerBlock()); err != nil {
			return fmt.Errorf("cycle reward unwind: block %d standby reward: %w", n, err)
		}

		if dp.AllowTransactionFeePool() {
			infos := rawdb.ReadTransactionInfosByBlock(bc.chaindb, n)
			if len(infos) != len(block.Transactions()) {
				return fmt.Errorf("cycle reward unwind: block %d transaction infos=%d transactions=%d", n, len(infos), len(block.Transactions()))
			}
			var packingFee int64
			for _, info := range infos {
				if info != nil {
					packingFee += info.GetPackingFee()
				}
			}
			if err := subtractPendingVoterReward(acc, statedb, cycle, witness, packingFee); err != nil {
				return fmt.Errorf("cycle reward unwind: block %d fee reward: %w", n, err)
			}
		}
		return nil
	})
	if err != nil {
		return cycleRewardAccumulatorSnapshot{}, err
	}
	return acc.Snapshot(), nil
}

func subtractPendingVoterReward(acc *cycleRewardAccumulator, statedb *state.StateDB, cycle int64, addr tcommon.Address, amount int64) error {
	if amount <= 0 {
		return nil
	}
	brokerage := statedb.ReadCycleBrokerage(cycle, addr.Bytes())
	brokerageAmount := tcommon.JavaDoubleToInt64((float64(brokerage) / 100.0) * float64(amount))
	return subtractPendingCycleReward(acc, addr, amount-brokerageAmount)
}

func subtractPendingStandbyRewards(acc *cycleRewardAccumulator, set *standbyWitnessPaySet, totalPay int64) error {
	if totalPay <= 0 || set == nil || set.voteSum < 1 {
		return nil
	}
	eachVotePay := float64(totalPay) / float64(set.voteSum)
	for _, witness := range set.witnesses {
		pay := tcommon.JavaDoubleToInt64(float64(witness.votes) * eachVotePay)
		if pay <= 0 {
			continue
		}
		brokerageAmount := tcommon.JavaDoubleToInt64((float64(witness.brokerage) / 100.0) * float64(pay))
		if err := subtractPendingCycleReward(acc, witness.addr, pay-brokerageAmount); err != nil {
			return err
		}
	}
	return nil
}

func subtractPendingCycleReward(acc *cycleRewardAccumulator, addr tcommon.Address, amount int64) error {
	if amount <= 0 {
		return nil
	}
	current, ok := acc.rewards[addr]
	if !ok || current < amount {
		return fmt.Errorf("address %x pending reward %d is below removed amount %d", addr, current, amount)
	}
	if current == amount {
		delete(acc.rewards, addr)
	} else {
		acc.rewards[addr] = current - amount
	}
	return nil
}

// incrementalUnwindTo rewinds the chain to target.Number() from currentHead via
// inverse-delta commitment unwind. It is called only when canIncrementalUnwind
// returned true and leaves the chain in byte-equivalent end state to the
// reset+replay path, including restoring orphan-overwritten TAPOS ring slots to
// their canonical predecessors (with 65,536-slot wrap-around handling and
// explicit error propagation if a predecessor block hash is missing).
func (bc *BlockChain) incrementalUnwindTo(target *types.Block, currentHead uint64, ancient rawdb.AncientWriter, emit func(string, uint64)) (retErr error) {
	published := false
	defer func() {
		if published && retErr != nil {
			failedUnwindOwners.Store(reflect.ValueOf(bc.db), bc)
			failure := retErr
			bc.commitErr.CompareAndSwap(nil, &failure)
		}
	}()
	height := target.Number()
	if err := preflightRestartSyncAncientBounds(bc.LowestBlockNum(), ancient, height); err != nil {
		return err
	}
	if err := preflightRestartSyncAncientBounds(0, bc.chaindb.AncientReader, height); err != nil {
		return err
	}
	rewoundCycleRewards, err := bc.cycleRewardsAfterIncrementalUnwind(height, currentHead)
	if err != nil {
		return err
	}

	// 1. Flush all buffered layers to disk so UnwindCommitment operates on one
	//    consistent store. WaitForFlushSettled was called by the caller; the
	//    buffer.Discard in the caller has NOT been called yet on the incremental
	//    path, so we do it here after flushing.
	if err := bc.buffer.Flush(bc.db); err != nil {
		return fmt.Errorf("flush buffer before unwind: %w", err)
	}
	bc.buffer.Discard()

	// 3. Collect the orphaned blocks (height, currentHead] — needed for flat
	//    delete and total-tx-count subtraction. Iterate descending for safety.
	orphans := make([]*types.Block, 0, currentHead-height)
	for n := currentHead; n > height; n-- {
		b, err := readRestartSyncBlock(bc.chaindb, n, fmt.Sprintf("block %d missing during unwind", n))
		if err != nil {
			return err
		}
		orphans = append(orphans, b)
	}

	// 4. Inverse-delta unwind of latest tables + staged commitment branches.
	emit("unwind", height)
	expectedRoot, err := readRestartSyncStateRoot(bc.chaindb, target)
	if err != nil {
		return err
	}
	head, present, err := rawdb.ReadStateCommitmentHead(bc.db)
	if err != nil {
		return err
	}
	if !present || head.BlockNum != currentHead {
		return rawdb.ErrStateCommitmentHead
	}
	targetTx := uint64(0)
	hasTargetTx := height == 0
	var (
		histSrc     *chainBlockHistorySource
		releaseHist = func() {}
	)
	if bc.archiveJournal != nil {
		histSrc, releaseHist = bc.openStateBlockHistorySource(currentHead)
		if height > 0 {
			if tr, present, err := histSrc.ReadStateTxRange(height); err != nil {
				releaseHist()
				return err
			} else if present && tr != nil {
				targetTx = tr.EndTxNum
				hasTargetTx = true
			}
		}
	} else {
		if tr, present, err := rawdb.ReadStateTxRange(bc.db, height); err != nil {
			return err
		} else if present {
			targetTx = tr.EndTxNum
			hasTargetTx = true
		}
	}
	transition := blockbuffer.New(bc.db)
	transition.SetBaseReadCacheSize(0)
	transition.BeginBlock(target.Hash(), height)
	var unwindStore rawdb.StateUnwindStore = transition
	if histSrc != nil {
		unwindStore = unwindHistoryStore{Buffer: transition, src: histSrc}
	}
	if _, err = domains.UnwindMuHashCommitment(unwindStore, domains.CommitmentIdentity{BlockNum: head.BlockNum, BlockHash: head.BlockHash, ParentHash: head.ParentHash, TxNum: head.TxNum}, domains.CommitmentIdentity{BlockNum: height, BlockHash: target.Hash(), ParentHash: target.ParentHash(), TxNum: targetTx}, expectedRoot); err != nil {
		releaseHist()
		return fmt.Errorf("commitment unwind %d->%d: %w", currentHead, height, err)
	}
	// Release pinned ArchiveJournal StateView before any TruncateTo below so
	// truncated/unlinked extents have zero active reader refcounts.
	releaseHist()
	if err := writeHeadHashChecked(transition, target.Hash()); err != nil {
		return err
	}
	if err = rawdb.WriteCanonicalStageProgressWithHash(transition, height, target.Hash()); err != nil {
		return err
	}
	// Consensus-relevant current mirrors and rewards share the exact source cut.
	if err = rewoundCycleRewards.Write(transition); err != nil {
		return err
	}
	var totalRemoved int64
	for _, orphan := range orphans {
		totalRemoved += int64(len(orphan.Transactions()))
	}
	total, _, err := rawdb.ReadTotalTransactionCountStrict(bc.db)
	if err != nil {
		return err
	}
	rawdb.WriteTotalTransactionCount(transition, total-totalRemoved)
	rewoundState, err := bc.openState(expectedRoot)
	if err != nil {
		return err
	}
	rewoundState.SetAccountKVIndexStore(transition)
	rewoundDP, err := state.LoadDynamicPropertiesStrict(transition, rewoundState)
	if err != nil {
		return err
	}
	if _, err = rawdb.DeleteSrSignDataAbove(bc.db, transition, rewoundDP.NextMaintenanceTime()); err != nil {
		return err
	}
	solidifiedAtRewind, err := bc.solidifiedBlockAtRewindHeight(rewoundState, rewoundDP, height)
	if err != nil {
		return err
	}
	if _, _, err := rawdb.ReadLatestPbftBlockNumStrict(bc.db); err != nil {
		return err
	}
	if err = rawdb.ClampLatestPbftBlockNum(bc.db, transition, int64(height)); err != nil {
		return err
	}
	rewoundDP.SetLatestBlockHeaderNumber(int64(height))
	rewoundDP.SetLatestBlockHeaderTimestamp(target.Timestamp())
	rewoundDP.SetLatestBlockHeaderHash(target.Hash())
	rewoundDP.SetLatestSolidifiedBlockNum(solidifiedAtRewind)
	rewoundDP.Flush(transition)
	if err = rewoundState.Error(); err != nil {
		return err
	}
	if err := clampDerivedStages(bc.db, transition, height, target.Hash()); err != nil {
		return err
	}
	hotCallTraceMeta, hasHotCallTrace, err := rawdb.ReadCallTraceHotCoverage(bc.db)
	if err != nil {
		return err
	}
	if hasHotCallTrace && (hotCallTraceMeta.FromBlock > height || (hotCallTraceMeta.FromBlock == height && hotCallTraceMeta.FromHash != target.Hash())) {
		if err = rawdb.DeleteCallTraceHotCoverage(transition); err != nil {
			return err
		}
	}
	var (
		needDeleteCallTracePostings = currentHead > height
		callTraceRewindEpoch        = rawdb.CallTracePostingEpoch(height)
	)
	epochStart := callTraceRewindEpoch * rawdb.CallTracePostingEpochBlocks
	if ctRow, present, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageCallTraceIndex); err != nil {
		return err
	} else if present && (ctRow.BlockNum > height || (needDeleteCallTracePostings && ctRow.BlockNum >= epochStart) || (ctRow.BlockNum == height && ctRow.HasBlockHash && ctRow.BlockHash != target.Hash())) {
		needDeleteCallTracePostings = true
		if callTraceRewindEpoch == 0 || (hasHotCallTrace && hotCallTraceMeta.FromBlock > epochStart-1) {
			if err = rawdb.DeleteStageProgress(transition, rawdb.StageCallTraceIndex); err != nil {
				return err
			}
		} else {
			prevEpochEnd := callTraceRewindEpoch*rawdb.CallTracePostingEpochBlocks - 1
			prevHash, hasPrevHash, err := rawdb.ReadBlockHashByNumberStrict(bc.chaindb, prevEpochEnd)
			if err != nil {
				return err
			}
			if hasPrevHash {
				if err = rawdb.WriteStageProgressWithHash(transition, rawdb.StageCallTraceIndex, prevEpochEnd, prevHash); err != nil {
					return err
				}
			} else {
				if err = rawdb.WriteStageProgress(transition, rawdb.StageCallTraceIndex, prevEpochEnd); err != nil {
					return err
				}
			}
		}
	}
	if skipped, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(bc.db); err != nil {
		return err
	} else if hasSkipped && skipped > height {
		if height == 0 {
			if err = rawdb.DeleteStateHistoryIndexSkippedThrough(transition); err != nil {
				return err
			}
		} else {
			if err = rawdb.WriteStateHistoryIndexSkippedThrough(transition, height); err != nil {
				return err
			}
		}
	}
	if txPrune, present, err := rawdb.ReadStageProgress(bc.db, rawdb.StageFreezerTxIndexPrune); err != nil {
		return err
	} else if present && txPrune > height+1 {
		if err = rawdb.WriteStageProgress(transition, rawdb.StageFreezerTxIndexPrune, height+1); err != nil {
			return err
		}
	}
	// Restore each orphan-overwritten TAPOS ring slot to its last canonical
	// value at the target, including wrap-around, before publishing the cut.
	seenSlots := make(map[uint64]struct{}, len(orphans))
	for _, orphan := range orphans {
		slot := orphan.Number() & 0xffff
		if _, seen := seenSlots[slot]; seen {
			continue
		}
		seenSlots[slot] = struct{}{}
		if height < slot {
			if err = transition.Delete(rawdb.TaposRefStorageKey(slot)); err != nil {
				return err
			}
			continue
		}
		n := height - ((height - slot) & 0xffff)
		hash, present, err := rawdb.ReadBlockHashByNumberStrict(bc.chaindb, n)
		if err != nil {
			return err
		}
		if !present {
			return fmt.Errorf("TAPOS predecessor block %d missing", n)
		}
		if err = rawdb.WriteTaposRef(transition, n, hash); err != nil {
			return err
		}
	}
	if err = rawdb.WriteStateCommitmentUnwindCleanup(transition, currentHead, height); err != nil {
		return err
	}
	transition.CommitBlock()
	// A backend may commit then lose the acknowledgement; never resume live
	// execution after an attempted publication reports an error.
	published = true
	if err = transition.Flush(bc.db); err != nil {
		return fmt.Errorf("atomic inverse source/HEAD publication: %w", err)
	}
	if err = syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("sync inverse source/HEAD publication: %w", err)
	}

	if bc.unwindCleanupTestHook != nil {
		if err = bc.unwindCleanupTestHook(); err != nil {
			return err
		}
	}

	// Source HEAD is now durable at target; later maintenance failure is fatal,
	// and restart selects this target cut rather than orphaned body metadata.
	// 2. Truncate ancient store if present (same as reset+replay path).
	if err := bc.completeUnwindCleanup(target, currentHead, targetTx, hasTargetTx, ancient, orphans, emit); err != nil {
		return err
	}
	if err := bc.resetRuntimeStateLocked(target, expectedRoot); err != nil {
		return err
	}
	return nil
}

func readRestartSyncBlock(chain *rawdb.ChainDB, number uint64, missing string) (*types.Block, error) {
	block, ok, err := rawdb.ReadBlockStrict(chain, number)
	if err != nil {
		return nil, fmt.Errorf("read block %d: %w", number, err)
	}
	if !ok {
		return nil, errors.New(missing)
	}
	return block, nil
}

func readRestartSyncStateRoot(chain *rawdb.ChainDB, block *types.Block) (tcommon.Hash, error) {
	root, present, err := rawdb.ReadBlockStateRootStrict(chain, block.Hash())
	if err != nil {
		return tcommon.Hash{}, fmt.Errorf("read state root for block %d (%x): %w", block.Number(), block.Hash(), err)
	}
	if !present && block.Number() == 0 {
		root, present, err = rawdb.ReadGenesisStateRootStrict(chain)
		if err != nil {
			return tcommon.Hash{}, err
		}
	}
	if !present {
		return tcommon.Hash{}, fmt.Errorf("state root missing for block %d", block.Number())
	}
	return root, nil
}

func (bc *BlockChain) rewriteDerivedDynPropsAtHead(head *types.Block, root tcommon.Hash) error {
	if head == nil {
		return errors.New("head is nil")
	}
	statedb, err := bc.openState(root)
	if err != nil {
		return fmt.Errorf("open head state %x: %w", root, err)
	}
	dp, err := state.LoadDynamicPropertiesStrict(bc.db, statedb)
	if err != nil {
		return err
	}
	dp.SetLatestBlockHeaderNumber(int64(head.Number()))
	dp.SetLatestBlockHeaderTimestamp(head.Timestamp())
	dp.SetLatestBlockHeaderHash(head.Hash())

	// latest_solidified_block_num is a derived runtime mirror. Recompute from
	// the rewound rooted witness cursors and preserve monotonic pre-maintenance
	// solidified progress across witness-set rotations using canonical headers
	// at or below head.Number().
	solid, err := bc.solidifiedBlockAtRewindHeight(statedb, dp, head.Number())
	if err != nil {
		return err
	}
	dp.SetLatestSolidifiedBlockNum(solid)
	dp.Flush(bc.db)
	return nil
}

func (bc *BlockChain) solidifiedBlockAtRewindHeight(statedb *state.StateDB, dp *state.DynamicProperties, height uint64) (int64, error) {
	cur := solidifiedBlockFromRootedWitnessState(statedb)
	if statedb != nil && statedb.Error() != nil {
		return 0, statedb.Error()
	}
	if bc == nil || bc.chaindb == nil || dp == nil || height == 0 {
		return cur, nil
	}
	// If a maintenance rotation introduced new active witnesses whose rooted
	// LatestBlockNum has not yet overtaken the previous epoch's solidified
	// watermark, recover the monotonic lower bound from canonical headers
	// preceding the last maintenance boundary <= height (never reading orphan
	// blocks above height, so the result can never exceed the true historical
	// latest_solidified_block_num at height).
	prevActive := rawdb.ReadPreviousShuffledWitnesses(bc.db)
	interval := dp.MaintenanceTimeInterval()
	nextMaint := dp.NextMaintenanceTime()
	if len(prevActive) == 0 || interval <= 0 || nextMaint <= interval {
		return cur, nil
	}
	prevBoundaryTime := nextMaint - interval
	// Walk backward from height to locate the most recent maintenance block M <= height.
	const maxMaintWalk = 32768
	lowest := bc.LowestBlockNum()
	maintNum := uint64(0)
	for steps := 0; steps < maxMaintWalk && height > uint64(steps); steps++ {
		num := height - uint64(steps)
		if num < lowest {
			break
		}
		blk, ok, err := rawdb.ReadBlockStrict(bc.chaindb, num)
		if err != nil {
			return 0, err
		}
		if !ok || blk == nil {
			return 0, fmt.Errorf("solidification: missing canonical block %d", num)
		}
		if blk.Timestamp() < prevBoundaryTime {
			maintNum = num + 1
			break
		}
	}
	if maintNum <= 1 || maintNum > height {
		return cur, nil
	}
	// Collect each previous-epoch active witness's latest canonical block <= maintNum-1.
	prevSet := make(map[tcommon.Address]int64, len(prevActive))
	for _, addr := range prevActive {
		prevSet[addr] = 0
	}
	remaining := len(prevSet)
	const maxPreMaintWalk = 16384
	for steps := uint64(0); steps < maxPreMaintWalk && maintNum-1 >= steps+1 && remaining > 0; steps++ {
		num := (maintNum - 1) - steps
		if num < lowest {
			break
		}
		blk, ok, err := rawdb.ReadBlockStrict(bc.chaindb, num)
		if err != nil {
			return 0, err
		}
		if !ok || blk == nil {
			return 0, fmt.Errorf("solidification: missing canonical block %d", num)
		}
		w := blk.WitnessAddress()
		if prev, wanted := prevSet[w]; wanted && prev == 0 {
			prevSet[w] = int64(num)
			remaining--
		}
	}
	nums := make([]int64, 0, len(prevActive))
	for _, addr := range prevActive {
		nums = append(nums, prevSet[addr])
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	pos := int(float64(len(nums)) * 0.3)
	if pos >= len(nums) {
		pos = len(nums) - 1
	}
	if nums[pos] > cur {
		return nums[pos], nil
	}
	return cur, nil
}

func solidifiedBlockFromRootedWitnessState(statedb *state.StateDB) int64 {
	if statedb == nil {
		return 0
	}
	active := statedb.ReadActiveWitnesses()
	if len(active) == 0 {
		return 0
	}
	nums := make([]int64, 0, len(active))
	for _, addr := range active {
		nums = append(nums, statedb.ReadWitnessLatestBlock(addr))
	}
	sort.Slice(nums, func(i, j int) bool { return nums[i] < nums[j] })
	pos := int(float64(len(nums)) * 0.3)
	if pos >= len(nums) {
		pos = len(nums) - 1
	}
	return nums[pos]
}

func (bc *BlockChain) resetRuntimeStateLocked(head *types.Block, root tcommon.Hash) error {
	if bc.buffer != nil {
		bc.buffer.Discard()
	}
	genesisWitnesses, _, err := rawdb.ReadGenesisWitnessesStrict(bc.db)
	if err != nil {
		return fmt.Errorf("read genesis witnesses on reset: %w", err)
	}
	bc.genesisWitnesses = bc.genesisWitnesses[:0]
	for _, gw := range genesisWitnesses {
		bc.genesisWitnesses = append(bc.genesisWitnesses, consensus.GenesisWitnessInfo{
			Address:   gw.Address,
			VoteCount: gw.VoteCount,
		})
	}
	bc.currentBlock.Store(head)
	bc.pendingTxIndex.Reset()
	bc.recentTxBloom.ResetAfter(head.Number())
	bc.nonDeferredTxLookupMaxBlock.Store(0)
	bc.permUpdatedOwners.Reset()
	bc.archiveHead.Store(head)
	bc.lastInsertNano.Store(time.Now().UnixNano())
	bc.khaosDB.ResetTo(head)
	c, err := bc.readRuntimeCaches(head, root)
	if err != nil {
		return err
	}
	bc.installRuntimeCaches(c)
	if idx := bc.loadUnfrozenTxIndex(); idx != nil {
		var solid uint64
		if dp := bc.cachedDynProps(); dp != nil && dp.LatestSolidifiedBlockNum() > 0 {
			solid = uint64(dp.LatestSolidifiedBlockNum())
			if solid > head.Number() {
				solid = head.Number()
			}
		}
		idx.RewindAfter(head.Number())
		ancientCov := bc.ancientTxIndexCoverage()
		if ancientCov < idx.FrozenCoverage() {
			// Hydrate a fresh private UnfrozenTxIndex with incremental 4,096-block
			// sealing, then swap it atomically via setUnfrozenTxIndex so concurrent
			// readers never observe a race, partial hydration, or generation drop.
			newIdx := NewUnfrozenTxIndex(ancientCov)
			if err := bc.hydrateUnfrozenTxIndexIntoLocked(newIdx, solid); err != nil {
				return fmt.Errorf("hydrate unfrozen tx index after reset: %w", err)
			}
			bc.setUnfrozenTxIndex(newIdx)
		} else {
			if err := bc.recomputeUnfrozenChainBytesLocked(); err != nil {
				return fmt.Errorf("recompute unfrozen chain bytes after reset: %w", err)
			}
			if solid > 0 {
				idx.SealUpTo(solid)
			}
		}
	} else {
		if err := bc.hydratePendingTxIndexLocked(); err != nil {
			return fmt.Errorf("hydrate pending tx index after reset: %w", err)
		}
	}
	bc.fc = forks.NewForkController(bc.buffer, bc.effectiveGenesisHash() == params.NileGenesisHash)
	if bc.config != nil {
		bc.fc.SetEnergyLimitForkBlockNum(bc.config.EnergyLimitForkBlockNum())
	}
	bc.invalidateStandbyPayCache()
	bc.clearSystemAccountCache()
	bc.clearRewardAccountCache()
	bc.clearWitnessBlockCache()
	bc.clearForkStatsCache()
	if bc.proposalCache != nil {
		bc.proposalCache.reset()
	}
	if bc.versionPassCache != nil {
		bc.versionPassCache.Reset()
	}
	if bc.oldRewardVICache != nil {
		bc.oldRewardVICache.Reset()
	}
	if bc.readAheadCaches != nil {
		bc.readAheadCaches.Reset()
	}
	if bc.stateDB != nil {
		bc.stateDB.ResetStoragePreimageCache()
	}
	return nil
}

func clampDerivedStages(db ethdb.KeyValueReader, writer ethdb.KeyValueWriter, height uint64, hash tcommon.Hash) error {
	for _, stage := range []rawdb.StageID{
		rawdb.StageSnapshotLatestBuild, rawdb.StageSnapshotEventLogBuild, rawdb.StageSnapshotPrune,
		rawdb.StageSnapshotSectionBloomPrune, rawdb.StageSnapshotBalanceTracePrune, rawdb.StageSnapshotChainLookupPrune,
		rawdb.StageTxLookup,
		rawdb.StageStateHistoryIndex,
		rawdb.StageChainFreezer,
		rawdb.StageChainFreezerStateRootPrune,
		rawdb.StageChainFreezerBlockHashPrune,
		rawdb.StageSnapshotCallTraceBuild,
		rawdb.StageCallTraceHotPrune,
	} {
		row, present, err := rawdb.ReadStageProgressRow(db, stage)
		if err != nil {
			return err
		}
		if present && row.BlockNum >= height {
			if err = rawdb.WriteStageProgressWithHash(writer, stage, height, hash); err != nil {
				return err
			}
		}
	}
	return nil
}

// completeUnwindCleanup is shared by normal publication and crash recovery.
// Block bodies are retained as the durable inventory for retries. The reward
// accumulator already belongs to the atomic inverse transition.
func (bc *BlockChain) completeUnwindCleanup(target *types.Block, currentHead, targetTx uint64, hasTargetTx bool, ancient rawdb.AncientWriter, orphans []*types.Block, emit func(string, uint64)) error {
	height := target.Number()
	if ancient != nil {
		if _, err := ancient.TruncateHead(height + 1); err != nil {
			return fmt.Errorf("truncate ancient head to %d: %w", height+1, err)
		}
		if err := ancient.Sync(); err != nil {
			return fmt.Errorf("sync ancient truncate: %w", err)
		}
	}
	if bc.archiveJournal != nil {
		if err := bc.archiveJournal.TruncateTo(height); err != nil {
			return fmt.Errorf("truncate archive journal to %d: %w", height, err)
		}
		if err := bc.archiveJournal.Sync(); err != nil {
			return err
		}
	}
	{
		// Rewind cold manifest strictly BEFORE clearing StateCommitmentUnwindCleanup
		// so a crash between TruncateTo and cold manifest rewind never leaves
		// stale cold segments > height without the fail-closed cleanup marker.
		if err := bc.rewindColdSnapshotsToWithTxNum(height, targetTx, hasTargetTx); err != nil {
			return fmt.Errorf("rewind cold snapshots to %d: %w", height, err)
		}
	}

	// 5. Delete flat block-keyed data + changesets for orphan blocks, matching
	//    cleanupOrphanedMetadataAboveHead so no stale bh-/bnh-/atrace-/hsc-
	//    rows survive after tib- is removed.
	batch := newCacheInvalidatingBatch(bc.db.NewBatch(), bc.buffer)
	defer batch.Close()
	// Delete ALL persisted hot per-account balance-trace rows (atrace-) in the
	// unwound height range BEFORE deleting btrace-. Walking atrace- directly
	// (rather than harvesting owners only from BlockBalanceTrace operations)
	// also removes accounts touched without a non-zero balance operation (e.g.,
	// zero-balance contract self-destruction via DeleteAccount).
	if currentHead > height {
		if err := rawdb.IterateAccountTraceRows(bc.db, int64(height+1), int64(currentHead), func(owner []byte, blockNum int64, _ int64) (bool, error) {
			if err := rawdb.DeleteAccountTrace(batch, owner, blockNum); err != nil {
				return false, fmt.Errorf("delete account trace %d owner %x: %w", blockNum, owner, err)
			}
			return true, nil
		}); err != nil {
			return fmt.Errorf("iterate orphan account traces [%d,%d]: %w", height+1, currentHead, err)
		}
	}
	for _, b := range orphans {
		// Hash -> number index (bh-) and number -> hash index (bnh-)
		if err := rawdb.DeleteBlockNumber(batch, b.Hash()); err != nil {
			return fmt.Errorf("delete block number %d (%x): %w", b.Number(), b.Hash(), err)
		}
		if err := rawdb.DeleteBlockNumberHash(batch, b.Number()); err != nil {
			return fmt.Errorf("delete block number hash %d: %w", b.Number(), err)
		}
		// Out-of-band state root (bsr-)
		rawdb.DeleteBlockStateRoot(batch, b.Hash())
		// PBFT sign data (psd-)
		if err := rawdb.DeleteBlockSignData(batch, int64(b.Number())); err != nil {
			return fmt.Errorf("delete block sign data %d: %w", b.Number(), err)
		}
		// Balance trace (btrace-)
		if err := rawdb.DeleteBlockBalanceTrace(batch, int64(b.Number())); err != nil {
			return fmt.Errorf("delete balance trace %d: %w", b.Number(), err)
		}
		// Per-block tx-info-by-block (tib-)
		if err := rawdb.DeleteTransactionInfosByBlock(batch, b.Number()); err != nil {
			return fmt.Errorf("delete tx infos by block %d: %w", b.Number(), err)
		}
		// Per-tx tx-info (ti-) and legacy tx-index (tx-) for each transaction
		var txKeyBuf [64]byte
		for _, tx := range b.Transactions() {
			hashes, n := rawdb.TransactionIndexHashes(tx)
			for i := 0; i < n; i++ {
				h := hashes[i]
				if err := rawdb.DeleteTransactionInfoInto(batch, txKeyBuf[:], h[:]); err != nil {
					return fmt.Errorf("delete tx info %x: %w", h, err)
				}
				if err := rawdb.DeleteTransactionIndexInto(batch, txKeyBuf[:], h[:]); err != nil {
					return fmt.Errorf("delete tx index %x: %w", h, err)
				}
			}
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("write flat-delete batch: %w", err)
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return fmt.Errorf("sync flat-delete batch before history cleanup: %w", err)
	}

	// 6. When ArchiveJournal is NOT attached, truncate legacy Pebble
	//    postings/changesets/tx-ranges/call-traces. When ArchiveJournal IS
	//    attached, ArchiveJournal.TruncateTo(height) already unwound both
	//    State and CallTrace streams in O(1) with zero Pebble history rows.
	if bc.archiveJournal == nil {
		if len(orphans) > 0 {
			orphanNums := make([]uint64, len(orphans))
			for i, b := range orphans {
				orphanNums[i] = b.Number()
			}
			orphanPostingHashes, err := rawdb.CollectStateChangePostingHashesForBlocks(bc.db, orphanNums)
			if err != nil {
				return fmt.Errorf("collect orphan state change posting hashes %d..%d: %w", height+1, currentHead, err)
			}
			if err := rawdb.TruncateStateChangePostingsAbove(bc.db, height, currentHead, orphanPostingHashes); err != nil {
				return fmt.Errorf("truncate state change postings above %d: %w", height, err)
			}
		}
		histCfg, ok := snapshots.DefaultDomainRegistry().Dataset(snapshots.SegmentDatasetStateDomainChange)
		if !ok || histCfg.DeleteHotHistoryBlock == nil || histCfg.DeleteHotHistoryTxRange == nil {
			return errors.New("incremental unwind: StateDomainChange history-domain delete hooks unavailable")
		}
		for _, b := range orphans {
			if err := histCfg.DeleteHotHistoryBlock(bc.db, b.Number()); err != nil {
				return fmt.Errorf("delete state domain changes %d: %w", b.Number(), err)
			}
			if err := histCfg.DeleteHotHistoryTxRange(bc.db, b.Number()); err != nil {
				return fmt.Errorf("delete state tx range %d: %w", b.Number(), err)
			}
		}
		if currentHead > height {
			if err := rawdb.DeleteCallTraceBlocksRangeIfPresent(bc.db, height+1, currentHead+1); err != nil {
				return fmt.Errorf("delete orphan call-trace blocks [%d,%d]: %w", height+1, currentHead, err)
			}
		}
		if currentHead > height {
			if err := rawdb.DeleteCallTracePostingsFromEpoch(bc.db, rawdb.CallTracePostingEpoch(height)); err != nil {
				return fmt.Errorf("delete orphan call-trace postings from epoch %d: %w", rawdb.CallTracePostingEpoch(height), err)
			}
		}
	}

	// Codex P0-04: Reconcile StageSnapshotBuild & StageSnapshotCallTraceBuild
	// against target height, surviving ArchiveJournal bounds, and surviving cold
	// coverage STRICTLY BEFORE clearing StateCommitmentUnwindCleanup so a crash
	// after cleanup removal can never leave a stale StageSnapshotBuild > target
	// that causes Journal.Recover to unlink newly re-synced journal extents.
	if err := clampDerivedStages(bc.db, bc.db, height, target.Hash()); err != nil {
		return err
	}
	if snapMgr := bc.rewindSnapshotManager(); snapMgr != nil {
		if m := snapMgr.Manifest(); m != nil {
			if err := snapshots.ClampSnapshotPruneStagesAbove(bc.db, bc.db, m, height); err != nil {
				return fmt.Errorf("clamp snapshot prune stages to %d: %w", height, err)
			}
		}
	}
	if err := bc.reconcileColdBuildStagesLocked(height, target.Hash()); err != nil {
		return fmt.Errorf("reconcile cold build stages to %d: %w", height, err)
	}

	// Current rewards, counters, DP mirrors and stage cut were published above.
	// Remaining orphan history/body cleanup is restart-safe at the target HEAD.
	emit("flush", height)
	if err := syncKeyValueStore(bc.db); err != nil {
		return err
	}
	if err := rawdb.DeleteStateCommitmentUnwindCleanup(bc.db); err != nil {
		return err
	}
	if err := syncKeyValueStore(bc.db); err != nil {
		return err
	}
	return nil
}

// A failed live writer still owns its buffer and sidecars until Close. A
// process restart has no such owner. Explicit offline recovery is independent.
var failedUnwindOwners sync.Map

// Read through rawdb's validated marker accessor to obtain both bounds
// without duplicating its private physical key.
type unwindBoundsReader struct {
	ethdb.KeyValueReader
	from, to uint64
}

func (r *unwindBoundsReader) Get(key []byte) ([]byte, error) {
	data, err := r.KeyValueReader.Get(key)
	if err == nil && len(data) == 16 {
		r.from = binary.BigEndian.Uint64(data)
		r.to = binary.BigEndian.Uint64(data[8:])
	}
	return data, err
}

// ResumeUnwindCleanup completes an already published inverse cut offline.
// Repeated calls after success are no-ops. Callers must stop all writers.
func ResumeUnwindCleanup(db ethdb.KeyValueStore, cfg BlockChainConfig, snapMgr *snapshots.Manager, ancient rawdb.AncientWriter) error {
	if db == nil {
		return errors.New("resume unwind: nil database")
	}
	bounds := &unwindBoundsReader{KeyValueReader: db}
	if ok, err := rawdb.StateCommitmentUnwindCleanupPending(bounds); err != nil || !ok {
		return err
	}
	if pending, err := rawdb.StateCommitmentRestoreInProgress(db); err != nil {
		return err
	} else if pending {
		return rawdb.ErrStateCommitmentHead
	}
	head, ok, err := rawdb.ReadStateCommitmentHead(db)
	if err != nil {
		return err
	}
	if !ok || head.BlockHash == (tcommon.Hash{}) || bounds.from <= bounds.to || bounds.to != head.BlockNum {
		return rawdb.ErrStateCommitmentHead
	}
	chain := rawdb.NewChainDB(db, cfg.Ancient)
	target, err := readRestartSyncBlock(chain, head.BlockNum, "unwind target missing")
	if err != nil {
		return err
	}
	root, err := readRestartSyncStateRoot(chain, target)
	if err != nil {
		return err
	}
	latest, ok, err := rawdb.ReadLatestDomainCommitmentRoot(db)
	if err != nil {
		return err
	}
	if !ok || latest != head.Root || root != head.Root || target.Hash() != head.BlockHash || target.ParentHash() != head.ParentHash {
		return rawdb.ErrStateCommitmentHead
	}
	if n, ok, err := rawdb.ReadBlockNumberStrict(chain, head.BlockHash); err != nil {
		return err
	} else if !ok || n != head.BlockNum {
		return rawdb.ErrStateCommitmentHead
	}
	if err := verifyCanonicalStagePipelineHead(db, head.BlockNum, head.BlockHash); err != nil {
		return err
	}
	if err := preflightRestartSyncAncientBounds(0, cfg.Ancient, head.BlockNum); err != nil {
		return err
	}
	if ancient == nil {
		ancient, _ = cfg.Ancient.(rawdb.AncientWriter)
	}
	if err := preflightRestartSyncAncientBounds(0, ancient, head.BlockNum); err != nil {
		return err
	}
	if ancient == nil && hasAttachedAncient(cfg.Ancient) {
		n, err := cfg.Ancient.AncientCount(rawdb.AncientBlocksTable)
		if err != nil {
			return err
		}
		if n > head.BlockNum+1 {
			return errors.New("resume unwind: writable ancient store required")
		}
	}
	if snapMgr == nil {
		snapMgr = cfg.SnapshotManager
	}
	if snapMgr == nil {
		if cfg.ColdStateCovered > head.BlockNum || cfg.ColdCallTraceCovered > head.BlockNum {
			return errors.New("resume unwind: snapshot manager required")
		}
		for _, stage := range []rawdb.StageID{rawdb.StageSnapshotBuild, rawdb.StageSnapshotCallTraceBuild} {
			if n, ok, err := rawdb.ReadStageProgress(db, stage); err != nil {
				return err
			} else if ok && n > head.BlockNum {
				return fmt.Errorf("resume unwind: snapshot manager required for %s at %d", stage, n)
			}
		}
	}
	probe := &BlockChain{db: db, chaindb: chain, archiveJournal: cfg.ArchiveJournal}
	if snapMgr != nil {
		probe.stateCodeColdHistory = snapMgr
	}
	if cfg.ArchiveJournal != nil {
		if err := cfg.ArchiveJournal.Recover(head.BlockNum, min(cfg.ColdStateCovered, head.BlockNum), min(cfg.ColdCallTraceCovered, head.BlockNum)); err != nil {
			return err
		}
		if err := verifyJournalTraceHead(chain, cfg.ArchiveJournal, head); err != nil {
			return err
		}
	}
	tr, found, err := rawdb.ReadStateTxRange(db, head.BlockNum)
	if err == nil && !found && cfg.ArchiveJournal != nil {
		sv, rel := cfg.ArchiveJournal.PinStateView(head.BlockNum)
		tr, found, err = sv.ReadStateTxRange(head.BlockNum)
		rel()
	}
	if err == nil && !found && snapMgr != nil {
		tr, found, err = snapMgr.StateTxRangeForBlock(head.BlockNum)
	}
	if err != nil {
		return err
	}
	if (found && (tr.BlockHash != head.BlockHash || tr.EndTxNum != head.TxNum)) || (!found && head.TxNum != 0) {
		return fmt.Errorf("%w: rewind cut requires matching history or ArchiveJournal", rawdb.ErrStateCommitmentHead)
	}
	if err := probe.preflightColdRewind(head.BlockNum, ancient); err != nil {
		return err
	}
	var orphans []*types.Block
	for n := bounds.from; n > head.BlockNum; n-- {
		b, err := readRestartSyncBlock(chain, n, "unwind source block missing")
		if err != nil {
			return err
		}
		if b.Number() != n || (len(orphans) > 0 && orphans[len(orphans)-1].ParentHash() != b.Hash()) || (n == head.BlockNum+1 && b.ParentHash() != head.BlockHash) {
			return fmt.Errorf("%w: inconsistent orphan inventory at %d", rawdb.ErrStateCommitmentHead, n)
		}
		orphans = append(orphans, b)
	}
	return probe.completeUnwindCleanup(target, bounds.from, head.TxNum, true, ancient, orphans, func(string, uint64) {})
}
