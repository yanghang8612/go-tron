package core

import (
	"context"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/snapshots"
)

// Keep posting runs compact so duplicate latest-key/block candidates collapse
// before stable-cache pressure grows, matching Erigon's bounded ETL collectors.
const stateHistoryIndexETLDefaultBufferLimit = 8 << 20

var (
	stateHistoryIndexChunkCacheHits   = metrics.NewRegisteredCounter("core/state_history_index/chunk_cache/hits", nil)
	stateHistoryIndexChunkCacheMisses = metrics.NewRegisteredCounter("core/state_history_index/chunk_cache/misses", nil)
	stateHistoryIndexChunkCachePeak   = metrics.NewRegisteredGauge("core/state_history_index/chunk_cache/last_peak_bytes", nil)
)

// StateHistoryIndexStageResult reports one bounded posting-256 pass.
type StateHistoryIndexStageResult struct {
	Advanced bool
	Rebuilt  *rawdb.RebuildStateHistoryIndexResult
}

// SetStateHistoryIndexETLOptions configures the sorted collector before sync.
func (bc *BlockChain) SetStateHistoryIndexETLOptions(opts etl.Options) {
	if bc == nil {
		return
	}
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.stateHistoryIndexETLOptions = opts
}

// EnsureStateHistoryIndexStage initializes the derived watermark at genesis.
// The posting index has one fresh-sync format and is built forward from block 1.
func (bc *BlockChain) EnsureStateHistoryIndexStage() error {
	if bc == nil {
		return fmt.Errorf("state history index stage: nil blockchain")
	}
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	return bc.ensureStateHistoryIndexStageLocked()
}

func (bc *BlockChain) ensureStateHistoryIndexStageLocked() error {
	if bc == nil || bc.db == nil || bc.chaindb == nil || bc.buffer == nil {
		return fmt.Errorf("state history index stage: unavailable database")
	}
	head := bc.CurrentBlock()
	if head == nil {
		return fmt.Errorf("state history index stage: nil canonical head")
	}
	ceilingNum, ceilingHash := head.Number(), head.Hash()
	if durableNum, durableHash, hasDurable, err := bc.durableStageFinishCeilingLocked(); err != nil {
		return fmt.Errorf("state history index stage: verify durable finish ceiling: %w", err)
	} else if hasDurable && durableNum < ceilingNum {
		ceilingNum, ceilingHash = durableNum, durableHash
	}
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageStateHistoryIndex)
	if err != nil {
		return fmt.Errorf("state history index stage: read progress: %w", err)
	}
	if ok {
		if row.BlockNum > ceilingNum {
			if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, ceilingNum, ceilingHash); err != nil {
				return fmt.Errorf("state history index stage: clamp progress to durable ceiling: %w", err)
			}
			return nil
		}
		if _, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageStateHistoryIndex, bc.readCanonicalHashStrict); err != nil {
			return fmt.Errorf("state history index stage: verify progress: %w", err)
		}
		return nil
	}

	baseline := uint64(0)
	hash, found, err := bc.readCanonicalHashStrict(baseline)
	if err != nil {
		return fmt.Errorf("state history index stage: read baseline hash %d: %w", baseline, err)
	}
	if !found {
		return fmt.Errorf("state history index stage: missing baseline block %d", baseline)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, baseline, hash); err != nil {
		return fmt.Errorf("state history index stage: write baseline: %w", err)
	}
	return nil
}

// AdvanceStateHistoryIndexStage materializes a bounded solidified prefix of
// hash -> block posting rows. Pebble-backed chains pin an MVCC source
// snapshot under chainmu, run the expensive ETL outside it, then reacquire the
// lock to validate and publish the watermark. The un-solidified tail remains
// changeset-only and is served by bounded direct scans.
func (bc *BlockChain) AdvanceStateHistoryIndexStage(maxBlocks uint64) (StateHistoryIndexStageResult, error) {
	return bc.advanceStateHistoryIndexStageInterruptible(1, maxBlocks, nil)
}

func (bc *BlockChain) AdvanceStateHistoryIndexStageInterruptible(maxBlocks uint64, interrupted func() bool) (StateHistoryIndexStageResult, error) {
	return bc.advanceStateHistoryIndexStageInterruptible(1, maxBlocks, interrupted)
}

// AdvanceStateHistoryIndexStageBatchedInterruptible waits until at least
// minBlocks are available, then rebuilds at most maxBlocks. Bulk sync uses a
// non-trivial minimum to amortize collector creation, sorting, and batch sync;
// the completion boundary calls the ordinary method to drain a final suffix.
func (bc *BlockChain) AdvanceStateHistoryIndexStageBatchedInterruptible(minBlocks, maxBlocks uint64, interrupted func() bool) (StateHistoryIndexStageResult, error) {
	return bc.advanceStateHistoryIndexStageInterruptible(minBlocks, maxBlocks, interrupted)
}

func (bc *BlockChain) advanceStateHistoryIndexStageInterruptible(minBlocks, maxBlocks uint64, interrupted func() bool) (StateHistoryIndexStageResult, error) {
	if bc == nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: nil blockchain")
	}
	// Admission precedes index/chain locks; release it once route and hot/cold
	// source generations have been captured, before the long ETL pass.
	var releasePublication func()
	if bc.historyStaging.Load() != nil {
		coldManager, ok := bc.stateCodeColdHistory.(*snapshots.Manager)
		if !ok || coldManager == nil {
			return StateHistoryIndexStageResult{}, errors.New("state history index stage: cold manager is not pinnable")
		}
		var err error
		releasePublication, err = snapshots.AcquireHistoryStagingPublicationRead(context.Background(), coldManager.HistoryStagingDir())
		if err != nil {
			return StateHistoryIndexStageResult{}, err
		}
		defer func() {
			if releasePublication != nil {
				releasePublication()
			}
		}()
	}
	bc.stateHistoryIndexMu.Lock()
	defer bc.stateHistoryIndexMu.Unlock()

	bc.chainmu.Lock()
	if bc.closed.Load() {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, ErrBlockChainClosed
	}
	if bc.config == nil || !bc.config.HistoryEnabled {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, nil
	}
	if err := bc.ensureStateHistoryIndexStageLocked(); err != nil {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, err
	}

	// Bound durable StageStateHistoryIndex publication by durable bc.db
	// StageFinish as well as LatestSolidifiedBlockNum. Under --sync.async-commit,
	// in-memory LatestSolidifiedBlockNum can lead flushWorker's durable Pebble
	// StageFinish flush by 1+ blocks; clamping to durable StageFinish prevents
	// StateHistoryIndex from transiently jumping ahead of durable Finish.
	finishBlock, finishOK, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict)
	if err != nil {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: verify durable finish progress: %w", err)
	}
	if !finishOK {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: missing finish progress")
	}
	targetBlock := finishBlock
	if dynProps := bc.cachedDynProps(); dynProps != nil {
		solidified := dynProps.LatestSolidifiedBlockNum()
		if solidified < 0 {
			solidified = 0
		}
		if uint64(solidified) < targetBlock {
			targetBlock = uint64(solidified)
		}
	}
	indexedRow, indexedOK, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageStateHistoryIndex)
	if err == nil && indexedOK {
		_, _, err = rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageStateHistoryIndex, bc.readCanonicalHashStrict)
	}
	if err != nil {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: verify index progress: %w", err)
	}
	if !indexedOK {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: missing index progress")
	}
	indexedBlock := indexedRow.BlockNum
	if indexedBlock >= targetBlock {
		err := bc.retireStateHistoryOwnerSpansLocked(indexedBlock)
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, err
	}
	if available := targetBlock - indexedBlock; minBlocks > 1 && available < minBlocks {
		err := bc.retireStateHistoryOwnerSpansLocked(indexedBlock)
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, err
	}
	fromBlock := indexedBlock + 1
	toBlock := targetBlock
	if maxBlocks > 0 && toBlock-fromBlock+1 > maxBlocks {
		toBlock = fromBlock + maxBlocks - 1
	}

	etlOptions := bc.stateHistoryIndexETLOptions
	if etlOptions.BufferLimit <= 0 {
		etlOptions.BufferLimit = stateHistoryIndexETLDefaultBufferLimit
	}

	// Capture only committed layers through the planned boundary. Changesets and
	// tx-range rows are append-only, so a durable base already flushed beyond
	// toBlock is harmless; excluding in-flight/newer overlay layers makes the
	// source topology immutable while canonical import continues.
	var snapshot *blockbuffer.ReadSnapshot
	var historyView *rawdb.HistoryStagingView
	var snapshotErr error
	if manager := bc.historyStaging.Load(); manager != nil {
		historyView, snapshotErr = manager.AcquireView(func() (rawdb.StateHistoryReadView, func() error, error) {
			view, err := bc.buffer.NewReadSnapshotThrough(toBlock)
			if err != nil {
				return nil, nil, err
			}
			snapshot = view
			return view, view.Close, nil
		}, nil)
		if snapshotErr != nil {
			bc.chainmu.Unlock()
			return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: pin routed source through %d: %w", toBlock, snapshotErr)
		}
		if err := historyView.RequireHotRange(fromBlock, toBlock); err != nil {
			_ = historyView.Close()
			bc.chainmu.Unlock()
			return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: range [%d,%d] lacks hot source: %w", fromBlock, toBlock, err)
		}
	} else {
		// ETL reads only changesets, shared chunks and tx ranges. Canonical
		// hashes are verified through bc.readCanonicalHashStrict below. Avoid
		// fixing an unused hot MVCC sequence during the entire index pass.
		snapshot, snapshotErr = bc.buffer.NewStateHistoryReadSnapshotThrough(toBlock)
	}
	if releasePublication != nil {
		releasePublication()
		releasePublication = nil
	}
	if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
		// memorydb and minimal test stores cannot pin MVCC. Preserve the original
		// fully-locked path for those backends.
		rebuilt, rebuildErr := rawdb.RebuildStateHistoryIndexInterruptible(bc.buffer, bc.db, fromBlock, toBlock, etlOptions, bc.readCanonicalHashStrict, interrupted)
		if rebuildErr != nil {
			bc.chainmu.Unlock()
			return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: rebuild [%d,%d]: %w", fromBlock, toBlock, rebuildErr)
		}
		result, publishErr := bc.publishStateHistoryIndexStageLocked(indexedRow, toBlock, rebuilt)
		bc.chainmu.Unlock()
		return result, publishErr
	}
	if snapshotErr != nil {
		bc.chainmu.Unlock()
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: snapshot through %d: %w", toBlock, snapshotErr)
	}
	bc.chainmu.Unlock()

	historySource := rawdb.StateKVHistoryReader(snapshot)
	if historyView != nil {
		historySource = historyView
	}
	// The routed MVCC source stays fixed for this entire serial pass. Shared
	// chunks recur across blocks, so retain bounded authenticated private copies
	// rather than repeatedly reading and hashing them. This does not certify the
	// routed/overlay source for concurrent reads; whole-pack SHA still runs.
	cachedSource, chunkCache, cacheErr := rawdb.AcquireSerialStateHistoryChunkCacheView(context.Background(), historySource)
	var rebuilt *rawdb.RebuildStateHistoryIndexResult
	err = cacheErr
	if err == nil {
		rebuilt, err = rawdb.RebuildStateHistoryIndexInterruptible(cachedSource, bc.db, fromBlock, toBlock, etlOptions, bc.readCanonicalHashStrict, interrupted)
		stats := chunkCache.Stats()
		stateHistoryIndexChunkCacheHits.Inc(int64(stats.Hits))
		stateHistoryIndexChunkCacheMisses.Inc(int64(stats.Misses))
		stateHistoryIndexChunkCachePeak.Update(int64(stats.PeakPayloadBytes))
		err = errors.Join(err, chunkCache.Close())
	}
	var closeErr error
	if historyView != nil {
		closeErr = historyView.Close()
	} else {
		closeErr = snapshot.Close()
	}
	if err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: rebuild [%d,%d]: %w", fromBlock, toBlock, err)
	}
	if closeErr != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: close snapshot: %w", closeErr)
	}

	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return StateHistoryIndexStageResult{}, ErrBlockChainClosed
	}
	return bc.publishStateHistoryIndexStageLocked(indexedRow, toBlock, rebuilt)
}

func (bc *BlockChain) publishStateHistoryIndexStageLocked(indexedRow rawdb.StageProgress, toBlock uint64, rebuilt *rawdb.RebuildStateHistoryIndexResult) (StateHistoryIndexStageResult, error) {
	currentRow, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageStateHistoryIndex)
	if err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: re-read progress: %w", err)
	}
	if !ok {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: progress disappeared during rebuild")
	}
	if currentRow.BlockNum != indexedRow.BlockNum || currentRow.HasBlockHash != indexedRow.HasBlockHash || currentRow.BlockHash != indexedRow.BlockHash {
		if currentRow.HasBlockHash && currentRow.BlockNum >= toBlock {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageStateHistoryIndex, bc.readCanonicalHashStrict); verifyErr == nil {
				return StateHistoryIndexStageResult{Rebuilt: rebuilt}, nil
			}
		}
		if currentRow.HasBlockHash && currentRow.BlockNum > indexedRow.BlockNum {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageStateHistoryIndex, bc.readCanonicalHashStrict); verifyErr == nil {
				return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: %w during rebuild from %d/%x to %d/%x", ErrStageProgressChanged, indexedRow.BlockNum, indexedRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
			}
		}
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: progress changed during rebuild from %d/%x to %d/%x", indexedRow.BlockNum, indexedRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
	}
	if durableFinish, finishOK, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict); err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: verify durable finish before publish: %w", err)
	} else if !finishOK || toBlock > durableFinish {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: durable finish %d behind target %d before publish", durableFinish, toBlock)
	}
	hash, ok, err := bc.readCanonicalHashStrict(toBlock)
	if err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: read canonical hash at %d: %w", toBlock, err)
	}
	if !ok {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: canonical block %d disappeared", toBlock)
	}
	batch := bc.db.NewBatch()
	defer batch.Close()
	if err := rawdb.RetireStateHistoryOwnerSpans(bc.db, batch, toBlock, toBlock-indexedRow.BlockNum >= 64); err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: retire owner spans: %w", err)
	}
	if err := rawdb.WriteStageProgressWithHash(batch, rawdb.StageStateHistoryIndex, toBlock, hash); err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: write progress: %w", err)
	}
	if err := batch.Write(); err != nil {
		return StateHistoryIndexStageResult{}, fmt.Errorf("state history index stage: publish progress and owner retirement: %w", err)
	}
	return StateHistoryIndexStageResult{Advanced: true, Rebuilt: rebuilt}, nil
}

// Verified/no-work passes still drain late base flushes and partial retirement.
// Only derived owner indexes are affected; canonical rows and progress stay put.
func (bc *BlockChain) retireStateHistoryOwnerSpansLocked(through uint64) error {
	batch := bc.db.NewBatch()
	defer batch.Close()
	if err := rawdb.RetireStateHistoryOwnerSpans(bc.db, batch, through, false); err != nil {
		return fmt.Errorf("state history index stage: retire covered owner spans: %w", err)
	}
	if batch.ValueSize() == 0 {
		return nil
	}
	return batch.Write()
}

func (bc *BlockChain) rewindStateHistoryIndexStageLocked(blockNum uint64, hash tcommon.Hash) error {
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageStateHistoryIndex)
	if err != nil || !ok {
		return err
	}
	if row.BlockNum < blockNum {
		return nil
	}
	if row.BlockNum == blockNum && row.HasBlockHash && row.BlockHash == hash {
		return nil
	}
	return rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageStateHistoryIndex, blockNum, hash)
}
