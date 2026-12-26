package core

import (
	"errors"
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/blockbuffer"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// Keep each in-memory tx-hash sort comfortably below the 64 MiB generic ETL
// default. TxLookup batches can contain around a million transactions; smaller
// runs bound both stop latency and stable-cache pressure before the k-way load.
const transactionLookupETLDefaultBufferLimit = 8 << 20

// ErrStageProgressChanged is wrapped when an unlocked derived-stage rebuild
// observes that the stage watermark canonically advanced forward (for example,
// when live block solidification flushed an inline stage row to bc.db while
// the background collector ran). Callers can treat it as a benign race and let
// the next wake re-evaluate from the newer watermark.
var ErrStageProgressChanged = errors.New("stage progress changed concurrently")

// TransactionLookupStageResult reports one bounded TxLookup stage pass.
// Advanced is false when the derived index already covers the verified Finish
// boundary. Rebuilt is nil in that case.
type TransactionLookupStageResult struct {
	Advanced bool
	Rebuilt  *rawdb.RebuildTransactionLookupResult
}

// SetTransactionLookupETLOptions configures the sorted ETL collector used by
// the recoverable TxLookup stage. It is intended to run during node setup,
// before sync begins; zero values retain the collector's defaults.
func (bc *BlockChain) SetTransactionLookupETLOptions(opts etl.Options) {
	if bc == nil {
		return
	}
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	bc.transactionLookupETLOptions = opts
}

// EnsureTransactionLookupStage initializes the derived tx lookup watermark for
// a database written before the staged sync path existed. Older versions wrote
// every tx- row synchronously, so the stored canonical head is a safe baseline.
// Once initialized, the row is never advanced by this method: lagging progress
// is recovered by AdvanceTransactionLookupStage.
func (bc *BlockChain) EnsureTransactionLookupStage() error {
	if bc == nil {
		return fmt.Errorf("tx lookup stage: nil blockchain")
	}
	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	return bc.ensureTransactionLookupStageLocked()
}

func (bc *BlockChain) durableStageFinishCeilingLocked() (uint64, tcommon.Hash, bool, error) {
	finishRow, finishOK, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageFinish)
	if err != nil {
		return 0, tcommon.Hash{}, false, err
	}
	if !finishOK {
		return 0, tcommon.Hash{}, false, nil
	}
	blockNum, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict)
	if err != nil {
		return 0, tcommon.Hash{}, false, err
	}
	hash := finishRow.BlockHash
	if !finishRow.HasBlockHash {
		var ok bool
		hash, ok, err = bc.readCanonicalHashStrict(blockNum)
		if err != nil {
			return 0, tcommon.Hash{}, false, err
		}
		if !ok {
			return 0, tcommon.Hash{}, false, fmt.Errorf("missing canonical hash for durable finish block %d", blockNum)
		}
	}
	return blockNum, hash, true, nil
}

func (bc *BlockChain) ensureTransactionLookupStageLocked() error {
	if bc == nil || bc.db == nil || bc.chaindb == nil {
		return fmt.Errorf("tx lookup stage: unavailable database")
	}
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err != nil {
		return fmt.Errorf("tx lookup stage: read progress: %w", err)
	}
	head := bc.CurrentBlock()
	if head == nil {
		return fmt.Errorf("tx lookup stage: nil canonical head")
	}
	ceilingNum, ceilingHash := head.Number(), head.Hash()
	if durableNum, durableHash, hasDurable, err := bc.durableStageFinishCeilingLocked(); err != nil {
		return fmt.Errorf("tx lookup stage: verify durable finish ceiling: %w", err)
	} else if hasDurable && durableNum < ceilingNum {
		ceilingNum, ceilingHash = durableNum, durableHash
	}
	if ok {
		// Metadata and derived rows may be durable ahead of the stored head or
		// durable Finish after a crash: block import writes those rows before
		// the buffered head layer is flushed. Clamp the derived watermark to
		// the durable ceiling so StageTxLookup never exceeds durable StageFinish
		// and the next pass deterministically rebuilds any unindexed suffix.
		if row.BlockNum > ceilingNum {
			if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, ceilingNum, ceilingHash); err != nil {
				return fmt.Errorf("tx lookup stage: clamp progress to durable ceiling: %w", err)
			}
			return nil
		}
		_, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict)
		if err != nil {
			return fmt.Errorf("tx lookup stage: verify progress: %w", err)
		}
		return nil
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, ceilingNum, ceilingHash); err != nil {
		return fmt.Errorf("tx lookup stage: write baseline: %w", err)
	}
	return nil
}

// hydratePendingTxIndexLocked repopulates the bounded in-memory duplicate-tx
// window on startup when StageTxLookup lags the canonical head (for example,
// after a crash during deferred-TxLookup bulk sync). Without this hydration,
// validateDup would miss transactions in (StageTxLookup, head] until the
// background TxLookup stage catches up.
func (bc *BlockChain) hydratePendingTxIndexLocked() error {
	if bc == nil || bc.db == nil || bc.chaindb == nil {
		return nil
	}
	head := bc.CurrentBlock()
	if head == nil {
		return nil
	}
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err != nil {
		return fmt.Errorf("tx lookup stage: read progress for hydration: %w", err)
	}
	if !ok || row.BlockNum >= head.Number() {
		return nil
	}
	start := row.BlockNum + 1
	if head.Number() > recentTxWindowBlocks {
		if minStart := head.Number() - recentTxWindowBlocks + 1; start < minStart {
			start = minStart
		}
	}
	for n := start; n <= head.Number(); n++ {
		blk, found, err := rawdb.ReadBlockStrict(bc.chaindb, n)
		if err != nil {
			return fmt.Errorf("tx lookup stage: read canonical block %d while hydrating pending tx index: %w", n, err)
		}
		if !found || blk == nil {
			return fmt.Errorf("tx lookup stage: missing canonical block %d while hydrating pending tx index", n)
		}
		bc.pendingTxIndex.AddBlock(n, blk.Transactions())
	}
	return nil
}

// AdvanceTransactionLookupStage rebuilds a bounded prefix of the recoverable
// tx-hash lookup index from canonical block bodies. The authoritative per-block
// TransactionRet rows make individual `ti-` materialization unnecessary:
// receipt-by-ID reads resolve through this lookup then tib-.
// Pebble-backed chains pin an MVCC body snapshot under chainmu, run the
// expensive decode/sort/load outside it, then reacquire the lock to validate
// and publish the watermark. A failed ETL load leaves the previous watermark
// intact; rerunning is idempotent.
func (bc *BlockChain) AdvanceTransactionLookupStage(maxBlocks uint64) (TransactionLookupStageResult, error) {
	return bc.AdvanceTransactionLookupStageInterruptible(maxBlocks, nil)
}

// AdvanceTransactionLookupStageInterruptible is the sync-service form of the
// bounded stage pass. interrupted is polled between block rows; cancellation
// abandons the ETL collector before any lookup rows or stage watermark are
// published.
func (bc *BlockChain) AdvanceTransactionLookupStageInterruptible(maxBlocks uint64, interrupted func() bool) (TransactionLookupStageResult, error) {
	if bc == nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: nil blockchain")
	}
	bc.transactionLookupStageMu.Lock()
	defer bc.transactionLookupStageMu.Unlock()

	bc.chainmu.Lock()
	if bc.closed.Load() {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, ErrBlockChainClosed
	}
	if err := bc.ensureTransactionLookupStageLocked(); err != nil {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, err
	}

	// Bound durable StageTxLookup publication by durable bc.db StageFinish
	// rather than bc.buffer's unsolidified head. Writing StageTxLookup directly
	// to bc.db ahead of durable StageFinish violates StageProgressOrderPairs
	// (causing critical stage-order alerts on restart/catchup) and persists
	// unsolidified block hashes before flush-at-solidified commits them. The
	// unsolidified tail remains covered by bc.pendingTxIndex for validateDup.
	finishBlock, finishOK, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict)
	if err != nil {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: verify durable finish progress: %w", err)
	}
	if !finishOK {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: missing finish progress")
	}
	lookupRow, lookupOK, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err == nil && lookupOK {
		_, _, err = rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict)
	}
	if err != nil {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: verify lookup progress: %w", err)
	}
	if !lookupOK {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: missing lookup progress")
	}
	lookupBlock := lookupRow.BlockNum
	if lookupBlock > finishBlock {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: progress %d ahead of finish %d", lookupBlock, finishBlock)
	}
	if lookupBlock == finishBlock {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, nil
	}
	fromBlock := lookupBlock + 1
	toBlock := finishBlock
	if maxBlocks > 0 && toBlock-fromBlock+1 > maxBlocks {
		toBlock = fromBlock + maxBlocks - 1
	}

	etlOptions := bc.transactionLookupETLOptions
	if etlOptions.BufferLimit <= 0 {
		etlOptions.BufferLimit = transactionLookupETLDefaultBufferLimit
	}

	snapshot, snapshotErr := bc.buffer.NewReadSnapshotThrough(toBlock)
	if errors.Is(snapshotErr, blockbuffer.ErrReadSnapshotUnsupported) {
		rebuilt, rebuildErr := rawdb.RebuildTransactionLookupFromBlocksInterruptible(bc.chaindb, bc.db, fromBlock, toBlock, etlOptions, interrupted)
		if rebuildErr != nil {
			bc.chainmu.Unlock()
			return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: rebuild [%d,%d]: %w", fromBlock, toBlock, rebuildErr)
		}
		if interrupted != nil && interrupted() {
			bc.chainmu.Unlock()
			return TransactionLookupStageResult{}, rawdb.ErrTransactionLookupRebuildInterrupted
		}
		result, publishErr := bc.publishTransactionLookupStageLocked(lookupRow, toBlock, rebuilt, interrupted)
		bc.chainmu.Unlock()
		return result, publishErr
	}
	if snapshotErr != nil {
		bc.chainmu.Unlock()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: snapshot through %d: %w", toBlock, snapshotErr)
	}
	view := rawdb.NewChainDBReadView(snapshot, bc.chaindb.AncientReader)
	bc.chainmu.Unlock()

	collected, err := rawdb.CollectTransactionLookupFromBlocksInterruptible(view, fromBlock, toBlock, etlOptions, interrupted)
	closeErr := snapshot.Close()
	if err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: collect [%d,%d]: %w", fromBlock, toBlock, err)
	}
	if closeErr != nil {
		collected.Close()
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: close snapshot: %w", closeErr)
	}
	defer collected.Close()

	bc.chainmu.Lock()
	defer bc.chainmu.Unlock()
	if bc.closed.Load() {
		return TransactionLookupStageResult{}, ErrBlockChainClosed
	}
	if interrupted != nil && interrupted() {
		return TransactionLookupStageResult{}, rawdb.ErrTransactionLookupRebuildInterrupted
	}
	alreadyCovered, err := bc.validateTransactionLookupStagePublishLocked(lookupRow, toBlock, collected.Result.ToBlockHash)
	if err != nil {
		return TransactionLookupStageResult{}, err
	}
	if alreadyCovered {
		return TransactionLookupStageResult{Rebuilt: collected.Result}, nil
	}
	var (
		txPruneFloor uint64
		hasTxPrune   bool
		expiryFloor  uint64
	)
	if pruned, ok, pErr := rawdb.ReadStageProgress(bc.db, rawdb.StageFreezerTxIndexPrune); pErr != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: read freezer tx-index prune progress: %w", pErr)
	} else if ok {
		txPruneFloor = pruned
		hasTxPrune = true
	}
	if expTail, ok, eErr := rawdb.ReadChainBlockExpiryTail(bc.db); eErr != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: read block expiry tail: %w", eErr)
	} else if ok {
		expiryFloor = expTail
	}
	skipPruned := func(blockNum uint64) bool {
		if blockNum > 0 && blockNum < expiryFloor {
			return true
		}
		if hasTxPrune && blockNum < txPruneFloor && bc.chaindb.HasAncientTransactionIndex(blockNum) {
			return true
		}
		return false
	}
	if err := collected.LoadInterruptibleFiltered(bc.db, skipPruned, interrupted); err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: load [%d,%d]: %w", fromBlock, toBlock, err)
	}
	if interrupted != nil && interrupted() {
		return TransactionLookupStageResult{}, rawdb.ErrTransactionLookupRebuildInterrupted
	}
	return bc.publishTransactionLookupStageLocked(lookupRow, toBlock, collected.Result, interrupted)
}

func (bc *BlockChain) validateTransactionLookupStagePublishLocked(lookupRow rawdb.StageProgress, toBlock uint64, expectedHash tcommon.Hash) (bool, error) {
	currentRow, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err != nil {
		return false, fmt.Errorf("tx lookup stage: re-read progress before load: %w", err)
	}
	if !ok {
		return false, fmt.Errorf("tx lookup stage: progress disappeared before load")
	}
	if currentRow.BlockNum != lookupRow.BlockNum || currentRow.HasBlockHash != lookupRow.HasBlockHash || currentRow.BlockHash != lookupRow.BlockHash {
		if currentRow.HasBlockHash && currentRow.BlockNum >= toBlock {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict); verifyErr == nil {
				return true, nil
			}
		}
		if currentRow.HasBlockHash && currentRow.BlockNum > lookupRow.BlockNum {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict); verifyErr == nil {
				return false, fmt.Errorf("tx lookup stage: %w before load from %d/%x to %d/%x", ErrStageProgressChanged, lookupRow.BlockNum, lookupRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
			}
		}
		return false, fmt.Errorf("tx lookup stage: progress changed before load from %d/%x to %d/%x", lookupRow.BlockNum, lookupRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
	}
	if durableFinish, finishOK, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict); err != nil {
		return false, fmt.Errorf("tx lookup stage: verify durable finish before load: %w", err)
	} else if !finishOK || toBlock > durableFinish {
		return false, fmt.Errorf("tx lookup stage: durable finish %d behind target %d before load", durableFinish, toBlock)
	}
	if canonicalHash, ok, err := bc.readCanonicalHashStrict(toBlock); err != nil {
		return false, fmt.Errorf("tx lookup stage: read canonical hash at %d before load: %w", toBlock, err)
	} else if !ok {
		return false, fmt.Errorf("tx lookup stage: canonical block %d disappeared before load", toBlock)
	} else if canonicalHash != expectedHash {
		return false, fmt.Errorf("tx lookup stage: canonical block %d changed before load from %x to %x", toBlock, expectedHash, canonicalHash)
	}
	return false, nil
}

func (bc *BlockChain) publishTransactionLookupStageLocked(lookupRow rawdb.StageProgress, toBlock uint64, rebuilt *rawdb.RebuildTransactionLookupResult, interrupted func() bool) (TransactionLookupStageResult, error) {
	currentRow, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: re-read progress: %w", err)
	}
	if !ok {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: progress disappeared during rebuild")
	}
	if currentRow.BlockNum != lookupRow.BlockNum || currentRow.HasBlockHash != lookupRow.HasBlockHash || currentRow.BlockHash != lookupRow.BlockHash {
		if currentRow.HasBlockHash && currentRow.BlockNum >= toBlock {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict); verifyErr == nil {
				return TransactionLookupStageResult{Rebuilt: rebuilt}, nil
			}
		}
		if currentRow.HasBlockHash && currentRow.BlockNum > lookupRow.BlockNum {
			if _, _, verifyErr := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict); verifyErr == nil {
				return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: %w during rebuild from %d/%x to %d/%x", ErrStageProgressChanged, lookupRow.BlockNum, lookupRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
			}
		}
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: progress changed during rebuild from %d/%x to %d/%x", lookupRow.BlockNum, lookupRow.BlockHash, currentRow.BlockNum, currentRow.BlockHash)
	}
	if durableFinish, finishOK, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageFinish, bc.readCanonicalHashStrict); err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: verify durable finish before publish: %w", err)
	} else if !finishOK || toBlock > durableFinish {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: durable finish %d behind target %d before publish", durableFinish, toBlock)
	}
	hash, ok, err := bc.readCanonicalHashStrict(toBlock)
	if err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: read canonical hash at %d: %w", toBlock, err)
	}
	if !ok {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: canonical block %d disappeared", toBlock)
	}
	if interrupted != nil && interrupted() {
		return TransactionLookupStageResult{}, rawdb.ErrTransactionLookupRebuildInterrupted
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, toBlock, hash); err != nil {
		return TransactionLookupStageResult{}, fmt.Errorf("tx lookup stage: write progress: %w", err)
	}
	bc.pendingTxIndex.PruneUpTo(toBlock)
	return TransactionLookupStageResult{Advanced: true, Rebuilt: rebuilt}, nil
}

func (bc *BlockChain) rewindTransactionLookupStageLocked(blockNum uint64, hash tcommon.Hash) error {
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageTxLookup)
	if err != nil || !ok {
		return err
	}
	if row.BlockNum < blockNum {
		return nil
	}
	if row.BlockNum == blockNum && row.HasBlockHash && row.BlockHash == hash {
		return nil
	}
	return rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, blockNum, hash)
}

func (bc *BlockChain) readCanonicalHashStrict(number uint64) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(bc.chaindb, number)
}
