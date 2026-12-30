package core

import (
	"fmt"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func (bc *BlockChain) readCanonicalHashStrict(number uint64) (tcommon.Hash, bool, error) {
	return rawdb.ReadBlockHashByNumberStrict(bc.chaindb, number)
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
		if row.BlockNum > ceilingNum {
			if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, ceilingNum, ceilingHash); err != nil {
				return fmt.Errorf("tx lookup stage: clamp progress to durable ceiling: %w", err)
			}
			return nil
		}
		if _, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageTxLookup, bc.readCanonicalHashStrict); err != nil {
			return fmt.Errorf("tx lookup stage: verify progress: %w", err)
		}
		return nil
	}
	if ceilingNum > 0 {
		// An unfrozen-index datadir may never have written a hot lookup.
		// Backfill each unverified height and checkpoint only complete batches.
		return bc.backfillLookupLocked(0, ceilingNum)
	}
	if err := rawdb.WriteStageProgressWithHash(bc.db, rawdb.StageTxLookup, ceilingNum, ceilingHash); err != nil {
		return fmt.Errorf("tx lookup stage: write baseline: %w", err)
	}
	return nil
}

func (bc *BlockChain) backfillLookupLocked(after, through uint64) error {
	batch := bc.db.NewBatch()
	defer batch.Close()
	first := max(after+1, bc.ancientTxIndexCoverage(), bc.LowestBlockNum())
	first = min(first, through)
	for n := first; n <= through; n++ {
		blk, ok, err := rawdb.ReadBlockStrict(bc.chaindb, n)
		if err != nil {
			return err
		}
		if !ok {
			return fmt.Errorf("tx lookup stage: missing canonical block %d", n)
		}
		if !rawdb.HasAncientTransactionIndex(bc.chaindb, n) {
			if err := rawdb.WriteTransactionIndices(batch, blk.Transactions(), n); err != nil {
				return err
			}
		}
		if n == through || batch.ValueSize() >= 4<<20 {
			if err := rawdb.WriteStageProgressWithHash(batch, rawdb.StageTxLookup, n, blk.Hash()); err != nil {
				return err
			}
			if err := batch.Write(); err != nil {
				return err
			}
			batch.Reset()
		}
	}
	return nil
}

// hydratePendingTxIndexLocked repopulates the bounded in-memory duplicate-tx
// window on startup when StageTxLookup lags the canonical head (used when
// UnfrozenTxIndex is not configured, e.g., lightweight in-memory test chains).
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
	start := max(row.BlockNum+1, bc.ancientTxIndexCoverage(), bc.LowestBlockNum())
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
		bc.recentTxBloom.AddBlock(n, blk.Transactions())
	}
	return nil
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
	skipped, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(bc.db)
	if err != nil {
		return fmt.Errorf("state history index stage: read skipped-through marker: %w", err)
	}
	if ok {
		if row.BlockNum > ceilingNum {
			batch := bc.db.NewBatch()
			defer batch.Close()
			if err := rawdb.WriteStageProgressWithHash(batch, rawdb.StageStateHistoryIndex, ceilingNum, ceilingHash); err != nil {
				return fmt.Errorf("state history index stage: clamp progress to durable ceiling: %w", err)
			}
			if hasSkipped && skipped > ceilingNum {
				if ceilingNum == 0 {
					if err := rawdb.DeleteStateHistoryIndexSkippedThrough(batch); err != nil {
						return fmt.Errorf("state history index stage: clear skipped-through marker: %w", err)
					}
				} else if err := rawdb.WriteStateHistoryIndexSkippedThrough(batch, ceilingNum); err != nil {
					return fmt.Errorf("state history index stage: clamp skipped-through marker: %w", err)
				}
			}
			if err := batch.Write(); err != nil {
				return fmt.Errorf("state history index stage: commit clamped progress: %w", err)
			}
			return nil
		}
		if _, _, err := rawdb.ReadVerifiedStageProgressBlockWithHashLookup(bc.db, rawdb.StageStateHistoryIndex, bc.readCanonicalHashStrict); err != nil {
			return fmt.Errorf("state history index stage: verify progress: %w", err)
		}
		if hasSkipped && skipped > row.BlockNum {
			if row.BlockNum == 0 {
				if err := rawdb.DeleteStateHistoryIndexSkippedThrough(bc.db); err != nil {
					return fmt.Errorf("state history index stage: clear oversized skipped-through marker: %w", err)
				}
			} else if err := rawdb.WriteStateHistoryIndexSkippedThrough(bc.db, row.BlockNum); err != nil {
				return fmt.Errorf("state history index stage: clamp oversized skipped-through marker: %w", err)
			}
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
	batch := bc.db.NewBatch()
	defer batch.Close()
	if err := rawdb.WriteStageProgressWithHash(batch, rawdb.StageStateHistoryIndex, baseline, hash); err != nil {
		return fmt.Errorf("state history index stage: write baseline: %w", err)
	}
	if hasSkipped {
		if err := rawdb.DeleteStateHistoryIndexSkippedThrough(batch); err != nil {
			return fmt.Errorf("state history index stage: clear stale skipped-through marker: %w", err)
		}
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("state history index stage: commit baseline: %w", err)
	}
	return nil
}

func (bc *BlockChain) rewindStateHistoryIndexStageLocked(blockNum uint64, hash tcommon.Hash) error {
	row, ok, err := rawdb.ReadStageProgressRow(bc.db, rawdb.StageStateHistoryIndex)
	if err != nil {
		return err
	}
	skipped, hasSkipped, err := rawdb.ReadStateHistoryIndexSkippedThrough(bc.db)
	if err != nil {
		return err
	}
	if !ok {
		if hasSkipped {
			return rawdb.DeleteStateHistoryIndexSkippedThrough(bc.db)
		}
		return nil
	}
	targetStage := blockNum
	if row.BlockNum < targetStage {
		targetStage = row.BlockNum
	}
	needStageWrite := row.BlockNum > blockNum || (row.BlockNum == blockNum && (!row.HasBlockHash || row.BlockHash != hash))
	needSkippedClamp := hasSkipped && skipped > targetStage
	if !needStageWrite && !needSkippedClamp {
		return nil
	}
	batch := bc.db.NewBatch()
	defer batch.Close()
	if needStageWrite {
		if err := rawdb.WriteStageProgressWithHash(batch, rawdb.StageStateHistoryIndex, blockNum, hash); err != nil {
			return err
		}
	}
	if needSkippedClamp {
		if targetStage == 0 {
			if err := rawdb.DeleteStateHistoryIndexSkippedThrough(batch); err != nil {
				return err
			}
		} else if err := rawdb.WriteStateHistoryIndexSkippedThrough(batch, targetStage); err != nil {
			return err
		}
	}
	return batch.Write()
}
