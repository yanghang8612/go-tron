package snapshots

import (
	"errors"
	"fmt"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

type HotHistoryPruneDecision struct {
	DeleteTxRange      bool
	DeleteHistoryBlock bool
	// Stop ends the ordered scan after applying this decision to the current
	// in-memory plan. It is a normal boundary, not an error. Snap pruning uses
	// it at the first uncovered tx range so a later covered range cannot advance
	// the durable hot-prune cursor across a coverage gap.
	Stop bool
}

type HotHistoryPruneOptions struct {
	MaxBlocks  int
	StartBlock uint64
	// Decide synchronously classifies one fixed-size tx range. Pass the row by
	// value so borrowed iteration cannot leak an ephemeral callback pointer and
	// does not force one heap allocation per scanned block.
	Decide func(rawdb.StateTxRange) (HotHistoryPruneDecision, error)
	// VerifyTxRangeDeletes, when set, runs after Decide finishes collecting the
	// delete plan and before any hot history or tx-range mutation executes. It
	// receives the ordered candidate rows with DeleteTxRange=true and returns
	// the verified contiguous prefix length that may safely be deleted; any
	// candidates at or after that prefix keep their hot tx-range intact.
	VerifyTxRangeDeletes func([]rawdb.StateTxRange) (int, error)
}

type HotHistoryPruneStats struct {
	DeletedTxRanges          int
	DeletedHistoryBlocks     int
	MaxDeletedHistoryBlock   uint64
	MaxDeletedHistoryBlockTx uint64
}

// PruneHotHistory owns the hot history metadata lifecycle for a registered
// history domain: tx-range discovery, hot block deletion, and tx-range deletion.
func (cfg DomainCfg) PruneHotHistory(db rawdb.StateKVLatestStore, opts HotHistoryPruneOptions) (HotHistoryPruneStats, error) {
	if db == nil {
		return HotHistoryPruneStats{}, errors.New("snapshots: nil hot history database")
	}
	if !cfg.HasHistory {
		return HotHistoryPruneStats{}, fmt.Errorf("snapshots: %s is not a history domain", cfg.Dataset)
	}
	if cfg.IterateHotHistoryTxRanges == nil {
		return HotHistoryPruneStats{}, fmt.Errorf("snapshots: %s missing hot history tx-range iterator", cfg.Dataset)
	}
	if cfg.DeleteHotHistoryBlock == nil {
		return HotHistoryPruneStats{}, fmt.Errorf("snapshots: %s missing hot history block deleter", cfg.Dataset)
	}
	if cfg.DeleteHotHistoryTxRange == nil {
		return HotHistoryPruneStats{}, fmt.Errorf("snapshots: %s missing hot history tx-range deleter", cfg.Dataset)
	}
	if opts.Decide == nil {
		return HotHistoryPruneStats{}, errors.New("snapshots: missing hot history prune decision callback")
	}

	var blocks []hotHistoryPruneBlock
	var txRangeCandidates []rawdb.StateTxRange
	visit := func(row *rawdb.StateTxRange) (bool, error) {
		if row == nil {
			return false, errors.New("snapshots: nil hot history tx range")
		}
		if row.EndTxNum < row.BeginTxNum {
			return false, fmt.Errorf("snapshots: hot history tx range for block %d is inverted", row.BlockNum)
		}
		decision, err := opts.Decide(*row)
		if err != nil {
			return false, err
		}
		if !decision.DeleteHistoryBlock && !decision.DeleteTxRange {
			return !decision.Stop, nil
		}
		blocks = append(blocks, hotHistoryPruneBlock{
			blockNum:           row.BlockNum,
			endTxNum:           row.EndTxNum,
			deleteHistoryBlock: decision.DeleteHistoryBlock,
			deleteTxRange:      decision.DeleteTxRange,
		})
		if decision.DeleteTxRange && opts.VerifyTxRangeDeletes != nil {
			txRangeCandidates = append(txRangeCandidates, *row)
		}
		if decision.Stop {
			return false, nil
		}
		if opts.MaxBlocks > 0 && len(blocks) >= opts.MaxBlocks {
			return false, nil
		}
		return true, nil
	}
	var err error
	// Pruning never retains callback rows: visit copies the fixed fields it
	// needs into the delete plan below. Prefer the borrowed iterator for both
	// the initial pass and resumed passes so the hot loop does not reflection-
	// decode and allocate one StateTxRange for every physical row it examines.
	if cfg.IterateHotHistoryTxRangeBorrowed != nil {
		err = cfg.IterateHotHistoryTxRangeBorrowed(db, opts.StartBlock, ^uint64(0), visit)
	} else if opts.StartBlock == 0 {
		err = cfg.IterateHotHistoryTxRanges(db, visit)
	} else if cfg.IterateHotHistoryTxRangeBlocks == nil {
		return HotHistoryPruneStats{}, fmt.Errorf("snapshots: %s missing ranged hot history tx-range iterator", cfg.Dataset)
	} else {
		err = cfg.IterateHotHistoryTxRangeBlocks(db, opts.StartBlock, ^uint64(0), visit)
	}
	if err != nil {
		return HotHistoryPruneStats{}, err
	}
	if opts.VerifyTxRangeDeletes != nil && len(txRangeCandidates) > 0 {
		verified, err := opts.VerifyTxRangeDeletes(txRangeCandidates)
		if err != nil {
			return HotHistoryPruneStats{}, err
		}
		if verified < 0 {
			verified = 0
		}
		if verified < len(txRangeCandidates) {
			seen := 0
			for i := range blocks {
				if !blocks[i].deleteTxRange {
					continue
				}
				if seen >= verified {
					blocks[i].deleteTxRange = false
				}
				seen++
			}
		}
	}

	var stats HotHistoryPruneStats
	if cfg.DeleteHotHistoryBlocks != nil {
		deleteBlocks := make([]uint64, 0, len(blocks))
		for _, block := range blocks {
			if block.deleteHistoryBlock {
				deleteBlocks = append(deleteBlocks, block.blockNum)
			}
		}
		if len(deleteBlocks) > 0 {
			if err := cfg.DeleteHotHistoryBlocks(db, deleteBlocks); err != nil {
				return HotHistoryPruneStats{}, err
			}
		}
		stats.DeletedHistoryBlocks = len(deleteBlocks)
	}
	_, supportsRangeDelete := db.(interface{ DeleteRange(start, end []byte) error })
	const minTxRangeDeleteRun = 64
	var (
		txRunActive bool
		txRunFirst  uint64
		txRunLast   uint64
	)
	flushTxRangeRun := func() error {
		if !txRunActive {
			return nil
		}
		runLen := txRunLast - txRunFirst + 1
		if supportsRangeDelete && cfg.DeleteHotHistoryTxRangeBlocks != nil && runLen >= minTxRangeDeleteRun {
			if err := cfg.DeleteHotHistoryTxRangeBlocks(db, txRunFirst, txRunLast); err != nil {
				return err
			}
			stats.DeletedTxRanges += int(runLen)
		} else {
			for blockNum := txRunFirst; ; blockNum++ {
				if err := cfg.DeleteHotHistoryTxRange(db, blockNum); err != nil {
					return err
				}
				stats.DeletedTxRanges++
				if blockNum == txRunLast {
					break
				}
			}
		}
		txRunActive = false
		return nil
	}
	for _, block := range blocks {
		if block.deleteHistoryBlock && cfg.DeleteHotHistoryBlocks == nil {
			if err := cfg.DeleteHotHistoryBlock(db, block.blockNum); err != nil {
				return HotHistoryPruneStats{}, err
			}
			stats.DeletedHistoryBlocks++
		}
		if block.deleteHistoryBlock {
			stats.MaxDeletedHistoryBlock = max(stats.MaxDeletedHistoryBlock, block.blockNum)
			stats.MaxDeletedHistoryBlockTx = max(stats.MaxDeletedHistoryBlockTx, block.endTxNum)
		}
		if block.deleteTxRange {
			if txRunActive && txRunLast != ^uint64(0) && block.blockNum == txRunLast+1 {
				txRunLast = block.blockNum
			} else {
				if err := flushTxRangeRun(); err != nil {
					return HotHistoryPruneStats{}, err
				}
				txRunActive = true
				txRunFirst = block.blockNum
				txRunLast = block.blockNum
			}
		}
	}
	if err := flushTxRangeRun(); err != nil {
		return HotHistoryPruneStats{}, err
	}
	return stats, nil
}

type hotHistoryPruneBlock struct {
	blockNum           uint64
	endTxNum           uint64
	deleteHistoryBlock bool
	deleteTxRange      bool
}
