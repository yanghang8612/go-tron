package snapshots

import (
	"errors"
	"fmt"
	"sort"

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
	// AtomicChunkBlocks, when > 0, groups non-guarded hot-history block and
	// tx-range deletions into bounded chunks and calls FlushChunk after each
	// chunk so changesets and their tx-ranges commit together in one batch.
	AtomicChunkBlocks int
	// FlushChunk commits the caller's pending batch after each atomic chunk.
	FlushChunk func() error
	// DeleteHotHistoryChunk, when set, replaces cfg.DeleteHotHistoryBlocks and
	// receives a per-chunk deleteTxRanges callback so guarded range pruning can
	// enqueue each chunk's changesets and matching tx-ranges into the same
	// atomic batch before flushing.
	DeleteHotHistoryChunk func(db rawdb.StateKVLatestStore, blocks []uint64, deleteTxRanges func(rawdb.StateKVLatestStore, []uint64) (int, error)) error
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
	exitPrune := rawdb.EnterHotHistoryPrune()
	defer exitPrune()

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
					blocks = blocks[:i]
					break
				}
				seen++
			}
		}
	}

	var stats HotHistoryPruneStats
	const minTxRangeDeleteRun = 64
	deleteTxRangeNums := func(store rawdb.StateKVLatestStore, nums []uint64) (int, error) {
		if len(nums) == 0 {
			return 0, nil
		}
		_, storeSupportsRangeDelete := store.(interface{ DeleteRange(start, end []byte) error })
		var (
			deleted     int
			txRunActive bool
			txRunFirst  uint64
			txRunLast   uint64
		)
		flushRun := func() error {
			if !txRunActive {
				return nil
			}
			runLen := txRunLast - txRunFirst + 1
			if storeSupportsRangeDelete && cfg.DeleteHotHistoryTxRangeBlocks != nil && runLen >= minTxRangeDeleteRun {
				if err := cfg.DeleteHotHistoryTxRangeBlocks(store, txRunFirst, txRunLast); err != nil {
					return err
				}
				deleted += int(runLen)
			} else {
				for blockNum := txRunFirst; ; blockNum++ {
					if err := cfg.DeleteHotHistoryTxRange(store, blockNum); err != nil {
						return err
					}
					deleted++
					if blockNum == txRunLast {
						break
					}
				}
			}
			txRunActive = false
			return nil
		}
		for _, blockNum := range nums {
			if txRunActive && txRunLast != ^uint64(0) && blockNum == txRunLast+1 {
				txRunLast = blockNum
			} else {
				if err := flushRun(); err != nil {
					return deleted, err
				}
				txRunActive = true
				txRunFirst = blockNum
				txRunLast = blockNum
			}
		}
		if err := flushRun(); err != nil {
			return deleted, err
		}
		return deleted, nil
	}

	if opts.DeleteHotHistoryChunk != nil {
		deleteBlocks := make([]uint64, 0, len(blocks))
		for _, block := range blocks {
			if block.deleteHistoryBlock {
				deleteBlocks = append(deleteBlocks, block.blockNum)
			}
		}
		handledTxRange := make([]bool, len(blocks))
		deleteChunkTxRanges := func(store rawdb.StateKVLatestStore, part []uint64) (int, error) {
			if len(part) == 0 {
				return 0, nil
			}
			idx := sort.Search(len(blocks), func(i int) bool { return blocks[i].blockNum >= part[0] })
			eligible := make([]uint64, 0, len(part))
			eligibleIdx := make([]int, 0, len(part))
			for _, b := range part {
				for idx < len(blocks) && blocks[idx].blockNum < b {
					idx++
				}
				if idx < len(blocks) && blocks[idx].blockNum == b && blocks[idx].deleteTxRange && !handledTxRange[idx] {
					eligible = append(eligible, b)
					eligibleIdx = append(eligibleIdx, idx)
				}
			}
			n, err := deleteTxRangeNums(store, eligible)
			if err != nil {
				return 0, err
			}
			for _, i := range eligibleIdx {
				handledTxRange[i] = true
			}
			stats.DeletedTxRanges += n
			return n, nil
		}
		if len(deleteBlocks) > 0 {
			if err := opts.DeleteHotHistoryChunk(db, deleteBlocks, deleteChunkTxRanges); err != nil {
				return HotHistoryPruneStats{}, err
			}
		}
		var remainingTx []uint64
		for i, block := range blocks {
			if block.deleteHistoryBlock {
				stats.DeletedHistoryBlocks++
				stats.MaxDeletedHistoryBlock = max(stats.MaxDeletedHistoryBlock, block.blockNum)
				stats.MaxDeletedHistoryBlockTx = max(stats.MaxDeletedHistoryBlockTx, block.endTxNum)
			}
			if block.deleteTxRange && !handledTxRange[i] {
				remainingTx = append(remainingTx, block.blockNum)
			}
		}
		if len(remainingTx) > 0 {
			n, err := deleteTxRangeNums(db, remainingTx)
			if err != nil {
				return HotHistoryPruneStats{}, err
			}
			stats.DeletedTxRanges += n
			if opts.FlushChunk != nil {
				if err := opts.FlushChunk(); err != nil {
					return HotHistoryPruneStats{}, err
				}
			}
		}
		return stats, nil
	}

	if opts.AtomicChunkBlocks > 0 {
		chunkSize := opts.AtomicChunkBlocks
		for start := 0; start < len(blocks); start += chunkSize {
			end := min(start+chunkSize, len(blocks))
			chunk := blocks[start:end]
			chunkHistory := make([]uint64, 0, len(chunk))
			chunkTx := make([]uint64, 0, len(chunk))
			for _, block := range chunk {
				if block.deleteHistoryBlock {
					chunkHistory = append(chunkHistory, block.blockNum)
				}
				if block.deleteTxRange {
					chunkTx = append(chunkTx, block.blockNum)
				}
			}
			if len(chunkHistory) > 0 {
				if cfg.DeleteHotHistoryBlocks != nil {
					if err := cfg.DeleteHotHistoryBlocks(db, chunkHistory); err != nil {
						return HotHistoryPruneStats{}, err
					}
				} else {
					for _, blockNum := range chunkHistory {
						if err := cfg.DeleteHotHistoryBlock(db, blockNum); err != nil {
							return HotHistoryPruneStats{}, err
						}
					}
				}
			}
			if len(chunkTx) > 0 {
				n, err := deleteTxRangeNums(db, chunkTx)
				if err != nil {
					return HotHistoryPruneStats{}, err
				}
				stats.DeletedTxRanges += n
			}
			if opts.FlushChunk != nil {
				if err := opts.FlushChunk(); err != nil {
					return HotHistoryPruneStats{}, err
				}
			}
			for _, block := range chunk {
				if block.deleteHistoryBlock {
					stats.DeletedHistoryBlocks++
					stats.MaxDeletedHistoryBlock = max(stats.MaxDeletedHistoryBlock, block.blockNum)
					stats.MaxDeletedHistoryBlockTx = max(stats.MaxDeletedHistoryBlockTx, block.endTxNum)
				}
			}
		}
		return stats, nil
	}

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
	var txNums []uint64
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
			txNums = append(txNums, block.blockNum)
		}
	}
	n, err := deleteTxRangeNums(db, txNums)
	if err != nil {
		return HotHistoryPruneStats{}, err
	}
	stats.DeletedTxRanges += n
	return stats, nil
}

type hotHistoryPruneBlock struct {
	blockNum           uint64
	endTxNum           uint64
	deleteHistoryBlock bool
	deleteTxRange      bool
}
