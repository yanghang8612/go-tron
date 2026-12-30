package snapshots

import (
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

type HotHistoryTxRangeReader func(db ethdb.KeyValueReader, blockNum uint64) (*rawdb.StateTxRange, bool, error)

type HotHistoryTxRangeChangeIterator func(db ethdb.Iteratee, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error

func StateDomainHistoryTxRangeForBlock(db ethdb.KeyValueReader, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return nil, false, errors.New("snapshots: missing state-domain history config")
	}
	return cfg.HotHistoryTxRangeForBlock(db, blockNum)
}

func StateDomainHistoryTxNumAtBlockEnd(db ethdb.KeyValueReader, blockNum uint64) (uint64, error) {
	cfg, ok := DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return 0, errors.New("snapshots: missing state-domain history config")
	}
	return cfg.HotHistoryTxNumAtBlockEnd(db, blockNum)
}

func (cfg DomainCfg) HotHistoryTxRangeForBlock(db ethdb.KeyValueReader, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if db == nil {
		return nil, false, errors.New("snapshots: nil hot history database")
	}
	if !cfg.HasHistory {
		return nil, false, fmt.Errorf("snapshots: %s is not a history domain", cfg.Dataset)
	}
	if cfg.ReadHotHistoryTxRange == nil {
		return nil, false, fmt.Errorf("snapshots: %s missing hot history tx-range reader", cfg.Dataset)
	}
	row, ok, err := cfg.ReadHotHistoryTxRange(db, blockNum)
	if err != nil || !ok {
		return nil, ok, err
	}
	if row.EndTxNum < row.BeginTxNum {
		return nil, false, fmt.Errorf("snapshots: hot history tx range for block %d is inverted", row.BlockNum)
	}
	rowCopy := *row
	return &rowCopy, true, nil
}

func (cfg DomainCfg) HotHistoryTxNumAtBlockEnd(db ethdb.KeyValueReader, blockNum uint64) (uint64, error) {
	row, ok, err := cfg.HotHistoryTxRangeForBlock(db, blockNum)
	if err != nil {
		return 0, err
	}
	if ok {
		return row.EndTxNum, nil
	}
	floor := blockNum
	if blockNum > 0 {
		if head, hasHead, headErr := rawdb.ReadStateCommitmentHead(db); headErr == nil && hasHead && head.BlockNum <= blockNum {
			candidate := head.TxNum + (blockNum - head.BlockNum)
			if candidate > floor {
				floor = candidate
			}
		}
		if prunedTx, hasPrune, pruneErr := rawdb.ReadStageProgress(db, rawdb.StageSnapshotHotPrune); pruneErr == nil && hasPrune && prunedTx > floor {
			// SnapshotHotPrune is a txNum, not a block number. Without its
			// block watermark it cannot safely bound an earlier query.
			if pruneBlock, ok, err := rawdb.ReadStageProgress(db, rawdb.StageSnapshotPrune); err == nil && ok && pruneBlock <= blockNum {
				floor = prunedTx
			}
		}
		if idxBlock, hasIdx, idxErr := rawdb.ReadStageProgress(db, rawdb.StageStateHistoryIndex); idxErr == nil && hasIdx && idxBlock > 0 && idxBlock < blockNum {
			if idxRow, hasIdxRow, rowErr := cfg.HotHistoryTxRangeForBlock(db, idxBlock); rowErr == nil && hasIdxRow {
				candidate := idxRow.EndTxNum + (blockNum - idxBlock)
				if candidate > floor {
					floor = candidate
				}
			}
		}
		if itdb, canIter := db.(ethdb.Iteratee); canIter {
			if prevBlock, prevEnd, hasPrev, prevErr := maxHotHistoryTxRangeBefore(cfg, db, itdb, blockNum); prevErr != nil {
				return 0, prevErr
			} else if hasPrev {
				candidate := prevEnd + (blockNum - prevBlock)
				if candidate > floor {
					floor = candidate
				}
			}
		}
	}
	return floor, nil
}

func maxHotHistoryTxRangeBefore(cfg DomainCfg, db ethdb.KeyValueReader, itdb ethdb.Iteratee, upperExclusive uint64) (uint64, uint64, bool, error) {
	if upperExclusive == 0 {
		return 0, 0, false, nil
	}
	hasAtOrAbove := func(lo uint64) (uint64, bool, error) {
		if lo >= upperExclusive {
			return 0, false, nil
		}
		var (
			foundBlk uint64
			found    bool
		)
		err := rawdb.IterateStateTxRangesByBlockRange(itdb, lo, upperExclusive-1, func(row *rawdb.StateTxRange) (bool, error) {
			foundBlk = row.BlockNum
			found = true
			return false, nil
		})
		if err != nil {
			return 0, false, err
		}
		return foundBlk, found, nil
	}
	firstBlk, hasAny, err := hasAtOrAbove(0)
	if err != nil || !hasAny {
		return 0, 0, false, err
	}
	bestBlk := firstBlk
	lo := firstBlk + 1
	hi := upperExclusive
	for lo < hi {
		mid := lo + (hi-lo)/2
		foundBlk, ok, err := hasAtOrAbove(mid)
		if err != nil {
			return 0, 0, false, err
		}
		if ok {
			bestBlk = foundBlk
			lo = foundBlk + 1
		} else {
			hi = mid
		}
	}
	row, ok, err := cfg.HotHistoryTxRangeForBlock(db, bestBlk)
	if err != nil || !ok {
		return 0, 0, false, err
	}
	return bestBlk, row.EndTxNum, true, nil
}

func (cfg DomainCfg) IterateHotHistoryChangesByTxRange(db ethdb.Iteratee, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if db == nil {
		return errors.New("snapshots: nil hot history database")
	}
	if !cfg.HasHistory {
		return fmt.Errorf("snapshots: %s is not a history domain", cfg.Dataset)
	}
	if cfg.IterateHotHistoryTxRangeChanges == nil {
		return fmt.Errorf("snapshots: %s missing hot history tx-range change iterator", cfg.Dataset)
	}
	return cfg.IterateHotHistoryTxRangeChanges(db, fromTxNum, toTxNum, fn)
}
