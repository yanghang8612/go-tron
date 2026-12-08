package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
	statesnapshots "github.com/tronprotocol/go-tron/core/state/snapshots"
)

const (
	defaultColdUnwindChunkBlocks uint64 = 512
	hotPreUnwindChunkBlocks      uint64 = 2048
)

// blockUnwinder restores a writable latest-state overlay from block n's post-state
// back to block n-1's post-state using hot history changesets when available,
// seamlessly falling back to cold state-snapshots read in bounded block chunks
// via the segment .idx index so memory stays bounded even on huge compacted segments.
type blockUnwinder struct {
	histDB          ethdb.KeyValueStore
	snapMgr         *statesnapshots.Manager
	coldChunkBlocks uint64
	coldWin         *cachedColdWindow
	hotCount        uint64
	coldHits        uint64
}

type cachedColdWindow struct {
	fromBlock uint64
	toBlock   uint64
	byBlock   map[uint64][]*rawdb.StateDomainChange
}

func newBlockUnwinder(histDB ethdb.KeyValueStore, snapMgr *statesnapshots.Manager, coldChunkBlocks uint64) *blockUnwinder {
	if coldChunkBlocks == 0 {
		coldChunkBlocks = defaultColdUnwindChunkBlocks
	}
	return &blockUnwinder{
		histDB:          histDB,
		snapMgr:         snapMgr,
		coldChunkBlocks: coldChunkBlocks,
	}
}

func isEarlierChange(a, b *rawdb.StateDomainChange) bool {
	if a.BlockNum != b.BlockNum {
		return a.BlockNum < b.BlockNum
	}
	if a.TxNum != b.TxNum {
		return a.TxNum < b.TxNum
	}
	return a.Seq < b.Seq
}

func changeKeyString(c *rawdb.StateDomainChange) (string, error) {
	switch c.FlatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		return string(rawdb.StateAccountLatestCommitmentKey(c.Owner)), nil
	case rawdb.StateFlatDomainKVLatest:
		if !kvdomains.IsRegistered(c.Domain) {
			return "", fmt.Errorf("unwind: unregistered KV domain %#04x", uint16(c.Domain))
		}
		return string(rawdb.StateKVLatestCommitmentKey(c.Owner, c.Generation, c.Domain, c.Key)), nil
	case rawdb.StateFlatDomainKVGeneration:
		return string(rawdb.StateKVGenerationCommitmentKey(c.Owner)), nil
	default:
		return "", fmt.Errorf("unwind: unknown flat domain %d", uint8(c.FlatDomain))
	}
}

func applyBeforeImage(batch ethdb.KeyValueWriter, c *rawdb.StateDomainChange) error {
	if c.PrevExists {
		switch c.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest:
			return rawdb.WriteStateAccountLatest(batch, c.Owner, c.Prev)
		case rawdb.StateFlatDomainKVLatest:
			return rawdb.WriteStateKVLatest(batch, c.Owner, c.Generation, c.Domain, c.Key, c.Prev)
		case rawdb.StateFlatDomainKVGeneration:
			if len(c.Prev) != 8 {
				return fmt.Errorf("unwind: bad KV generation prev length %d", len(c.Prev))
			}
			return rawdb.WriteStateKVGeneration(batch, c.Owner, binary.BigEndian.Uint64(c.Prev))
		default:
			return fmt.Errorf("unwind: unknown flat domain %d", uint8(c.FlatDomain))
		}
	}
	switch c.FlatDomain {
	case rawdb.StateFlatDomainAccountLatest:
		return rawdb.DeleteStateAccountLatest(batch, c.Owner)
	case rawdb.StateFlatDomainKVLatest:
		return rawdb.DeleteStateKVLatest(batch, c.Owner, c.Generation, c.Domain, c.Key)
	case rawdb.StateFlatDomainKVGeneration:
		return rawdb.DeleteStateKVGeneration(batch, c.Owner)
	default:
		return fmt.Errorf("unwind: unknown flat domain %d", uint8(c.FlatDomain))
	}
}

// UnwindBlock applies the earliest before-image for every key mutated during
// blockNum onto overlay, leaving overlay at the exact post-state of blockNum-1.
func (u *blockUnwinder) UnwindBlock(overlay ethdb.KeyValueStore, blockNum uint64) (int, error) {
	if blockNum == 0 {
		return 0, errors.New("unwind: cannot unwind genesis block 0")
	}
	// Prefer hot history when blockNum's tx-range is still present in hot history.
	if u.histDB != nil {
		_, hasHot, err := rawdb.ReadStateTxRange(u.histDB, blockNum)
		if err != nil {
			return 0, fmt.Errorf("read hot tx-range for block %d: %w", blockNum, err)
		}
		if hasHot {
			n, err := u.unwindFromHot(overlay, blockNum)
			if err != nil {
				return 0, err
			}
			u.hotCount++
			return n, nil
		}
	}
	if u.snapMgr == nil {
		return 0, fmt.Errorf("block %d pruned from hot history and no state-snapshots directory available", blockNum)
	}
	n, err := u.unwindFromCold(overlay, blockNum)
	if err != nil {
		return 0, err
	}
	u.coldHits++
	return n, nil
}

// UnwindRange fast-unwinds all blocks in (toBlock, fromBlock] onto overlay so
// overlay reflects the exact post-state of toBlock. Each hot or cold chunk
// coalesces mutations across the entire chunk into one earliest-before-image
// batch, avoiding redundant Pebble writes during shard pre-unwind.
func (u *blockUnwinder) UnwindRange(
	ctx context.Context,
	overlay ethdb.KeyValueStore,
	fromBlock, toBlock uint64,
	progressFn func(currentBlock, hotBlocks, coldBlocks uint64),
) error {
	if fromBlock <= toBlock {
		return nil
	}
	u.coldWin = nil

	cur := fromBlock
	for cur > toBlock {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		hasHot := false
		if u.histDB != nil {
			var err error
			_, hasHot, err = rawdb.ReadStateTxRange(u.histDB, cur)
			if err != nil {
				return fmt.Errorf("read hot tx-range for block %d: %w", cur, err)
			}
		}

		if hasHot {
			chunkStart := toBlock + 1
			if cur > hotPreUnwindChunkBlocks && cur-hotPreUnwindChunkBlocks+1 > chunkStart {
				chunkStart = cur - hotPreUnwindChunkBlocks + 1
			}
			earliest := make(map[string]*rawdb.StateDomainChange, 16384)
			actualStart := cur
			var hotBlocks uint64
			for b := cur; b >= chunkStart; b-- {
				_, ok, err := rawdb.ReadStateTxRange(u.histDB, b)
				if err != nil {
					return fmt.Errorf("read hot tx-range for block %d: %w", b, err)
				}
				if !ok {
					break
				}
				actualStart = b
				hotBlocks++
				if err := rawdb.IterateStateDomainChanges(u.histDB, b, func(c *rawdb.StateDomainChange) (bool, error) {
					sk, kerr := changeKeyString(c)
					if kerr != nil {
						return false, kerr
					}
					if prev, exists := earliest[sk]; !exists || isEarlierChange(c, prev) {
						earliest[sk] = c
					}
					return true, nil
				}); err != nil {
					return fmt.Errorf("pre-unwind hot changes block %d: %w", b, err)
				}
				if b == chunkStart {
					break
				}
			}
			if err := writeEarliestMap(overlay, earliest, actualStart, cur); err != nil {
				return err
			}
			u.hotCount += hotBlocks
			cur = actualStart - 1
			if progressFn != nil {
				progressFn(cur, u.hotCount, u.coldHits)
			}
			continue
		}

		if u.snapMgr == nil {
			return fmt.Errorf("block %d pruned from hot history and no state-snapshots directory available", cur)
		}

		chunkStart := toBlock + 1
		if cur > u.coldChunkBlocks && cur-u.coldChunkBlocks+1 > chunkStart {
			chunkStart = cur - u.coldChunkBlocks + 1
		}
		endTR, found, err := u.snapMgr.StateTxRangeForBlock(cur)
		if err != nil {
			return fmt.Errorf("cold tx-range endBlock %d: %w", cur, err)
		}
		if !found {
			return fmt.Errorf("block %d missing from cold state-snapshots", cur)
		}
		startTR, found, err := u.snapMgr.StateTxRangeForBlock(chunkStart)
		if err != nil {
			return fmt.Errorf("cold tx-range startBlock %d: %w", chunkStart, err)
		}
		if !found {
			chunkStart = cur
			startTR = endTR
		}

		earliest := make(map[string]*rawdb.StateDomainChange, 16384)
		err = u.snapMgr.IterateStateDomainChanges(startTR.BeginTxNum, endTR.EndTxNum, func(c *rawdb.StateDomainChange) (bool, error) {
			if c.BlockNum < chunkStart || c.BlockNum > cur {
				return true, nil
			}
			sk, kerr := changeKeyString(c)
			if kerr != nil {
				return false, kerr
			}
			if prev, exists := earliest[sk]; !exists || isEarlierChange(c, prev) {
				earliest[sk] = c
			}
			return true, nil
		})
		if err != nil {
			return fmt.Errorf("pre-unwind cold chunk [%d..%d] tx=[%d..%d]: %w", chunkStart, cur, startTR.BeginTxNum, endTR.EndTxNum, err)
		}
		if err := writeEarliestMap(overlay, earliest, chunkStart, cur); err != nil {
			return err
		}
		u.coldHits += cur - chunkStart + 1
		cur = chunkStart - 1
		if progressFn != nil {
			progressFn(cur, u.hotCount, u.coldHits)
		}
	}
	return nil
}

func writeEarliestMap(overlay ethdb.KeyValueStore, earliest map[string]*rawdb.StateDomainChange, startBlock, endBlock uint64) error {
	if len(earliest) == 0 {
		return nil
	}
	batch := overlay.NewBatch()
	defer batch.Close()
	for _, c := range earliest {
		if err := applyBeforeImage(batch, c); err != nil {
			return err
		}
		if batch.ValueSize() >= 16<<20 {
			if err := batch.Write(); err != nil {
				return fmt.Errorf("write pre-unwind batch [%d..%d]: %w", startBlock, endBlock, err)
			}
			batch.Reset()
		}
	}
	if batch.ValueSize() > 0 {
		if err := batch.Write(); err != nil {
			return fmt.Errorf("write pre-unwind batch [%d..%d]: %w", startBlock, endBlock, err)
		}
	}
	return nil
}

func (u *blockUnwinder) unwindFromHot(overlay ethdb.KeyValueStore, blockNum uint64) (int, error) {
	earliest := make(map[string]*rawdb.StateDomainChange, 256)
	err := rawdb.IterateStateDomainChanges(u.histDB, blockNum, func(c *rawdb.StateDomainChange) (bool, error) {
		sk, kerr := changeKeyString(c)
		if kerr != nil {
			return false, kerr
		}
		if prev, exists := earliest[sk]; !exists || isEarlierChange(c, prev) {
			earliest[sk] = c
		}
		return true, nil
	})
	if err != nil {
		return 0, fmt.Errorf("iterate hot changes block %d: %w", blockNum, err)
	}
	if len(earliest) == 0 {
		return 0, nil
	}
	batch := overlay.NewBatch()
	defer batch.Close()
	for _, c := range earliest {
		if werr := applyBeforeImage(batch, c); werr != nil {
			return 0, werr
		}
	}
	if err := batch.Write(); err != nil {
		return 0, fmt.Errorf("write hot unwind batch block %d: %w", blockNum, err)
	}
	return len(earliest), nil
}

func (u *blockUnwinder) unwindFromCold(overlay ethdb.KeyValueStore, blockNum uint64) (int, error) {
	if u.coldWin == nil || blockNum < u.coldWin.fromBlock || blockNum > u.coldWin.toBlock {
		if err := u.loadColdChunkEndingAt(blockNum); err != nil {
			return 0, err
		}
	}

	changes := u.coldWin.byBlock[blockNum]
	delete(u.coldWin.byBlock, blockNum)
	if len(changes) == 0 {
		return 0, nil
	}
	batch := overlay.NewBatch()
	defer batch.Close()
	for _, c := range changes {
		if err := applyBeforeImage(batch, c); err != nil {
			return 0, err
		}
	}
	if err := batch.Write(); err != nil {
		return 0, fmt.Errorf("write cold unwind batch block %d: %w", blockNum, err)
	}
	return len(changes), nil
}

func (u *blockUnwinder) loadColdChunkEndingAt(endBlock uint64) error {
	startBlock := uint64(1)
	if endBlock >= u.coldChunkBlocks {
		startBlock = endBlock - u.coldChunkBlocks + 1
	}

	endTR, found, err := u.snapMgr.StateTxRangeForBlock(endBlock)
	if err != nil {
		return fmt.Errorf("cold tx-range endBlock %d: %w", endBlock, err)
	}
	if !found {
		return fmt.Errorf("block %d missing from cold state-snapshots", endBlock)
	}

	startTR, found, err := u.snapMgr.StateTxRangeForBlock(startBlock)
	if err != nil {
		return fmt.Errorf("cold tx-range startBlock %d: %w", startBlock, err)
	}
	if !found {
		// Fall back to single block if startBlock is outside cold coverage.
		startBlock = endBlock
		startTR = endTR
	}

	// Stream only [startTR.BeginTxNum, endTR.EndTxNum] via segment .idx seek,
	// retaining only the earliest change per (blockNum, key) within the chunk.
	earliestPerBlock := make(map[uint64]map[string]*rawdb.StateDomainChange, int(endBlock-startBlock+1))
	err = u.snapMgr.IterateStateDomainChanges(startTR.BeginTxNum, endTR.EndTxNum, func(c *rawdb.StateDomainChange) (bool, error) {
		if c.BlockNum < startBlock || c.BlockNum > endBlock {
			return true, nil
		}
		sk, kerr := changeKeyString(c)
		if kerr != nil {
			return false, kerr
		}
		m := earliestPerBlock[c.BlockNum]
		if m == nil {
			m = make(map[string]*rawdb.StateDomainChange, 64)
			earliestPerBlock[c.BlockNum] = m
		}
		if prev, exists := m[sk]; !exists || isEarlierChange(c, prev) {
			m[sk] = c
		}
		return true, nil
	})
	if err != nil {
		return fmt.Errorf("stream cold chunk [%d..%d] tx=[%d..%d]: %w", startBlock, endBlock, startTR.BeginTxNum, endTR.EndTxNum, err)
	}
	byBlock := make(map[uint64][]*rawdb.StateDomainChange, len(earliestPerBlock))
	for b, m := range earliestPerBlock {
		list := make([]*rawdb.StateDomainChange, 0, len(m))
		for _, c := range m {
			list = append(list, c)
		}
		byBlock[b] = list
	}
	u.coldWin = &cachedColdWindow{
		fromBlock: startBlock,
		toBlock:   endBlock,
		byBlock:   byBlock,
	}
	return nil
}
