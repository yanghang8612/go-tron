package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/archivejournal"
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
	journal         *archivejournal.ReadOnlyStateJournalIndex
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
	byBlock   map[uint64]map[string]*rawdb.StateDomainChange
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
	earliest := make(map[string]*rawdb.StateDomainChange, 256)
	hot, err := u.collectBlock(context.Background(), blockNum, earliest)
	if err != nil {
		return 0, err
	}
	if err := writeEarliestMap(overlay, earliest, blockNum, blockNum); err != nil {
		return 0, err
	}
	if hot {
		u.hotCount++
	} else {
		u.coldHits++
	}
	return len(earliest), nil
}

// collectBlock uses the same tier selection for single-block replay and
// coalesced range unwinds. A range at a snapshot cut is only metadata.
func (u *blockUnwinder) collectBlock(ctx context.Context, block uint64, earliest map[string]*rawdb.StateDomainChange) (bool, error) {
	var seen bool
	visit := func(c *rawdb.StateDomainChange) (bool, error) {
		key, err := changeKeyString(c)
		if err != nil {
			return false, err
		}
		seen = true
		if prev := earliest[key]; prev == nil || isEarlierChange(c, prev) {
			earliest[key] = c
		}
		return true, nil
	}

	var tr *rawdb.StateTxRange
	if u.histDB != nil {
		var err error
		tr, _, err = rawdb.ReadStateTxRange(u.histDB, block)
		if err != nil {
			return false, fmt.Errorf("read hot tx-range for block %d: %w", block, err)
		}
		if tr != nil {
			if err := rawdb.IterateStateDomainChangesContext(ctx, u.histDB, block, visit); err != nil {
				return false, fmt.Errorf("hot changes block %d: %w", block, err)
			}
			if seen {
				return true, nil
			}
		}
	}
	if u.journal.HasBlock(block) {
		if err := u.journal.IterateStateDomainChanges(ctx, block, block, visit); err != nil {
			return false, fmt.Errorf("journal changes block %d: %w", block, err)
		}
		if seen {
			return true, nil
		}
		jr, _, err := u.journal.ReadStateTxRange(block)
		if err != nil {
			return false, fmt.Errorf("journal tx-range block %d: %w", block, err)
		}
		if tr == nil || jr.EndTxNum > jr.BeginTxNum {
			tr = jr
		}
	}
	hasHotRange := tr != nil
	if u.snapMgr != nil {
		if u.coldWin == nil || block < u.coldWin.fromBlock || block > u.coldWin.toBlock {
			if err := u.loadColdChunkEndingAt(block, tr); err != nil {
				return false, err
			}
		}
		if changes := u.coldWin.byBlock[block]; len(changes) > 0 {
			for key, c := range changes {
				if prev := earliest[key]; prev == nil || isEarlierChange(c, prev) {
					earliest[key] = c
				}
			}
			return false, nil
		}
		// Empty blocks are valid, but an uncovered block inside a cached
		// window is not. Check each empty block's own range.
		cold, ok, err := u.snapMgr.StateTxRangeForBlock(block)
		if err != nil {
			return false, fmt.Errorf("cold tx-range block %d: %w", block, err)
		}
		if ok && (tr == nil || cold.EndTxNum > cold.BeginTxNum) {
			tr = cold
		}
	}
	if tr == nil {
		return false, fmt.Errorf("block %d missing from hot history, journal and cold state-snapshots", block)
	}
	if tr.EndTxNum > tr.BeginTxNum {
		return false, fmt.Errorf("block %d missing changesets for tx range [%d,%d] in hot history, journal and cold state-snapshots", block, tr.BeginTxNum, tr.EndTxNum)
	}
	return hasHotRange, nil
}

// UnwindRange coalesces the earliest before-images across each bounded
// chunk, including chunks that straddle journal and snapshot boundaries.
func (u *blockUnwinder) UnwindRange(
	ctx context.Context,
	overlay ethdb.KeyValueStore,
	fromBlock, toBlock uint64,
	progressFn func(currentBlock, hotBlocks, coldBlocks uint64),
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	u.coldWin = nil
	for cur := fromBlock; cur > toBlock; {
		earliest := make(map[string]*rawdb.StateDomainChange, 16384)
		end := cur
		var hot, cold uint64
		for cur > toBlock && hot < hotPreUnwindChunkBlocks && cold < u.coldChunkBlocks {
			if err := ctx.Err(); err != nil {
				return err
			}
			isHot, err := u.collectBlock(ctx, cur, earliest)
			if err != nil {
				return err
			}
			if isHot {
				hot++
			} else {
				cold++
			}
			cur--
		}
		if err := writeEarliestMap(overlay, earliest, cur+1, end); err != nil {
			return err
		}
		u.hotCount += hot
		u.coldHits += cold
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

func (u *blockUnwinder) loadColdChunkEndingAt(endBlock uint64, fallback *rawdb.StateTxRange) error {
	startBlock := uint64(1)
	if endBlock >= u.coldChunkBlocks {
		startBlock = endBlock - u.coldChunkBlocks + 1
	}

	endTR, found, err := u.snapMgr.StateTxRangeForBlock(endBlock)
	if err != nil {
		return fmt.Errorf("cold tx-range endBlock %d: %w", endBlock, err)
	}
	if !found {
		if fallback == nil {
			return fmt.Errorf("block %d missing from cold state-snapshots", endBlock)
		}
		endTR = fallback
		startBlock = endBlock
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
	u.coldWin = &cachedColdWindow{
		fromBlock: startBlock,
		toBlock:   endBlock,
		byBlock:   earliestPerBlock,
	}
	return nil
}
