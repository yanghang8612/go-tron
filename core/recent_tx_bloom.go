package core

import (
	"encoding/binary"
	"sync"

	"github.com/ethereum/go-ethereum/metrics"
	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

const (
	// recentTxBloomSegmentBlocks is the number of canonical blocks covered by
	// one ring segment. 18 segments cover 73,728 blocks, guaranteeing a full
	// 4,096-block safety margin beyond recentTxWindowBlocks (65,536) even when
	// sig_prefetch batches lag slightly behind head across an epoch rollover.
	recentTxBloomSegmentBlocks uint64 = 4096
	recentTxBloomSegments             = 18

	// Each segment is a 2 MiB cache-line-blocked Bloom filter (32,768 blocks of
	// 512 bits / 8 uint64 words each = 262,144 uint64 words, zero Go pointers).
	// Across all 18 segments, maximum steady-state memory is 36 MiB (GC-invisible).
	// Every segment lookup touches strictly 1 CPU cache line (7 probes inside the
	// same 64-byte block) derived directly from independent bit slices of the
	// 32-byte SHA-256 transaction hash.
	recentTxBloomBlockWords       = 8
	recentTxBloomBlocksPerSegment = 1 << 15 // 32,768 cache-line blocks = 2 MiB
	recentTxBloomBlockMask        = recentTxBloomBlocksPerSegment - 1
	recentTxBloomSegmentWords     = recentTxBloomBlocksPerSegment * recentTxBloomBlockWords
)

var (
	txDupBloomHitsCounter                = metrics.NewRegisteredCounter("core/tx_dup/bloom/hits", nil)
	txDupBloomFallthroughCounter         = metrics.NewRegisteredCounter("core/tx_dup/bloom/fallthroughs", nil)
	txDupBloomPrecheckHitsCounter        = metrics.NewRegisteredCounter("core/tx_dup/bloom/precheck_hits", nil)
	txDupBloomPrecheckFallthroughCounter = metrics.NewRegisteredCounter("core/tx_dup/bloom/precheck_fallthroughs", nil)
	txDupBloomFgHitsCounter              = metrics.NewRegisteredCounter("core/tx_dup/bloom/fg_hits", nil)
	txDupBloomFgFallthroughCounter       = metrics.NewRegisteredCounter("core/tx_dup/bloom/fg_fallthroughs", nil)
)

type recentTxBloomSegment struct {
	words       []uint64
	epoch       uint64
	initialized bool
}

// recentTxBloom maintains an in-memory, GC-invisible rolling Bloom window over
// canonical transaction hashes committed since startup/reset.
//
// Soundness invariant (0% false negatives):
//   - ResetAfter(head) sets coveredFrom = head+1 and hasBlocks = false, so
//     lookups always fall through to chaindb until at least recentTxWindowBlocks
//     (65,536) contiguous post-startup blocks have been observed.
//   - AddBlock(blockNum, txs) is called on the serialized canonical commit path
//     before blockNum is published as currentBlock, pruned from pendingTxIndex,
//     or advances BumpPruneGeneration on non-deferred sync commits. Non-contiguous
//     forward gaps reset coverage.
//   - RewindAfter(keepBlock) clamps coveredThrough down to keepBlock (or resets
//     if keepBlock < coveredFrom); residual bits from rolled-back fork blocks
//     can only cause harmless false positives that fall through to chaindb.
type recentTxBloom struct {
	mu             sync.RWMutex
	initialized    bool
	hasBlocks      bool
	coveredFrom    uint64
	coveredThrough uint64
	segments       [recentTxBloomSegments]recentTxBloomSegment
}

// ResetAfter discards prior coverage and begins tracking contiguous canonical
// blocks strictly above headBlock (starting at headBlock+1).
func (b *recentTxBloom) ResetAfter(headBlock uint64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.resetAfterLocked(headBlock)
	b.mu.Unlock()
}

func (b *recentTxBloom) resetAfterLocked(headBlock uint64) {
	b.initialized = true
	b.hasBlocks = false
	b.coveredFrom = headBlock + 1
	b.coveredThrough = headBlock
	for i := range b.segments {
		b.segments[i] = recentTxBloomSegment{}
	}
}

// RewindAfter adjusts coverage after canonical rewind to keepBlock. Bits from
// rolled-back blocks > keepBlock remain harmless false positives until their
// ring slot is naturally recycled; if keepBlock falls below coveredFrom, the
// window resets completely.
func (b *recentTxBloom) RewindAfter(keepBlock uint64) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.initialized {
		return
	}
	if !b.hasBlocks || keepBlock < b.coveredFrom {
		b.resetAfterLocked(keepBlock)
		return
	}
	if keepBlock < b.coveredThrough {
		b.coveredThrough = keepBlock
	}
}

// AddBlock records every transaction hash in canonical block blockNum. Must be
// called on the canonical commit path before blockNum is published as
// currentBlock, pruned from pendingTxIndex, or triggers BumpPruneGeneration on
// non-deferred sync commits.
func (b *recentTxBloom) AddBlock(blockNum uint64, txs []*types.Transaction) {
	if b == nil || blockNum == 0 {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	if !b.initialized {
		b.initialized = true
		b.hasBlocks = true
		b.coveredFrom = blockNum
		b.coveredThrough = blockNum
	} else if !b.hasBlocks {
		if blockNum < b.coveredFrom {
			return
		}
		if blockNum > b.coveredFrom {
			b.resetAfterLocked(blockNum - 1)
		}
		b.hasBlocks = true
		b.coveredThrough = blockNum
	} else {
		if blockNum < b.coveredFrom {
			return
		}
		if blockNum == b.coveredThrough+1 {
			b.coveredThrough = blockNum
		} else if blockNum > b.coveredThrough+1 {
			// Non-contiguous jump: never assume skipped heights were seen.
			b.resetAfterLocked(blockNum - 1)
			b.hasBlocks = true
			b.coveredThrough = blockNum
		}
	}

	epoch := blockNum / recentTxBloomSegmentBlocks
	slot := epoch % recentTxBloomSegments
	seg := &b.segments[slot]
	if !seg.initialized {
		seg.initialized = true
		seg.epoch = epoch
	} else if seg.epoch != epoch {
		if epoch < seg.epoch {
			// Defensive guard against corrupted/non-monotonic caller state.
			b.resetAfterLocked(blockNum - 1)
			b.hasBlocks = true
			b.coveredThrough = blockNum
			seg.initialized = true
			seg.epoch = epoch
		} else {
			if epoch >= recentTxBloomSegments-1 {
				if oldest := (epoch - (recentTxBloomSegments - 1)) * recentTxBloomSegmentBlocks; oldest > b.coveredFrom {
					b.coveredFrom = oldest
				}
			}
			clear(seg.words)
			seg.epoch = epoch
		}
	}

	if len(txs) == 0 {
		return
	}
	if len(seg.words) == 0 {
		seg.words = make([]uint64, recentTxBloomSegmentWords)
	}
	for _, tx := range txs {
		if tx == nil {
			continue
		}
		h := tx.Hash()
		recentTxBloomInsert(seg.words, h)
		if canon := types.CanonicalJavaTransactionHash(tx); canon != (tcommon.Hash{}) && canon != h {
			recentTxBloomInsert(seg.words, canon)
		}
	}
}

// IsCoveredFrom reports whether every canonical block from minBlock through the
// latest committed block is guaranteed present in the rolling Bloom window.
func (b *recentTxBloom) IsCoveredFrom(minBlock uint64) bool {
	if b == nil {
		return false
	}
	b.mu.RLock()
	covered := b.hasBlocks && b.coveredFrom <= minBlock && b.coveredThrough >= minBlock
	b.mu.RUnlock()
	return covered
}

// MayContainInWindow checks all covered segments from minBlock through the
// latest committed block (used by asynchronous sig_prefetch workers running
// ahead of canonical execution). When covered == false, callers must fall
// through to chaindb.
func (b *recentTxBloom) MayContainInWindow(txHash tcommon.Hash, minBlock uint64) (covered bool, mayContain bool) {
	if b == nil {
		return false, true
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if !b.hasBlocks || minBlock < b.coveredFrom || b.coveredThrough < minBlock {
		return false, true
	}
	return b.queryEpochsLocked(txHash, minBlock/recentTxBloomSegmentBlocks, b.coveredThrough/recentTxBloomSegmentBlocks)
}

// MayContainInRange checks all covered segments spanning [minBlock, maxBlock]
// (used by synchronous foreground validation where maxBlock = blockNum-1).
// Returns covered == false unless the full [minBlock, maxBlock] range has been
// contiguously observed since startup/reset.
func (b *recentTxBloom) MayContainInRange(txHash tcommon.Hash, minBlock, maxBlock uint64) (covered bool, mayContain bool) {
	if b == nil || maxBlock < minBlock {
		return false, true
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	if !b.hasBlocks || minBlock < b.coveredFrom || b.coveredThrough < maxBlock {
		return false, true
	}
	return b.queryEpochsLocked(txHash, minBlock/recentTxBloomSegmentBlocks, maxBlock/recentTxBloomSegmentBlocks)
}

func (b *recentTxBloom) queryEpochsLocked(txHash tcommon.Hash, startEpoch, endEpoch uint64) (bool, bool) {
	if endEpoch < startEpoch || endEpoch-startEpoch >= recentTxBloomSegments {
		return false, true
	}
	blkOff, mask := recentTxBloomMask(txHash)
	for epoch := startEpoch; epoch <= endEpoch; epoch++ {
		seg := &b.segments[epoch%recentTxBloomSegments]
		if !seg.initialized || seg.epoch != epoch {
			return false, true
		}
		if len(seg.words) == 0 {
			continue
		}
		w := seg.words[blkOff : blkOff+recentTxBloomBlockWords]
		if (w[0]&mask[0]) == mask[0] &&
			(w[1]&mask[1]) == mask[1] &&
			(w[2]&mask[2]) == mask[2] &&
			(w[3]&mask[3]) == mask[3] &&
			(w[4]&mask[4]) == mask[4] &&
			(w[5]&mask[5]) == mask[5] &&
			(w[6]&mask[6]) == mask[6] &&
			(w[7]&mask[7]) == mask[7] {
			return true, true
		}
	}
	return true, false
}

func recentTxBloomMask(txHash tcommon.Hash) (uint64, [recentTxBloomBlockWords]uint64) {
	// txHash is a 32-byte SHA-256 digest; use independent bit slices directly
	// with zero additional hashing.
	h0 := binary.LittleEndian.Uint64(txHash[0:8])
	h1 := binary.LittleEndian.Uint64(txHash[8:16])
	h2 := binary.LittleEndian.Uint64(txHash[16:24])

	blkOff := (h0 & recentTxBloomBlockMask) * recentTxBloomBlockWords

	var mask [recentTxBloomBlockWords]uint64
	b0 := h1 & 511
	b1 := (h1 >> 9) & 511
	b2 := (h1 >> 18) & 511
	b3 := (h1 >> 27) & 511
	b4 := (h1 >> 36) & 511
	b5 := (h1 >> 45) & 511
	b6 := h2 & 511
	mask[b0>>6] |= 1 << (b0 & 63)
	mask[b1>>6] |= 1 << (b1 & 63)
	mask[b2>>6] |= 1 << (b2 & 63)
	mask[b3>>6] |= 1 << (b3 & 63)
	mask[b4>>6] |= 1 << (b4 & 63)
	mask[b5>>6] |= 1 << (b5 & 63)
	mask[b6>>6] |= 1 << (b6 & 63)
	return blkOff, mask
}

func recentTxBloomInsert(words []uint64, txHash tcommon.Hash) {
	blkOff, mask := recentTxBloomMask(txHash)
	w := words[blkOff : blkOff+recentTxBloomBlockWords]
	w[0] |= mask[0]
	w[1] |= mask[1]
	w[2] |= mask[2]
	w[3] |= mask[3]
	w[4] |= mask[4]
	w[5] |= mask[5]
	w[6] |= mask[6]
	w[7] |= mask[7]
}
