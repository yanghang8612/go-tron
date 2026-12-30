package core

import (
	"encoding/binary"
	"math"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	tcommon "github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/types"
)

const (
	// unfrozenSubEpochBlocks is the block span of one sealed pointer-free
	// sub-epoch inside UnfrozenTxIndex. 4,096 blocks uses 12 bits of relative
	// block offset, leaving 36 bits of hash suffix (plus the 16-bit prefix
	// bucket index = 52-bit total fingerprint) and 16 bits of tx ordinal in a
	// single 8-byte uint64 entry.
	unfrozenSubEpochBlocks uint64 = 4096
	unfrozenPrefixBuckets         = 1 << 16 // 65,536 prefix buckets

	unfrozenSubEpochRelBlockMask = uint64(0xFFF)
	unfrozenSubEpochTxIdxMask    = uint64(0xFFFF)

	unfrozenActiveResetEmptyPeakThreshold = 4096
	unfrozenActiveShrinkPeakThreshold     = 65536
	unfrozenActiveHashCapHintMax          = 262144
	unfrozenActiveBlockCapHintMax         = 8192
)

// UnfrozenTxLocation identifies a transaction's canonical block height and
// block-local ordinal inside the unfrozen window [FrozenCoverage, head].
type UnfrozenTxLocation struct {
	BlockNum uint64
	TxIndex  uint16
}

// unfrozenSubEpoch is an immutable, pointer-free index covering a solidified
// 4,096-block span [baseBlock, endBlock). Because both offsets and entries
// contain only value types, Go's GC never scans them.
type unfrozenSubEpoch struct {
	baseBlock     uint64
	endBlock      uint64
	minValidBlock uint64
	maxValidBlock uint64
	partial       bool // true if truncated by offline RestartSyncFromHeight before endBlock-1
	offsets       *[unfrozenPrefixBuckets + 1]uint32
	entries       []uint64 // packed: suffix36<<28 | relBlock12<<16 | txIdx16
}

type unfrozenBlockEntry struct {
	hash  tcommon.Hash
	txIdx uint16
}

// unfrozenActiveTail keeps the mutable unfrozen tail pointer-free in its
// primary byHash map (tcommon.Hash -> UnfrozenTxLocation, zero pointers so Go's
// GC skips scanning map buckets). Duplicate hashes across active blocks spill
// lazily into extraHashes, which remains nil in the common unique-hash case.
type unfrozenActiveTail struct {
	byBlock            map[uint64][]unfrozenBlockEntry
	byHash             map[tcommon.Hash]UnfrozenTxLocation
	extraHashes        map[tcommon.Hash][]UnfrozenTxLocation
	txCount            uint64
	peakHashCount      int
	peakBlockCount     int
	recentPeakHashCap  int
	recentPeakBlockCap int
}

// UnfrozenTxIndex provides an exact, bounded-RAM in-memory transaction lookup
// covering only the unfrozen tail [FrozenCoverage, head] above Ancient V2's
// immutable tx-index V4 coverage.
//
// Solidified 4,096-block sub-epochs are sealed into pointer-free 8-byte/tx
// prefix-bucketed sorted arrays (52-bit fingerprint + 12-bit relBlock + 16-bit
// txIdx). Only the active unsolidified/open sub-epoch tail remains mutable for
// O(droppedTxs) live reorg rollback and async-commit failure removal.
type UnfrozenTxIndex struct {
	mu            sync.RWMutex
	frozenCov     uint64
	nextSealStart uint64
	sealed        []*unfrozenSubEpoch
	sealedTxCount uint64
	active        unfrozenActiveTail

	frozenCovAtomic atomic.Uint64
	txCountAtomic   atomic.Uint64
	generation      atomic.Uint64
}

// NewUnfrozenTxIndex constructs an UnfrozenTxIndex starting at frozenCoverage
// (typically ancient.TransactionIndexCoverage()).
func NewUnfrozenTxIndex(frozenCoverage uint64) *UnfrozenTxIndex {
	idx := &UnfrozenTxIndex{
		frozenCov:     frozenCoverage,
		nextSealStart: alignSubEpochStart(frozenCoverage),
	}
	idx.frozenCovAtomic.Store(frozenCoverage)
	return idx
}

func alignSubEpochStart(blockNum uint64) uint64 {
	return (blockNum / unfrozenSubEpochBlocks) * unfrozenSubEpochBlocks
}

func unfrozenTxFingerprint(hash tcommon.Hash) (prefix uint16, suffix36 uint64) {
	prefix = binary.BigEndian.Uint16(hash[0:2])
	// Next 36 bits immediately after the 16-bit prefix -> 52-bit total fingerprint.
	suffix36 = binary.BigEndian.Uint64(hash[2:10]) >> 28
	return prefix, suffix36
}

func packUnfrozenEntry(suffix36 uint64, relBlock uint64, txIdx uint16) uint64 {
	return (suffix36 << 28) | ((relBlock & unfrozenSubEpochRelBlockMask) << 16) | uint64(txIdx)
}

// Generation returns a monotonic counter bumped whenever entries are replaced,
// removed, rewound, or dropped by AdvanceFrozenCoverage.
func (idx *UnfrozenTxIndex) Generation() uint64 {
	if idx == nil {
		return 0
	}
	return idx.generation.Load()
}

// FrozenCoverage returns the exclusive block height below which immutable
// ancient tx-index V4 coverage is authoritative.
func (idx *UnfrozenTxIndex) FrozenCoverage() uint64 {
	if idx == nil {
		return 0
	}
	return idx.frozenCovAtomic.Load()
}

// UnfrozenTxCount returns the number of indexed transaction entries currently
// retained across sealed sub-epochs and the active tail.
func (idx *UnfrozenTxIndex) UnfrozenTxCount() uint64 {
	if idx == nil {
		return 0
	}
	return idx.txCountAtomic.Load()
}

// AddBlock records every transaction in blockNum (both tx.Hash() and, when
// distinct, CanonicalJavaTransactionHash(tx) for P2-R22-02 alias parity).
// Passing an empty slice clears any previously indexed uncommitted active
// entries for blockNum (e.g. a 1-block reorg replacing a block with an empty
// block).
func (idx *UnfrozenTxIndex) AddBlock(blockNum uint64, txs []*types.Transaction) {
	if idx == nil {
		return
	}
	if len(txs) == 0 {
		idx.addBlockEntries(blockNum, nil)
		return
	}
	entries := make([]unfrozenBlockEntry, 0, len(txs))
	for i, tx := range txs {
		if tx == nil || i > math.MaxUint16 {
			continue
		}
		txIdx := uint16(i)
		h := tx.Hash()
		entries = append(entries, unfrozenBlockEntry{hash: h, txIdx: txIdx})
		if canon := types.CanonicalJavaTransactionHash(tx); canon != (tcommon.Hash{}) && canon != h {
			entries = append(entries, unfrozenBlockEntry{hash: canon, txIdx: txIdx})
		}
	}
	idx.addBlockEntries(blockNum, entries)
}

// AddBlockHashes records pre-extracted canonical transaction hashes for
// blockNum (used during fast startup crash hydration from chaindata/b-*).
// Passing an empty slice clears any previously indexed uncommitted active
// entries for blockNum.
func (idx *UnfrozenTxIndex) AddBlockHashes(blockNum uint64, txHashes []tcommon.Hash) {
	if idx == nil {
		return
	}
	if len(txHashes) == 0 {
		idx.addBlockEntries(blockNum, nil)
		return
	}
	entries := make([]unfrozenBlockEntry, 0, len(txHashes))
	for i, h := range txHashes {
		if i > math.MaxUint16 {
			break
		}
		entries = append(entries, unfrozenBlockEntry{hash: h, txIdx: uint16(i)})
	}
	idx.addBlockEntries(blockNum, entries)
}

func (idx *UnfrozenTxIndex) addBlockEntries(blockNum uint64, entries []unfrozenBlockEntry) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if blockNum < idx.frozenCov {
		return
	}
	// If blockNum falls inside an already-sealed non-rewound block, ignore
	// (solidified sealed blocks are immutable unless RewindAfter truncated them).
	if seg := idx.findSealedLocked(blockNum); seg != nil && blockNum <= seg.maxValidBlock {
		return
	}

	if len(entries) == 0 {
		if idx.removeActiveBlockLocked(blockNum) {
			idx.maybeShrinkActiveMapsLocked()
			idx.syncTxCountLocked()
			idx.generation.Add(1)
		}
		return
	}

	if idx.active.byBlock == nil {
		blockHint := min(max(1, idx.active.recentPeakBlockCap), unfrozenActiveBlockCapHintMax)
		hashHint := min(max(len(entries), idx.active.recentPeakHashCap), unfrozenActiveHashCapHintMax)
		idx.active.byBlock = make(map[uint64][]unfrozenBlockEntry, blockHint)
		idx.active.byHash = make(map[tcommon.Hash]UnfrozenTxLocation, hashHint)
	}
	replaced := idx.removeActiveBlockLocked(blockNum)
	idx.active.byBlock[blockNum] = entries
	for _, e := range entries {
		idx.addActiveHashLocked(e.hash, UnfrozenTxLocation{BlockNum: blockNum, TxIndex: e.txIdx})
	}
	idx.active.txCount += uint64(len(entries))
	if n := len(idx.active.byHash); n > idx.active.peakHashCount {
		idx.active.peakHashCount = n
	}
	if nb := len(idx.active.byBlock); nb > idx.active.peakBlockCount {
		idx.active.peakBlockCount = nb
	}
	idx.syncTxCountLocked()
	if replaced {
		idx.generation.Add(1)
	}
}

func (idx *UnfrozenTxIndex) addActiveHashLocked(h tcommon.Hash, loc UnfrozenTxLocation) {
	first, ok := idx.active.byHash[h]
	if !ok {
		idx.active.byHash[h] = loc
		return
	}
	if first == loc {
		return
	}
	if idx.active.extraHashes != nil {
		for _, ex := range idx.active.extraHashes[h] {
			if ex == loc {
				return
			}
		}
		idx.active.extraHashes[h] = append(idx.active.extraHashes[h], loc)
		return
	}
	idx.active.extraHashes = map[tcommon.Hash][]UnfrozenTxLocation{
		h: {loc},
	}
}

func (idx *UnfrozenTxIndex) removeActiveHashBlockLocked(h tcommon.Hash, blockNum uint64) {
	first, ok := idx.active.byHash[h]
	if !ok {
		return
	}
	var extra []UnfrozenTxLocation
	if idx.active.extraHashes != nil {
		extra = idx.active.extraHashes[h]
	}
	if len(extra) == 0 {
		if first.BlockNum == blockNum {
			delete(idx.active.byHash, h)
		}
		return
	}
	// Collect surviving locations across [first, extra...].
	var kept []UnfrozenTxLocation
	if first.BlockNum != blockNum {
		kept = append(kept, first)
	}
	for _, ex := range extra {
		if ex.BlockNum != blockNum {
			kept = append(kept, ex)
		}
	}
	switch len(kept) {
	case 0:
		delete(idx.active.byHash, h)
		delete(idx.active.extraHashes, h)
		if len(idx.active.extraHashes) == 0 {
			idx.active.extraHashes = nil
		}
	case 1:
		idx.active.byHash[h] = kept[0]
		delete(idx.active.extraHashes, h)
		if len(idx.active.extraHashes) == 0 {
			idx.active.extraHashes = nil
		}
	default:
		idx.active.byHash[h] = kept[0]
		idx.active.extraHashes[h] = kept[1:]
	}
}

func (idx *UnfrozenTxIndex) removeActiveBlockLocked(blockNum uint64) bool {
	entries, ok := idx.active.byBlock[blockNum]
	if !ok {
		return false
	}
	for _, e := range entries {
		idx.removeActiveHashBlockLocked(e.hash, blockNum)
	}
	delete(idx.active.byBlock, blockNum)
	if idx.active.txCount >= uint64(len(entries)) {
		idx.active.txCount -= uint64(len(entries))
	} else {
		idx.active.txCount = 0
	}
	return true
}

func (idx *UnfrozenTxIndex) maybeShrinkActiveMapsLocked() {
	if len(idx.active.byBlock) == 0 {
		if idx.active.peakHashCount >= unfrozenActiveResetEmptyPeakThreshold || len(idx.active.byHash) == 0 {
			if idx.active.peakHashCount > 0 || idx.active.recentPeakHashCap > 0 {
				idx.active.recentPeakHashCap = min(max(idx.active.peakHashCount, idx.active.recentPeakHashCap/2), unfrozenActiveHashCapHintMax)
			}
			if idx.active.peakBlockCount > 0 || idx.active.recentPeakBlockCap > 0 {
				idx.active.recentPeakBlockCap = min(max(idx.active.peakBlockCount, idx.active.recentPeakBlockCap/2), unfrozenActiveBlockCapHintMax)
			}
			idx.active.byBlock = nil
			idx.active.byHash = nil
			idx.active.extraHashes = nil
			idx.active.txCount = 0
			idx.active.peakHashCount = 0
			idx.active.peakBlockCount = 0
		}
		return
	}
	if idx.active.peakHashCount >= unfrozenActiveShrinkPeakThreshold && len(idx.active.byHash)*4 < idx.active.peakHashCount {
		newByHash := make(map[tcommon.Hash]UnfrozenTxLocation, len(idx.active.byHash))
		for k, v := range idx.active.byHash {
			newByHash[k] = v
		}
		newByBlock := make(map[uint64][]unfrozenBlockEntry, len(idx.active.byBlock))
		for k, v := range idx.active.byBlock {
			newByBlock[k] = v
		}
		idx.active.byHash = newByHash
		idx.active.byBlock = newByBlock
		if len(idx.active.extraHashes) == 0 {
			idx.active.extraHashes = nil
		} else {
			newExtra := make(map[tcommon.Hash][]UnfrozenTxLocation, len(idx.active.extraHashes))
			for k, v := range idx.active.extraHashes {
				newExtra[k] = v
			}
			idx.active.extraHashes = newExtra
		}
		idx.active.recentPeakHashCap = min(max(len(newByHash)*2, idx.active.recentPeakHashCap/2), unfrozenActiveHashCapHintMax)
		idx.active.recentPeakBlockCap = min(max(len(newByBlock)*2, idx.active.recentPeakBlockCap/2), unfrozenActiveBlockCapHintMax)
		idx.active.peakHashCount = len(newByHash)
		idx.active.peakBlockCount = len(newByBlock)
	}
}

func (idx *UnfrozenTxIndex) syncTxCountLocked() {
	idx.txCountAtomic.Store(idx.sealedTxCount + idx.active.txCount)
}

// SealUpTo seals every complete 4,096-block sub-epoch whose last block
// (base + 4095) is at or below solidifiedBlock into an immutable, pointer-free
// 8-byte/tx sorted prefix-bucket array.
func (idx *UnfrozenTxIndex) SealUpTo(solidifiedBlock uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	// First check if a trailing partial sealed sub-epoch (created by an offline
	// RewindAfter) has now reached solidification at its endBlock-1.
	if n := len(idx.sealed); n > 0 {
		last := idx.sealed[n-1]
		if last.partial && solidifiedBlock >= last.endBlock-1 {
			merged := idx.sealRangeWithExistingLocked(last.baseBlock, last.endBlock, last)
			idx.sealedTxCount -= uint64(len(last.entries))
			idx.sealed[n-1] = merged
			idx.sealedTxCount += uint64(len(merged.entries))
			if idx.nextSealStart < last.endBlock {
				idx.nextSealStart = last.endBlock
			}
		}
	}

	// Seal all complete contiguous 4,096-block sub-epochs <= solidifiedBlock.
	for {
		base := idx.nextSealStart
		if base > math.MaxUint64-unfrozenSubEpochBlocks {
			break
		}
		end := base + unfrozenSubEpochBlocks
		if solidifiedBlock < end-1 {
			break
		}
		seg := idx.sealRangeWithExistingLocked(base, end, nil)
		idx.sealed = append(idx.sealed, seg)
		idx.sealedTxCount += uint64(len(seg.entries))
		idx.nextSealStart = end
	}

	idx.maybeShrinkActiveMapsLocked()
	idx.syncTxCountLocked()
}

func (idx *UnfrozenTxIndex) sealRangeWithExistingLocked(base, end uint64, existing *unfrozenSubEpoch) *unfrozenSubEpoch {
	minValid := max(base, idx.frozenCov)
	seg := &unfrozenSubEpoch{
		baseBlock:     base,
		endBlock:      end,
		minValidBlock: minValid,
		maxValidBlock: end - 1,
	}

	// Collect active blocks belonging to [base, end).
	var blockNums []uint64
	activeEntries := 0
	for blk, list := range idx.active.byBlock {
		if blk >= base && blk < end {
			blockNums = append(blockNums, blk)
			activeEntries += len(list)
		}
	}
	existingCount := 0
	if existing != nil {
		existingCount = len(existing.entries)
	}
	totalEntries := existingCount + activeEntries
	if totalEntries == 0 {
		for _, blk := range blockNums {
			idx.removeActiveBlockLocked(blk)
		}
		return seg
	}

	// Pass 1: count entries per 16-bit prefix bucket.
	var counts [unfrozenPrefixBuckets]uint32
	if existing != nil && existing.offsets != nil {
		for p := 0; p < unfrozenPrefixBuckets; p++ {
			counts[p] += existing.offsets[p+1] - existing.offsets[p]
		}
	}
	for _, blk := range blockNums {
		for _, e := range idx.active.byBlock[blk] {
			prefix := binary.BigEndian.Uint16(e.hash[0:2])
			counts[prefix]++
		}
	}

	// Prefix-sum into offsets[65537]uint32.
	offsets := new([unfrozenPrefixBuckets + 1]uint32)
	var cursor uint32
	for p := 0; p < unfrozenPrefixBuckets; p++ {
		offsets[p] = cursor
		cursor += counts[p]
	}
	offsets[unfrozenPrefixBuckets] = cursor

	// Pass 2: scatter packed 64-bit entries into their prefix buckets.
	entries := make([]uint64, totalEntries)
	var writePos [unfrozenPrefixBuckets]uint32
	copy(writePos[:], offsets[:unfrozenPrefixBuckets])

	if existing != nil && existing.offsets != nil {
		for p := 0; p < unfrozenPrefixBuckets; p++ {
			lo, hi := existing.offsets[p], existing.offsets[p+1]
			if lo == hi {
				continue
			}
			dst := writePos[p]
			n := copy(entries[dst:], existing.entries[lo:hi])
			writePos[p] = dst + uint32(n)
		}
	}
	for _, blk := range blockNums {
		rel := blk - base
		for _, e := range idx.active.byBlock[blk] {
			prefix, suffix36 := unfrozenTxFingerprint(e.hash)
			pos := writePos[prefix]
			entries[pos] = packUnfrozenEntry(suffix36, rel, e.txIdx)
			writePos[prefix] = pos + 1
		}
		idx.removeActiveBlockLocked(blk)
	}

	// Pass 3: sort each prefix bucket ascending by uint64 value (suffix36 first).
	for p := 0; p < unfrozenPrefixBuckets; p++ {
		lo, hi := offsets[p], offsets[p+1]
		if hi-lo <= 1 {
			continue
		}
		sortUint64Bucket(entries[lo:hi])
	}

	seg.offsets = offsets
	seg.entries = entries
	return seg
}

func sortUint64Bucket(s []uint64) {
	if len(s) <= 32 {
		for i := 1; i < len(s); i++ {
			v := s[i]
			j := i - 1
			for j >= 0 && s[j] > v {
				s[j+1] = s[j]
				j--
			}
			s[j+1] = v
		}
		return
	}
	slices.Sort(s)
}

// AdvanceFrozenCoverage drops all sealed sub-epochs and active entries strictly
// below newCoverage after immutable ancient tx-index V4 has durably installed
// coverage through newCoverage.
func (idx *UnfrozenTxIndex) AdvanceFrozenCoverage(newCoverage uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if newCoverage <= idx.frozenCov {
		return
	}
	// Advance generation ONCE before dropping entries or narrowing frozenCovAtomic
	// so any concurrent precheck consumer observing the narrowed unfrozen tail
	// rejects pre-freeze precheck slots and falls back to durable lookup, while
	// 2-attempt RPC readers (lookupPendingTransaction) do not exhaust both tries
	// on a single AdvanceFrozenCoverage call.
	idx.generation.Add(1)
	idx.frozenCov = newCoverage

	// Drop sealed sub-epochs wholly covered by ancient tx-index (< newCoverage).
	drop := 0
	for drop < len(idx.sealed) && idx.sealed[drop].endBlock <= newCoverage {
		idx.sealedTxCount -= uint64(len(idx.sealed[drop].entries))
		idx.sealed[drop] = nil // allow immediate GC of pointer-free slabs
		drop++
	}
	if drop > 0 {
		remaining := len(idx.sealed) - drop
		if remaining == 0 {
			idx.sealed = nil
		} else {
			copy(idx.sealed, idx.sealed[drop:])
			clear(idx.sealed[remaining:])
			idx.sealed = idx.sealed[:remaining]
		}
	}

	// Compact any single leading sealed sub-epoch straddling newCoverage.
	if len(idx.sealed) > 0 && idx.sealed[0].baseBlock < newCoverage {
		seg := idx.sealed[0]
		oldLen := uint64(len(seg.entries))
		compactSubEpochBounds(seg, newCoverage, seg.maxValidBlock)
		idx.sealedTxCount -= oldLen - uint64(len(seg.entries))
	}

	// Drop any active blocks < newCoverage.
	for blk := range idx.active.byBlock {
		if blk < newCoverage {
			idx.removeActiveBlockLocked(blk)
		}
	}

	if aligned := alignSubEpochStart(newCoverage); aligned > idx.nextSealStart {
		idx.nextSealStart = aligned
	}
	if len(idx.sealed) > 0 {
		if end := idx.sealed[len(idx.sealed)-1].endBlock; end > idx.nextSealStart {
			idx.nextSealStart = end
		}
	}

	idx.maybeShrinkActiveMapsLocked()
	idx.syncTxCountLocked()
	idx.frozenCovAtomic.Store(newCoverage)
}

// RemoveBlock removes a single uncommitted/failed in-flight block from the
// active tail (e.g. async-commit worker rollback).
func (idx *UnfrozenTxIndex) RemoveBlock(blockNum uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	if !idx.removeActiveBlockLocked(blockNum) {
		return
	}
	idx.maybeShrinkActiveMapsLocked()
	idx.syncTxCountLocked()
	idx.generation.Add(1)
}

// RewindAfter discards all blocks strictly above keepBlock (live fork switch
// or offline RestartSyncFromHeight). Sealed sub-epochs above keepBlock are
// dropped, and any single straddling sealed sub-epoch is compacted in place so
// no stale entry above keepBlock can survive.
func (idx *UnfrozenTxIndex) RewindAfter(keepBlock uint64) {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()

	for blk := range idx.active.byBlock {
		if blk > keepBlock {
			idx.removeActiveBlockLocked(blk)
		}
	}

	// Drop trailing sealed sub-epochs strictly above keepBlock.
	keepSealed := len(idx.sealed)
	for keepSealed > 0 && idx.sealed[keepSealed-1].baseBlock > keepBlock {
		keepSealed--
		idx.sealedTxCount -= uint64(len(idx.sealed[keepSealed].entries))
		idx.sealed[keepSealed] = nil
	}
	if keepSealed < len(idx.sealed) {
		if keepSealed == 0 {
			idx.sealed = nil
		} else {
			idx.sealed = idx.sealed[:keepSealed]
		}
	}

	// Compact a single straddling sealed sub-epoch (possible on offline rewind).
	if n := len(idx.sealed); n > 0 {
		last := idx.sealed[n-1]
		if last.maxValidBlock > keepBlock {
			oldLen := uint64(len(last.entries))
			compactSubEpochBounds(last, last.minValidBlock, keepBlock)
			last.partial = true
			idx.sealedTxCount -= oldLen - uint64(len(last.entries))
		}
	}

	if len(idx.sealed) == 0 {
		idx.nextSealStart = alignSubEpochStart(idx.frozenCov)
	} else {
		idx.nextSealStart = idx.sealed[len(idx.sealed)-1].endBlock
	}

	idx.maybeShrinkActiveMapsLocked()
	idx.syncTxCountLocked()
	// Always bump generation on rewind so any in-flight precheck invalidates.
	idx.generation.Add(1)
}

// compactSubEpochBounds filters seg.entries in place to keep only entries whose
// block number lies in [minBlock, maxBlock], rebuilding seg.offsets tightly.
func compactSubEpochBounds(seg *unfrozenSubEpoch, minBlock, maxBlock uint64) {
	seg.minValidBlock = minBlock
	seg.maxValidBlock = maxBlock
	if seg.offsets == nil || len(seg.entries) == 0 || maxBlock < minBlock {
		seg.offsets = nil
		seg.entries = nil
		return
	}
	writeIdx := uint32(0)
	var newOffsets [unfrozenPrefixBuckets + 1]uint32
	for p := 0; p < unfrozenPrefixBuckets; p++ {
		newOffsets[p] = writeIdx
		lo, hi := seg.offsets[p], seg.offsets[p+1]
		for i := lo; i < hi; i++ {
			e := seg.entries[i]
			blk := seg.baseBlock + ((e >> 16) & unfrozenSubEpochRelBlockMask)
			if blk >= minBlock && blk <= maxBlock {
				seg.entries[writeIdx] = e
				writeIdx++
			}
		}
	}
	newOffsets[unfrozenPrefixBuckets] = writeIdx
	if writeIdx == 0 {
		seg.offsets = nil
		seg.entries = nil
		return
	}
	if int(writeIdx)*2 < cap(seg.entries) {
		shrunk := make([]uint64, writeIdx)
		copy(shrunk, seg.entries[:writeIdx])
		seg.entries = shrunk
	} else {
		seg.entries = seg.entries[:writeIdx]
	}
	*seg.offsets = newOffsets
}

func (idx *UnfrozenTxIndex) findSealedLocked(blockNum uint64) *unfrozenSubEpoch {
	i := sort.Search(len(idx.sealed), func(i int) bool {
		return idx.sealed[i].endBlock > blockNum
	})
	if i < len(idx.sealed) && blockNum >= idx.sealed[i].baseBlock {
		return idx.sealed[i]
	}
	return nil
}

// LookupCandidates appends all candidate (BlockNum, TxIndex) locations for
// txHash in the inclusive block range [minBlock, maxBlock] to dst and returns
// the resulting slice. Callers MUST verify the full 32-byte txHash against the
// canonical block body (to guard against 52-bit fingerprint collisions).
func (idx *UnfrozenTxIndex) LookupCandidates(txHash tcommon.Hash, minBlock, maxBlock uint64, dst []UnfrozenTxLocation) []UnfrozenTxLocation {
	if idx == nil || maxBlock < minBlock {
		return dst
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()

	if minBlock < idx.frozenCov {
		minBlock = idx.frozenCov
	}
	if maxBlock < minBlock {
		return dst
	}

	prefix, suffix36 := unfrozenTxFingerprint(txHash)

	// Binary search to the first sealed sub-epoch whose endBlock > minBlock.
	startIdx := sort.Search(len(idx.sealed), func(i int) bool {
		return idx.sealed[i].endBlock > minBlock
	})
	for i := startIdx; i < len(idx.sealed); i++ {
		seg := idx.sealed[i]
		if seg.baseBlock > maxBlock {
			break
		}
		if seg.offsets == nil || seg.maxValidBlock < minBlock || seg.minValidBlock > maxBlock {
			continue
		}
		p := int(prefix)
		lo := seg.offsets[p]
		hi := seg.offsets[p+1]
		if lo == hi {
			continue
		}
		bucket := seg.entries[lo:hi]
		if len(bucket) <= 32 {
			for _, e := range bucket {
				got := e >> 28
				if got < suffix36 {
					continue
				}
				if got > suffix36 {
					break
				}
				blk := seg.baseBlock + ((e >> 16) & unfrozenSubEpochRelBlockMask)
				if blk >= minBlock && blk <= maxBlock && blk >= seg.minValidBlock && blk <= seg.maxValidBlock {
					dst = append(dst, UnfrozenTxLocation{
						BlockNum: blk,
						TxIndex:  uint16(e & unfrozenSubEpochTxIdxMask),
					})
				}
			}
			continue
		}
		pos := sort.Search(len(bucket), func(j int) bool {
			return (bucket[j] >> 28) >= suffix36
		})
		for j := pos; j < len(bucket); j++ {
			e := bucket[j]
			if (e >> 28) != suffix36 {
				break
			}
			blk := seg.baseBlock + ((e >> 16) & unfrozenSubEpochRelBlockMask)
			if blk >= minBlock && blk <= maxBlock && blk >= seg.minValidBlock && blk <= seg.maxValidBlock {
				dst = append(dst, UnfrozenTxLocation{
					BlockNum: blk,
					TxIndex:  uint16(e & unfrozenSubEpochTxIdxMask),
				})
			}
		}
	}

	// Probe the mutable active tail.
	if first, ok := idx.active.byHash[txHash]; ok {
		if first.BlockNum >= minBlock && first.BlockNum <= maxBlock {
			dst = append(dst, first)
		}
		if idx.active.extraHashes != nil {
			for _, loc := range idx.active.extraHashes[txHash] {
				if loc.BlockNum >= minBlock && loc.BlockNum <= maxBlock {
					dst = append(dst, loc)
				}
			}
		}
	}
	return dst
}

// HasCandidateBefore reports whether any candidate location for txHash exists
// in [minBlock, blockNum-1].
func (idx *UnfrozenTxIndex) HasCandidateBefore(txHash tcommon.Hash, minBlock, blockNum uint64) ([]UnfrozenTxLocation, bool) {
	if idx == nil || blockNum == 0 {
		return nil, false
	}
	var stackBuf [4]UnfrozenTxLocation
	cands := idx.LookupCandidates(txHash, minBlock, blockNum-1, stackBuf[:0])
	if len(cands) == 0 {
		return nil, false
	}
	out := make([]UnfrozenTxLocation, len(cands))
	copy(out, cands)
	return out, true
}
