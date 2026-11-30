package rawdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"sync"
)

const (
	stateHistoryHotChunkCacheBytes       = uint64(16 << 20)
	stateHistoryHotChunkCacheEntries     = 1024
	stateHistoryHotBlockCacheBytes       = 24 << 20
	stateHistoryHotBlockCacheEntries     = 96
	stateHistoryHotBlockMaxEntryBytes    = 4 << 20
	stateHistoryHotBlockTipWindow        = uint64(128)
	stateHistorySolidPostingCacheBytes   = 8 << 20
	stateHistorySolidPostingCacheEntries = 8192
	stateHistorySolidPostingMaxEntrySize = 256 << 10
)

type hotTailBlockKey struct {
	blockNum uint64
	digest   [32]byte
}

type hotTailBlockEntry struct {
	minTx, maxTx uint64
	byKey        map[string]*StateDomainChange
	bytes        int
}

type hotTailBlockSlot struct {
	key   hotTailBlockKey
	entry *hotTailBlockEntry
	used  bool
}

type solidPostingProof struct {
	fromBlock uint64
	checkedTo uint64
	hit       *StateDomainChange
	bytes     int
}

type solidPostingSlot struct {
	key   string
	proof solidPostingProof
	used  bool
}

// StateHistoryHotTailCache bounds cross-request in-memory caching for hot-tail
// shared chunk payloads, decoded near-tip block first-change maps, and
// solidified hot-Pebble posting interval proofs.
type StateHistoryHotTailCache struct {
	blockMu        sync.Mutex
	chunks         *StateHistoryChunkCache
	blockSlots     []hotTailBlockSlot
	blockIndex     map[hotTailBlockKey]int
	blockHand      int
	blockUsedBytes int

	postingMu        sync.Mutex
	postingGen       uint64
	postingSlots     []solidPostingSlot
	postingIndex     map[string]int
	postingHand      int
	postingUsedBytes int
}

// NewStateHistoryHotTailCache creates an empty bounded hot-tail & posting cache.
func NewStateHistoryHotTailCache() *StateHistoryHotTailCache {
	return &StateHistoryHotTailCache{
		chunks:       newStateHistoryChunkCache(stateHistoryHotChunkCacheBytes, stateHistoryHotChunkCacheEntries, nil),
		blockIndex:   make(map[hotTailBlockKey]int),
		postingIndex: make(map[string]int),
	}
}

// Reset discards all cached blocks, chunk payloads, and solidified posting proofs.
func (c *StateHistoryHotTailCache) Reset() {
	if c == nil {
		return
	}
	c.blockMu.Lock()
	c.chunks = newStateHistoryChunkCache(stateHistoryHotChunkCacheBytes, stateHistoryHotChunkCacheEntries, nil)
	c.blockSlots = nil
	clear(c.blockIndex)
	c.blockHand = 0
	c.blockUsedBytes = 0
	c.blockMu.Unlock()

	c.postingMu.Lock()
	c.postingGen++
	c.postingSlots = nil
	clear(c.postingIndex)
	c.postingHand = 0
	c.postingUsedBytes = 0
	c.postingMu.Unlock()
}

func (c *StateHistoryHotTailCache) chunkCache() *StateHistoryChunkCache {
	if c == nil {
		return nil
	}
	c.blockMu.Lock()
	ch := c.chunks
	c.blockMu.Unlock()
	return ch
}

func (c *StateHistoryHotTailCache) getBlock(blockNum uint64, digest [32]byte) *hotTailBlockEntry {
	if c == nil {
		return nil
	}
	key := hotTailBlockKey{blockNum: blockNum, digest: digest}
	c.blockMu.Lock()
	defer c.blockMu.Unlock()
	idx, ok := c.blockIndex[key]
	if !ok {
		return nil
	}
	c.blockSlots[idx].used = true
	return c.blockSlots[idx].entry
}

func (c *StateHistoryHotTailCache) putBlock(blockNum uint64, digest [32]byte, entry *hotTailBlockEntry) {
	if c == nil || entry == nil || entry.bytes <= 0 || entry.bytes > stateHistoryHotBlockMaxEntryBytes {
		return
	}
	key := hotTailBlockKey{blockNum: blockNum, digest: digest}
	c.blockMu.Lock()
	defer c.blockMu.Unlock()
	if idx, ok := c.blockIndex[key]; ok {
		c.blockSlots[idx].used = true
		return
	}
	for len(c.blockIndex) > 0 && (len(c.blockIndex) >= stateHistoryHotBlockCacheEntries || c.blockUsedBytes+entry.bytes > stateHistoryHotBlockCacheBytes) {
		slot := &c.blockSlots[c.blockHand]
		if slot.entry != nil {
			if !slot.used {
				delete(c.blockIndex, slot.key)
				c.blockUsedBytes -= slot.entry.bytes
				slot.entry = nil
			} else {
				slot.used = false
			}
		}
		c.blockHand = (c.blockHand + 1) % len(c.blockSlots)
	}
	if len(c.blockSlots) < stateHistoryHotBlockCacheEntries {
		idx := len(c.blockSlots)
		c.blockSlots = append(c.blockSlots, hotTailBlockSlot{key: key, entry: entry, used: true})
		c.blockIndex[key] = idx
		c.blockUsedBytes += entry.bytes
		return
	}
	for {
		slot := &c.blockSlots[c.blockHand]
		if slot.entry == nil {
			*slot = hotTailBlockSlot{key: key, entry: entry, used: true}
			c.blockIndex[key] = c.blockHand
			c.blockUsedBytes += entry.bytes
			c.blockHand = (c.blockHand + 1) % len(c.blockSlots)
			return
		}
		c.blockHand = (c.blockHand + 1) % len(c.blockSlots)
	}
}

func (c *StateHistoryHotTailCache) lookupSolidPosting(latestKey []byte, fromBlock, toBlock, targetTx, headTx uint64) (hit *StateDomainChange, resolved bool, resumeFrom uint64, gen uint64) {
	if c == nil {
		return nil, false, fromBlock, 0
	}
	c.postingMu.Lock()
	defer c.postingMu.Unlock()
	gen = c.postingGen
	if fromBlock > toBlock {
		return nil, false, fromBlock, gen
	}
	idx, ok := c.postingIndex[string(latestKey)]
	if !ok {
		return nil, false, fromBlock, gen
	}
	slot := &c.postingSlots[idx]
	slot.used = true
	p := slot.proof
	if p.fromBlock > fromBlock {
		return nil, false, fromBlock, gen
	}
	if p.hit != nil {
		if fromBlock <= p.hit.BlockNum && p.hit.BlockNum <= toBlock {
			if p.hit.TxNum > targetTx && p.hit.TxNum <= headTx {
				return cloneStateDomainChange(p.hit), true, 0, gen
			}
			return nil, false, fromBlock, gen
		}
		if toBlock < p.hit.BlockNum {
			return nil, true, 0, gen
		}
		return nil, false, fromBlock, gen
	}
	if toBlock <= p.checkedTo {
		return nil, true, 0, gen
	}
	if fromBlock <= p.checkedTo {
		return nil, false, p.checkedTo + 1, gen
	}
	return nil, false, fromBlock, gen
}

func (c *StateHistoryHotTailCache) recordSolidPosting(gen uint64, latestKey []byte, origFrom, queriedFrom, checkedTo uint64, hit *StateDomainChange) {
	if c == nil || queriedFrom > checkedTo {
		return
	}
	if hit != nil {
		if hit.BlockNum < queriedFrom || hit.BlockNum > checkedTo {
			return
		}
		checkedTo = hit.BlockNum
	}
	size := 256 + len(latestKey)
	if hit != nil {
		size += len(hit.Key) + len(hit.Prev) + len(hit.Next)
	}
	if size > stateHistorySolidPostingMaxEntrySize {
		return
	}
	keyStr := string(latestKey)
	c.postingMu.Lock()
	defer c.postingMu.Unlock()
	if c.postingGen != gen {
		return
	}
	effectiveFrom := origFrom
	idx, ok := c.postingIndex[keyStr]
	if queriedFrom > origFrom {
		if ok {
			prev := c.postingSlots[idx].proof
			if prev.fromBlock <= origFrom && ((prev.hit == nil && prev.checkedTo < ^uint64(0) && queriedFrom <= prev.checkedTo+1) || (prev.hit != nil && queriedFrom <= prev.hit.BlockNum)) {
				effectiveFrom = prev.fromBlock
			} else {
				effectiveFrom = queriedFrom
			}
		} else {
			effectiveFrom = queriedFrom
		}
	} else if ok {
		prev := c.postingSlots[idx].proof
		if prev.hit == nil && prev.fromBlock <= origFrom && prev.checkedTo < ^uint64(0) && origFrom <= prev.checkedTo+1 {
			effectiveFrom = prev.fromBlock
		}
	}
	if ok {
		prev := c.postingSlots[idx].proof
		if prev.hit != nil && hit == nil && prev.fromBlock <= effectiveFrom && prev.hit.BlockNum > checkedTo {
			// Retain the stricter already-known hit proof rather than overwriting with a narrower absence.
			return
		}
		if hit == nil && prev.hit == nil && prev.fromBlock <= effectiveFrom && prev.checkedTo < ^uint64(0) && effectiveFrom <= prev.checkedTo+1 && prev.checkedTo > checkedTo {
			checkedTo = prev.checkedTo
		}
	}
	if effectiveFrom > checkedTo {
		return
	}
	if hit != nil && (hit.BlockNum < effectiveFrom || hit.BlockNum > checkedTo) {
		return
	}
	if ok {
		prev := c.postingSlots[idx].proof
		c.postingUsedBytes -= prev.bytes
		c.postingSlots[idx] = solidPostingSlot{
			key:   keyStr,
			proof: solidPostingProof{fromBlock: effectiveFrom, checkedTo: checkedTo, hit: cloneStateDomainChange(hit), bytes: size},
			used:  true,
		}
		c.postingUsedBytes += size
		c.evictSolidPostingsLocked(idx)
		return
	}
	c.evictSolidPostingsForSpaceLocked(size)
	proof := solidPostingProof{fromBlock: effectiveFrom, checkedTo: checkedTo, hit: cloneStateDomainChange(hit), bytes: size}
	if len(c.postingSlots) < stateHistorySolidPostingCacheEntries {
		idx := len(c.postingSlots)
		c.postingSlots = append(c.postingSlots, solidPostingSlot{key: keyStr, proof: proof, used: true})
		c.postingIndex[keyStr] = idx
		c.postingUsedBytes += size
		return
	}
	for {
		slot := &c.postingSlots[c.postingHand]
		if slot.key == "" {
			*slot = solidPostingSlot{key: keyStr, proof: proof, used: true}
			c.postingIndex[keyStr] = c.postingHand
			c.postingUsedBytes += size
			c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
			return
		}
		if !slot.used {
			delete(c.postingIndex, slot.key)
			c.postingUsedBytes -= slot.proof.bytes
			*slot = solidPostingSlot{key: keyStr, proof: proof, used: true}
			c.postingIndex[keyStr] = c.postingHand
			c.postingUsedBytes += size
			c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
			return
		}
		slot.used = false
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

func (c *StateHistoryHotTailCache) evictSolidPostingsLocked(keepIdx int) {
	if len(c.postingSlots) == 0 {
		return
	}
	for c.postingUsedBytes > stateHistorySolidPostingCacheBytes && len(c.postingIndex) > 1 {
		if c.postingHand != keepIdx {
			slot := &c.postingSlots[c.postingHand]
			if slot.key != "" {
				if !slot.used {
					delete(c.postingIndex, slot.key)
					c.postingUsedBytes -= slot.proof.bytes
					*slot = solidPostingSlot{}
				} else {
					slot.used = false
				}
			}
		}
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

func (c *StateHistoryHotTailCache) evictSolidPostingsForSpaceLocked(needed int) {
	if len(c.postingSlots) == 0 {
		return
	}
	for len(c.postingIndex) > 0 && (len(c.postingIndex) >= stateHistorySolidPostingCacheEntries || c.postingUsedBytes+needed > stateHistorySolidPostingCacheBytes) {
		slot := &c.postingSlots[c.postingHand]
		if slot.key != "" {
			if !slot.used {
				delete(c.postingIndex, slot.key)
				c.postingUsedBytes -= slot.proof.bytes
				*slot = solidPostingSlot{}
			} else {
				slot.used = false
			}
		}
		c.postingHand = (c.postingHand + 1) % len(c.postingSlots)
	}
}

func stateHistoryPackDigest(value []byte, blockNum uint64) ([32]byte, bool) {
	if isStateHistorySharedPack(value) {
		_, _, _, digest, err := sharedStateHistoryPackHeader(value, blockNum)
		if err != nil {
			return [32]byte{}, false
		}
		return digest, true
	}
	return sha256.Sum256(value), true
}

// readFirstStateHistoryTailKeys scans the unindexed hot changeset tail once for
// the exact canonical latest keys in wantedLatest (canonicalLatestKey -> callerKey).
// When hotCache is attached, recent tip packs are content-addressed and indexed
// in memory across requests while bypassing cache on repaired (seq > 0) blocks
// or partial sub-block TxNum windows.
func readFirstStateHistoryTailKeys(
	ctx context.Context,
	view *stateHistoryQueryTailView,
	directFrom, headBlock, targetTxNum, headTxNum uint64,
	wantedLatest map[string]string,
	first map[string]*StateDomainChange,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if directFrom > headBlock || targetTxNum >= headTxNum || len(wantedLatest) == 0 {
		return nil
	}
	var start [8]byte
	binary.BigEndian.PutUint64(start[:], directFrom)
	it := view.StateKVHistoryReader.NewIterator(stateChangeSetPrefix, start[:])
	defer it.Release()

	var (
		block     uint64
		haveBlock bool
		seq0Value []byte
		repairs   map[uint64]*StateDomainChange
		scratch   StateDomainChange
		keyBuf    []byte
	)

	recordRow := func(row *StateDomainChange) error {
		if !stateDomainChangeInTxWindow(row, targetTxNum, headTxNum) {
			return nil
		}
		var err error
		keyBuf, err = appendStateDomainChangeLatestKey(keyBuf[:0], row)
		if err != nil {
			return nil
		}
		callerKey, ok := wantedLatest[string(keyBuf)]
		if !ok {
			return nil
		}
		first[callerKey] = cloneStateDomainChange(row)
		delete(wantedLatest, string(keyBuf))
		return nil
	}

	flushBlock := func(num uint64) (bool, error) {
		if !haveBlock || (len(seq0Value) == 0 && len(repairs) == 0) {
			return len(wantedLatest) > 0, nil
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if len(repairs) == 0 && len(seq0Value) > 0 {
			digest, digestOK := stateHistoryPackDigest(seq0Value, num)
			var entry *hotTailBlockEntry
			if digestOK && view.hotCache != nil {
				entry = view.hotCache.getBlock(num, digest)
			}
			if entry == nil {
				var (
					buildEntry *hotTailBlockEntry
					tooLarge   bool
					minTx      = uint64(^uint64(0))
					maxTx      uint64
				)
				canCache := digestOK && view.hotCache != nil && headBlock >= num && headBlock-num < stateHistoryHotBlockTipWindow
				if canCache {
					buildEntry = &hotTailBlockEntry{
						byKey: make(map[string]*StateDomainChange),
						bytes: 128,
					}
				}
				_, err := iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, num, &scratch, func(row *StateDomainChange) (bool, error) {
					if err := ctx.Err(); err != nil {
						return false, err
					}
					if buildEntry != nil && !tooLarge {
						if row.TxNum < minTx {
							minTx = row.TxNum
						}
						if row.TxNum > maxTx {
							maxTx = row.TxNum
						}
						var kerr error
						keyBuf, kerr = appendStateDomainChangeLatestKey(keyBuf[:0], row)
						if kerr != nil {
							tooLarge = true
						} else {
							kStr := string(keyBuf)
							prev, exists := buildEntry.byKey[kStr]
							if !exists || row.TxNum < prev.TxNum || (row.TxNum == prev.TxNum && row.Seq < prev.Seq) {
								sz := 0
								if !exists {
									sz = 192 + len(kStr) + len(row.Key) + len(row.Prev) + len(row.Next)
								} else {
									sz = (len(row.Key) + len(row.Prev) + len(row.Next)) - (len(prev.Key) + len(prev.Prev) + len(prev.Next))
								}
								if buildEntry.bytes+sz > stateHistoryHotBlockMaxEntryBytes {
									tooLarge = true
									buildEntry.byKey = nil
								} else {
									buildEntry.byKey[kStr] = cloneStateDomainChange(row)
									buildEntry.bytes += sz
								}
							}
						}
					}
					_ = recordRow(row)
					if len(wantedLatest) == 0 && (buildEntry == nil || tooLarge) {
						return false, nil
					}
					return true, nil
				}, view)
				if err == nil {
					if buildEntry != nil && !tooLarge && len(buildEntry.byKey) > 0 {
						buildEntry.minTx, buildEntry.maxTx = minTx, maxTx
						view.hotCache.putBlock(num, digest, buildEntry)
					}
					return len(wantedLatest) > 0, nil
				}
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				if isStateHistorySharedPack(seq0Value) {
					return false, err
				}
				row, legacyErr := decodePersistedStateDomainChange(seq0Value, num, 0)
				if legacyErr != nil {
					return false, err
				}
				_ = recordRow(row)
				return len(wantedLatest) > 0, nil
			}
			// Cached block entry hit.
			if targetTxNum < entry.minTx && entry.maxTx <= headTxNum {
				for kStr, callerKey := range wantedLatest {
					if row := entry.byKey[kStr]; row != nil {
						first[callerKey] = cloneStateDomainChange(row)
						delete(wantedLatest, kStr)
					}
				}
				return len(wantedLatest) > 0, nil
			}
			_, err := iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, num, &scratch, func(row *StateDomainChange) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				_ = recordRow(row)
				return len(wantedLatest) > 0, nil
			}, view)
			if err == nil {
				return len(wantedLatest) > 0, nil
			}
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			if isStateHistorySharedPack(seq0Value) {
				return false, err
			}
			row, legacyErr := decodePersistedStateDomainChange(seq0Value, num, 0)
			if legacyErr != nil {
				return false, err
			}
			_ = recordRow(row)
			return len(wantedLatest) > 0, nil
		}

		// Repaired block (seq > 0 present): merge seq0 + repairs in canonical seq order without caching.
		rowsBySeq := make(map[uint64]*StateDomainChange, len(repairs)+8)
		if len(seq0Value) > 0 {
			_, err := iteratePersistedStateDomainChangeBlockBorrowedWithScratch(seq0Value, num, &scratch, func(row *StateDomainChange) (bool, error) {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				rowsBySeq[row.Seq] = cloneStateDomainChange(row)
				return true, nil
			}, view)
			if err != nil {
				if ctx.Err() != nil {
					return false, ctx.Err()
				}
				if isStateHistorySharedPack(seq0Value) {
					return false, err
				}
				clear(rowsBySeq)
				row, legacyErr := decodePersistedStateDomainChange(seq0Value, num, 0)
				if legacyErr != nil {
					return false, err
				}
				rowsBySeq[0] = row
			}
		}
		for seq, row := range repairs {
			rowsBySeq[seq] = row
		}
		seqs := make([]uint64, 0, len(rowsBySeq))
		for seq := range rowsBySeq {
			seqs = append(seqs, seq)
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		for _, seq := range seqs {
			_ = recordRow(rowsBySeq[seq])
			if len(wantedLatest) == 0 {
				return false, nil
			}
		}
		return len(wantedLatest) > 0, nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !it.Next() {
			break
		}
		key := it.Key()
		if !bytes.HasPrefix(key, stateChangeSetPrefix) || len(key) != len(stateChangeSetPrefix)+16 {
			continue
		}
		num := binary.BigEndian.Uint64(key[len(stateChangeSetPrefix):])
		if num < directFrom {
			continue
		}
		if num > headBlock {
			break
		}
		if haveBlock && num != block {
			cont, err := flushBlock(block)
			if err != nil || !cont {
				return err
			}
			seq0Value = seq0Value[:0]
			clear(repairs)
		}
		block = num
		haveBlock = true
		seq := binary.BigEndian.Uint64(key[len(stateChangeSetPrefix)+8:])
		if seq == 0 {
			seq0Value = append(seq0Value[:0], it.Value()...)
			continue
		}
		row, err := decodePersistedStateDomainChange(it.Value(), num, seq)
		if err != nil {
			return err
		}
		if repairs == nil {
			repairs = make(map[uint64]*StateDomainChange)
		}
		repairs[seq] = row
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := it.Error(); err != nil {
		return err
	}
	_, err := flushBlock(block)
	return err
}
