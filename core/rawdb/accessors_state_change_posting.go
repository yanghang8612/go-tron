package rawdb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/core/pointread"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

// StateChangePostingFrameRows is fixed by the complete mainnet benchmark:
// 2,552,895,165 source rows and 266,482,665 unique keys. Posting-256 reduced
// the estimated data blocks by 50.7175%; moving to 1024 saved only another
// 48,888,679 bytes (~46.6 MiB) while quadrupling the decode bound.
const StateChangePostingFrameRows uint16 = 256

// StateChangePostingEpochBlocks is the fixed block span of one v4 posting
// epoch (65,536 blocks, matching TRON TAPOS and Ancient V2 segment width).
// Every v4 posting frame stays strictly inside one epoch so expired epochs can
// be dropped in O(1) via a single DeleteRange.
const StateChangePostingEpochBlocks uint64 = 65536

const stateChangePostingValueVersion byte = 1

const stateChangePostingMaxEpoch = math.MaxUint64 / StateChangePostingEpochBlocks

var (
	postingV4EpochRangeDeletesCounter = metrics.NewRegisteredCounter("rawdb/state_change_posting_v4/epoch_range_deletes", nil)
	postingV4EpochsDroppedCounter     = metrics.NewRegisteredCounter("rawdb/state_change_posting_v4/epochs_dropped", nil)
)

// StateChangePostingEpoch returns the epoch index containing blockNum.
func StateChangePostingEpoch(blockNum uint64) uint64 {
	return blockNum / StateChangePostingEpochBlocks
}

// StateChangePostingExpiredEndEpoch returns the exclusive upper epoch bound
// whose epochs [0, endEpoch) have every block <= prunedThrough.
func StateChangePostingExpiredEndEpoch(prunedThrough uint64) uint64 {
	if prunedThrough == math.MaxUint64 {
		return stateChangePostingMaxEpoch + 1
	}
	return (prunedThrough + 1) / StateChangePostingEpochBlocks
}

func stateChangePostingExpiredEndEpoch(prunedThrough uint64) uint64 {
	return StateChangePostingExpiredEndEpoch(prunedThrough)
}

func stateChangePostingHash(latestKey []byte) [sha256.Size]byte { return sha256.Sum256(latestKey) }

const stateChangePostingDedupeSlots = 64
const stateChangePostingDedupeWays = 4

// stateChangePostingDeduper is a bounded four-way exact cache for repeated
// latest keys inside one block. Set overflow replaces an entry and may only
// reduce the hit rate; equality is still checked, so required work is never
// suppressed and lookup remains bounded on high-cardinality blocks.
type stateChangePostingDeduper struct {
	hashes [stateChangePostingDedupeSlots][sha256.Size]byte
	stamps [stateChangePostingDedupeSlots]uint32
	epoch  uint32
}

func (d *stateChangePostingDeduper) Reset() {
	d.epoch++
	if d.epoch == 0 {
		d.stamps = [stateChangePostingDedupeSlots]uint32{}
		d.epoch = 1
	}
}

func (d *stateChangePostingDeduper) Seen(hash [sha256.Size]byte) bool {
	if d.epoch == 0 {
		d.Reset()
	}
	set := int(binary.BigEndian.Uint16(hash[:2])) & (stateChangePostingDedupeSlots/stateChangePostingDedupeWays - 1)
	base := set * stateChangePostingDedupeWays
	empty := -1
	for way := 0; way < stateChangePostingDedupeWays; way++ {
		slot := base + way
		if d.stamps[slot] != d.epoch {
			if empty < 0 {
				empty = slot
			}
			continue
		}
		if d.hashes[slot] == hash {
			return true
		}
	}
	slot := empty
	if slot < 0 {
		slot = base + int(hash[2])&(stateChangePostingDedupeWays-1)
	}
	d.hashes[slot] = hash
	d.stamps[slot] = d.epoch
	return false
}

func stateChangePostingKey(hash [sha256.Size]byte, firstBlock uint64) []byte {
	key := make([]byte, 0, len(stateChangePostingPrefix)+sha256.Size+8)
	return appendStateChangePostingKey(key, hash, firstBlock)
}

func appendStateChangePostingKey(dst []byte, hash [sha256.Size]byte, firstBlock uint64) []byte {
	dst = append(dst, stateChangePostingPrefix...)
	dst = append(dst, hash[:]...)
	return binary.BigEndian.AppendUint64(dst, firstBlock)
}

func stateChangePostingHashPrefix(hash [sha256.Size]byte) []byte {
	key := make([]byte, len(stateChangePostingPrefix)+sha256.Size)
	copy(key, stateChangePostingPrefix)
	copy(key[len(stateChangePostingPrefix):], hash[:])
	return key
}

func stateChangePostingV4Key(hash [sha256.Size]byte, firstBlock uint64) []byte {
	key := make([]byte, 0, len(stateChangePostingV4Prefix)+8+sha256.Size+8)
	return appendStateChangePostingV4Key(key, hash, firstBlock)
}

func appendStateChangePostingV4Key(dst []byte, hash [sha256.Size]byte, firstBlock uint64) []byte {
	dst = append(dst, stateChangePostingV4Prefix...)
	dst = binary.BigEndian.AppendUint64(dst, StateChangePostingEpoch(firstBlock))
	dst = append(dst, hash[:]...)
	return binary.BigEndian.AppendUint64(dst, firstBlock)
}

func stateChangePostingV4EpochPrefix(epoch uint64) []byte {
	key := make([]byte, 0, len(stateChangePostingV4Prefix)+8)
	key = append(key, stateChangePostingV4Prefix...)
	return binary.BigEndian.AppendUint64(key, epoch)
}

func stateChangePostingV4EpochHashPrefix(epoch uint64, hash [sha256.Size]byte) []byte {
	key := make([]byte, 0, len(stateChangePostingV4Prefix)+8+sha256.Size)
	key = append(key, stateChangePostingV4Prefix...)
	key = binary.BigEndian.AppendUint64(key, epoch)
	return append(key, hash[:]...)
}

func isStateChangePostingKeyPrefix(prefix []byte) bool {
	return bytes.HasPrefix(prefix, stateChangePostingPrefix) || bytes.HasPrefix(prefix, stateChangePostingV4Prefix)
}

// parseStateChangePostingKey validates either a legacy v3 or epoch-prefixed v4
// physical posting key and extracts its fields. For v4 keys, the leading epoch
// must match StateChangePostingEpoch(firstBlock).
func parseStateChangePostingKey(key []byte) (isV4 bool, epoch uint64, hash [sha256.Size]byte, firstBlock uint64, ok bool) {
	v3Len := len(stateChangePostingPrefix) + sha256.Size + 8
	if len(key) == v3Len && bytes.HasPrefix(key, stateChangePostingPrefix) {
		copy(hash[:], key[len(stateChangePostingPrefix):len(stateChangePostingPrefix)+sha256.Size])
		firstBlock = binary.BigEndian.Uint64(key[len(key)-8:])
		return false, StateChangePostingEpoch(firstBlock), hash, firstBlock, true
	}
	v4Len := len(stateChangePostingV4Prefix) + 8 + sha256.Size + 8
	if len(key) == v4Len && bytes.HasPrefix(key, stateChangePostingV4Prefix) {
		off := len(stateChangePostingV4Prefix)
		epoch = binary.BigEndian.Uint64(key[off : off+8])
		copy(hash[:], key[off+8:off+8+sha256.Size])
		firstBlock = binary.BigEndian.Uint64(key[len(key)-8:])
		if epoch != StateChangePostingEpoch(firstBlock) {
			return false, 0, [sha256.Size]byte{}, 0, false
		}
		return true, epoch, hash, firstBlock, true
	}
	return false, 0, [sha256.Size]byte{}, 0, false
}

func stateChangeKeyDirectoryKey(latestKey []byte) []byte {
	key := make([]byte, 0, len(stateChangeKeyDirectoryPrefix)+len(latestKey))
	key = append(key, stateChangeKeyDirectoryPrefix...)
	return append(key, latestKey...)
}

func encodeStateChangePosting(blocks []uint64) ([]byte, error) {
	if len(blocks) == 0 || len(blocks) > int(StateChangePostingFrameRows) {
		return nil, fmt.Errorf("rawdb: invalid state change posting count %d", len(blocks))
	}
	value := make([]byte, 1+binary.MaxVarintLen64*(len(blocks)+1))
	value[0] = stateChangePostingValueVersion
	off := 1
	off += binary.PutUvarint(value[off:], uint64(len(blocks)))
	previous := blocks[0]
	for i := 1; i < len(blocks); i++ {
		if blocks[i] <= previous {
			return nil, fmt.Errorf("rawdb: non-increasing state change posting block %d after %d", blocks[i], previous)
		}
		off += binary.PutUvarint(value[off:], blocks[i]-previous)
		previous = blocks[i]
	}
	return value[:off], nil
}

func decodeStateChangePosting(firstBlock uint64, value []byte) ([]uint64, error) {
	return decodeStateChangePostingInto(firstBlock, value, nil)
}

// Read-only seeks reuse one bounded frame buffer. The owning decoder above
// keeps its existing result ownership for writers, pruning and restoration.
func decodeStateChangePostingInto(firstBlock uint64, value []byte, dst []uint64) ([]uint64, error) {
	if len(value) < 2 || value[0] != stateChangePostingValueVersion {
		return nil, fmt.Errorf("rawdb: malformed state change posting version/length %d", len(value))
	}
	count, n := binary.Uvarint(value[1:])
	if n <= 0 || count == 0 || count > uint64(StateChangePostingFrameRows) {
		return nil, errors.New("rawdb: malformed state change posting count")
	}
	if cap(dst) < int(count) {
		dst = make([]uint64, count)
	}
	blocks := dst[:count]
	blocks[0] = firstBlock
	off := 1 + n
	for i := 1; i < len(blocks); i++ {
		delta, consumed := binary.Uvarint(value[off:])
		if consumed <= 0 || delta == 0 || blocks[i-1] > math.MaxUint64-delta {
			return nil, fmt.Errorf("rawdb: malformed state change posting delta at %d", i)
		}
		blocks[i] = blocks[i-1] + delta
		off += consumed
	}
	if off != len(value) {
		return nil, fmt.Errorf("rawdb: trailing state change posting bytes %d", len(value)-off)
	}
	return blocks, nil
}

// singletonStateChangePostingValue is the immutable canonical encoding of a
// single-block live posting frame (version=1, count=1).
var singletonStateChangePostingValue = []byte{stateChangePostingValueVersion, 1}

// writeStateChangePostingIndex publishes the live-block epoch-prefixed v4 form.
// Bulk sync uses stateChangePostingCollector below to combine up to 256 blocks
// per single-epoch frame.
func writeStateChangePostingIndex(db ethdb.KeyValueWriter, latestKey []byte, blockNum uint64) error {
	hash := stateChangePostingHash(latestKey)
	epoch := StateChangePostingEpoch(blockNum)
	// Observe before writing either key and again after publishing the posting
	// so any live-posting sweep activated concurrently cannot observe a new
	// directory row or miss a newly written posting.
	ObserveStateChangePostingWrite(hash)
	if writer, ok := db.(keyPartsOwnedValueWriter); ok {
		if err := writer.PutKeyPartsOwnedValue(stateChangeKeyDirectoryPrefix, latestKey, nil); err != nil {
			return err
		}
		var suffix [8 + sha256.Size + 8]byte
		binary.BigEndian.PutUint64(suffix[:8], epoch)
		copy(suffix[8:8+sha256.Size], hash[:])
		binary.BigEndian.PutUint64(suffix[8+sha256.Size:], blockNum)
		if err := writer.PutKeyPartsOwnedValue(stateChangePostingV4Prefix, suffix[:], singletonStateChangePostingValue); err != nil {
			return err
		}
		ObserveStateChangePostingWrite(hash)
		return nil
	}
	if err := db.Put(stateChangeKeyDirectoryKey(latestKey), nil); err != nil {
		return err
	}
	if err := db.Put(stateChangePostingV4Key(hash, blockNum), singletonStateChangePostingValue); err != nil {
		return err
	}
	ObserveStateChangePostingWrite(hash)
	return nil
}

// deleteLiveStateChangePosting deletes only a single-block live frame. Packed
// frames are finalized history and remain immutable; pruning merely removes
// their authoritative changesets, after which readers reject stale candidates.
func deleteLiveStateChangePosting(db StateKVLatestStore, latestKey []byte, blockNum uint64) error {
	_, err := deleteLiveStateChangePostingWithScratch(db, latestKey, blockNum, nil)
	return err
}

func deleteLiveStateChangePostingWithScratch(db StateKVLatestStore, latestKey []byte, blockNum uint64, keyScratch []byte) ([]byte, error) {
	return deleteLiveStateChangePostingByHash(db, stateChangePostingHash(latestKey), blockNum, keyScratch)
}

// deleteLiveStateChangePostingByHash lets a block-level prune plan deduplicate
// repeated latest keys before point reads and reuse one physical-key buffer.
// It checks v4 first and falls back to legacy v3 only when absent in v4 so
// steady-state v4 blocks perform a single point lookup while upgraded databases
// still clean legacy v3 unindexed blocks seamlessly.
func deleteLiveStateChangePostingByHash(db StateKVLatestStore, hash [sha256.Size]byte, blockNum uint64, keyScratch []byte) ([]byte, error) {
	key := appendStateChangePostingV4Key(keyScratch[:0], hash, blockNum)
	value, exists, err := readLiveStateChangePosting(db, key, blockNum)
	if err != nil {
		return key, err
	}
	if exists {
		singleton, err := isSingletonStateChangePosting(blockNum, value)
		if err != nil {
			return key, err
		}
		if singleton {
			return key, db.Delete(key)
		}
		return key, nil
	}
	key = appendStateChangePostingKey(key[:0], hash, blockNum)
	value, exists, err = readLiveStateChangePosting(db, key, blockNum)
	if err != nil || !exists {
		return key, err
	}
	singleton, err := isSingletonStateChangePosting(blockNum, value)
	if err != nil {
		return key, err
	}
	if singleton {
		return key, db.Delete(key)
	}
	return key, nil
}

func isSingletonStateChangePosting(firstBlock uint64, value []byte) (bool, error) {
	if len(value) < 2 || value[0] != stateChangePostingValueVersion {
		return false, fmt.Errorf("rawdb: malformed state change posting version/length %d", len(value))
	}
	count, n := binary.Uvarint(value[1:])
	if n <= 0 || count == 0 || count > uint64(StateChangePostingFrameRows) {
		return false, errors.New("rawdb: malformed state change posting count")
	}
	if count == 1 {
		if off := 1 + n; off != len(value) {
			return false, fmt.Errorf("rawdb: trailing state change posting bytes %d", len(value)-off)
		}
		return true, nil
	}
	// Packed immutable frames are uncommon on this live-delete path. Retain
	// full validation for them, including delta overflow and trailing bytes.
	if _, err := decodeStateChangePosting(firstBlock, value); err != nil {
		return false, err
	}
	return false, nil
}

// readLiveStateChangePosting keeps success and miss paths allocation-free apart
// from the posting key itself. Prune scans invoke this for every historical
// change, while the formatted block context is only useful on an actual read
// error.
func readLiveStateChangePosting(db StateKVLatestStore, key []byte, blockNum uint64) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("rawdb: nil database while reading state change posting at block %d", blockNum)
	}
	if reader, ok := db.(interface {
		GetWithPresence([]byte) ([]byte, bool, error)
	}); ok {
		value, exists, err := reader.GetWithPresence(key)
		if err != nil {
			return nil, false, fmt.Errorf("rawdb: read state change posting at block %d: %w", blockNum, err)
		}
		return value, exists, nil
	}
	exists, err := db.Has(key)
	if err != nil {
		return nil, false, fmt.Errorf("rawdb: read state change posting at block %d presence: %w", blockNum, err)
	}
	if !exists {
		return nil, false, nil
	}
	value, err := db.Get(key)
	if err != nil {
		return nil, false, fmt.Errorf("rawdb: read state change posting at block %d: %w", blockNum, err)
	}
	return append([]byte(nil), value...), true, nil
}

type postingActiveFrame struct {
	blocks []uint64
	idx    int
}

// postingFrameMerger maintains active decoded posting frames in ascending order
// of their next unread block. When frames are disjoint, only the inline scratch
// buffer is used (zero heap allocations).
type postingFrameMerger struct {
	scratch [StateChangePostingFrameRows]uint64
	blocks  []uint64
	idx     int
	extra   []postingActiveFrame
}

func (m *postingFrameMerger) empty() bool {
	return m.idx >= len(m.blocks) && len(m.extra) == 0
}

func (m *postingFrameMerger) spillInlineToHeap() {
	if m.idx < len(m.blocks) {
		rem := make([]uint64, len(m.blocks)-m.idx)
		copy(rem, m.blocks[m.idx:])
		m.pushHeap(postingActiveFrame{blocks: rem})
		m.blocks = nil
		m.idx = 0
	}
}

func (m *postingFrameMerger) addDecoded(blocks []uint64, fromBlock, toBlock uint64) {
	start := 0
	for start < len(blocks) && blocks[start] < fromBlock {
		start++
	}
	end := len(blocks)
	for end > start && blocks[end-1] > toBlock {
		end--
	}
	if start < end {
		m.blocks = blocks[start:end]
		m.idx = 0
	} else {
		m.blocks = nil
		m.idx = 0
	}
}

func (m *postingFrameMerger) peekMin() (uint64, bool) {
	hasInline := m.idx < len(m.blocks)
	hasHeap := len(m.extra) > 0
	if !hasInline && !hasHeap {
		return 0, false
	}
	if !hasHeap {
		return m.blocks[m.idx], true
	}
	if !hasInline {
		return m.extra[0].blocks[m.extra[0].idx], true
	}
	a := m.blocks[m.idx]
	b := m.extra[0].blocks[m.extra[0].idx]
	if a <= b {
		return a, true
	}
	return b, true
}

func (m *postingFrameMerger) popMin() uint64 {
	hasInline := m.idx < len(m.blocks)
	hasHeap := len(m.extra) > 0
	if hasInline && (!hasHeap || m.blocks[m.idx] <= m.extra[0].blocks[m.extra[0].idx]) {
		v := m.blocks[m.idx]
		m.idx++
		if m.idx >= len(m.blocks) {
			m.blocks = nil
			m.idx = 0
		}
		return v
	}
	top := &m.extra[0]
	v := top.blocks[top.idx]
	top.idx++
	if top.idx >= len(top.blocks) {
		last := len(m.extra) - 1
		m.extra[0] = m.extra[last]
		m.extra[last] = postingActiveFrame{}
		m.extra = m.extra[:last]
		if len(m.extra) > 0 {
			m.siftDown(0)
		}
	} else {
		m.siftDown(0)
	}
	return v
}

func (m *postingFrameMerger) pushHeap(f postingActiveFrame) {
	m.extra = append(m.extra, f)
	m.siftUp(len(m.extra) - 1)
}

func (m *postingFrameMerger) siftUp(i int) {
	for i > 0 {
		p := (i - 1) / 2
		if m.extra[p].blocks[m.extra[p].idx] <= m.extra[i].blocks[m.extra[i].idx] {
			break
		}
		m.extra[p], m.extra[i] = m.extra[i], m.extra[p]
		i = p
	}
}

func (m *postingFrameMerger) siftDown(i int) {
	n := len(m.extra)
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		smallest := left
		if right := left + 1; right < n && m.extra[right].blocks[m.extra[right].idx] < m.extra[left].blocks[m.extra[left].idx] {
			smallest = right
		}
		if m.extra[i].blocks[m.extra[i].idx] <= m.extra[smallest].blocks[m.extra[smallest].idx] {
			break
		}
		m.extra[i], m.extra[smallest] = m.extra[smallest], m.extra[i]
		i = smallest
	}
}

// stateChangePostingV3Cursor lazily yields strictly ascending candidate blocks
// in [fromBlock, toBlock] from legacy v3 posting rows for hash, merging
// overlapping frames with a bounded lookahead horizon.
type stateChangePostingV3Cursor struct {
	ctx             context.Context
	prefix          []byte
	fromBlock       uint64
	toBlock         uint64
	it              ethdb.Iterator
	merger          postingFrameMerger
	hasPeek         bool
	peekFirst       uint64
	hasLastLoaded   bool
	lastLoadedFirst uint64
	hasYielded      bool
	lastYielded     uint64
	itDone          bool
}

func newStateChangePostingV3Cursor(ctx context.Context, db ethdb.Iteratee, hash [sha256.Size]byte, fromBlock, toBlock uint64) *stateChangePostingV3Cursor {
	prefix := stateChangePostingHashPrefix(hash)
	return &stateChangePostingV3Cursor{
		ctx:       ctx,
		prefix:    prefix,
		fromBlock: fromBlock,
		toBlock:   toBlock,
		it:        db.NewIterator(prefix, nil),
	}
}

func (c *stateChangePostingV3Cursor) Close() {
	c.hasPeek = false
	if c.it != nil {
		c.it.Release()
		c.it = nil
	}
}

func (c *stateChangePostingV3Cursor) peekNextKey() (uint64, bool, error) {
	if c.hasPeek {
		return c.peekFirst, true, nil
	}
	if c.itDone || c.it == nil {
		return 0, false, nil
	}
	for {
		if err := c.ctx.Err(); err != nil {
			return 0, false, err
		}
		if !c.it.Next() {
			c.itDone = true
			if err := c.ctx.Err(); err != nil {
				return 0, false, err
			}
			return 0, false, c.it.Error()
		}
		if err := c.ctx.Err(); err != nil {
			return 0, false, err
		}
		key := c.it.Key()
		if len(key) != len(c.prefix)+8 || !bytes.HasPrefix(key, c.prefix) {
			continue
		}
		first := binary.BigEndian.Uint64(key[len(c.prefix):])
		if first > c.toBlock {
			c.itDone = true
			return 0, false, nil
		}
		c.hasPeek = true
		c.peekFirst = first
		return first, true, nil
	}
}

func (c *stateChangePostingV3Cursor) loadPeeked() error {
	first := c.peekFirst
	c.hasPeek = false
	c.merger.spillInlineToHeap()
	blocks, err := decodeStateChangePostingInto(first, c.it.Value(), c.merger.scratch[:0])
	if err != nil {
		return err
	}
	c.hasLastLoaded = true
	c.lastLoadedFirst = first
	c.merger.addDecoded(blocks, c.fromBlock, c.toBlock)
	return nil
}

func (c *stateChangePostingV3Cursor) Next() (uint64, bool, error) {
	for {
		if c.merger.empty() {
			_, ok, err := c.peekNextKey()
			if err != nil {
				return 0, false, err
			}
			if !ok {
				return 0, false, nil
			}
			if err := c.loadPeeked(); err != nil {
				return 0, false, err
			}
			continue
		}
		minB, _ := c.merger.peekMin()
		if c.hasYielded && minB <= c.lastYielded {
			c.merger.popMin()
			continue
		}
		if !c.hasLastLoaded || minB > c.lastLoadedFirst {
			nextFirst, ok, err := c.peekNextKey()
			if err != nil {
				return 0, false, err
			}
			if ok && nextFirst < minB {
				if err := c.loadPeeked(); err != nil {
					return 0, false, err
				}
				continue
			}
		}
		b := c.merger.popMin()
		if c.hasYielded && b == c.lastYielded {
			continue
		}
		c.hasYielded = true
		c.lastYielded = b
		return b, true, nil
	}
}

// stateChangePostingV4Cursor lazily yields strictly ascending candidate blocks
// in [fromBlock, toBlock] from epoch-prefixed v4 posting rows for hash. It uses
// epoch-jumping probes over stateChangePostingV4Prefix so unbounded queries
// (e.g. toBlock == ^uint64(0)) touch only populated epochs (+1 probe) and
// empty-v4 databases exit in a single seek, while merging overlapping frames
// within each epoch without speculatively opening the next epoch.
type stateChangePostingV4Cursor struct {
	ctx             context.Context
	db              ethdb.Iteratee
	hash            [sha256.Size]byte
	fromBlock       uint64
	toBlock         uint64
	nextEpoch       uint64
	maxEpoch        uint64
	curEpoch        uint64
	curPrefix       []byte
	it              ethdb.Iterator
	merger          postingFrameMerger
	hasPeek         bool
	peekFirst       uint64
	hasLastLoaded   bool
	lastLoadedFirst uint64
	hasYielded      bool
	lastYielded     uint64
	epochItDone     bool
	done            bool
}

func newStateChangePostingV4Cursor(ctx context.Context, db ethdb.Iteratee, hash [sha256.Size]byte, fromBlock, toBlock uint64) *stateChangePostingV4Cursor {
	return &stateChangePostingV4Cursor{
		ctx:       ctx,
		db:        db,
		hash:      hash,
		fromBlock: fromBlock,
		toBlock:   toBlock,
		nextEpoch: StateChangePostingEpoch(fromBlock),
		maxEpoch:  StateChangePostingEpoch(toBlock),
	}
}

func (c *stateChangePostingV4Cursor) Close() {
	c.hasPeek = false
	if c.it != nil {
		c.it.Release()
		c.it = nil
	}
}

const stateChangePostingV4DirectEpochWindow = 4

func (c *stateChangePostingV4Cursor) openNextEpoch() (bool, error) {
	c.Close()
	c.peekFirst = 0
	c.hasLastLoaded = false
	c.lastLoadedFirst = 0
	c.epochItDone = false
	for !c.done {
		if err := c.ctx.Err(); err != nil {
			return false, err
		}
		if c.nextEpoch > c.maxEpoch {
			c.done = true
			return false, nil
		}
		// Fast path for short hot-window queries spanning <= 5 epochs (covers
		// mainnet's entire 262,144-block hot window): directly open the exact
		// (epoch, hash) prefix iterator without a separate epoch-probe seek.
		if c.maxEpoch-c.nextEpoch <= stateChangePostingV4DirectEpochWindow {
			epoch := c.nextEpoch
			if epoch >= stateChangePostingMaxEpoch {
				c.done = true
			} else {
				c.nextEpoch = epoch + 1
			}
			c.curEpoch = epoch
			c.curPrefix = stateChangePostingV4EpochHashPrefix(epoch, c.hash)
			c.it = c.db.NewIterator(c.curPrefix, nil)
			return true, nil
		}
		var start [8]byte
		binary.BigEndian.PutUint64(start[:], c.nextEpoch)
		probe := c.db.NewIterator(stateChangePostingV4Prefix, start[:])
		hasNext := probe.Next()
		if err := c.ctx.Err(); err != nil {
			probe.Release()
			return false, err
		}
		if !hasNext {
			err := probe.Error()
			probe.Release()
			c.done = true
			return false, err
		}
		key := probe.Key()
		isV4, foundEpoch, foundHash, _, valid := parseStateChangePostingKey(key)
		probeErr := probe.Error()
		probe.Release()
		if probeErr != nil {
			return false, probeErr
		}
		if !valid || !isV4 {
			return false, fmt.Errorf("rawdb: malformed v4 state change posting key length %d", len(key))
		}
		if foundEpoch > c.maxEpoch {
			c.done = true
			return false, nil
		}
		// Advance nextEpoch past foundEpoch (guarding overflow at max epoch).
		if foundEpoch >= stateChangePostingMaxEpoch {
			c.done = true
		} else {
			c.nextEpoch = foundEpoch + 1
		}
		// Keys within an epoch are ordered by hash; if the smallest key in
		// foundEpoch already sorts after our target hash, our hash cannot exist
		// in foundEpoch.
		if bytes.Compare(foundHash[:], c.hash[:]) > 0 {
			continue
		}
		c.curEpoch = foundEpoch
		c.curPrefix = stateChangePostingV4EpochHashPrefix(foundEpoch, c.hash)
		c.it = c.db.NewIterator(c.curPrefix, nil)
		return true, nil
	}
	return false, nil
}

func (c *stateChangePostingV4Cursor) peekNextKeyInEpoch() (uint64, bool, error) {
	if c.hasPeek {
		return c.peekFirst, true, nil
	}
	if c.epochItDone || c.it == nil {
		return 0, false, nil
	}
	for {
		if err := c.ctx.Err(); err != nil {
			return 0, false, err
		}
		if !c.it.Next() {
			err := c.it.Error()
			c.Close()
			c.epochItDone = true
			if err != nil {
				return 0, false, err
			}
			if err := c.ctx.Err(); err != nil {
				return 0, false, err
			}
			return 0, false, nil
		}
		if err := c.ctx.Err(); err != nil {
			return 0, false, err
		}
		key := c.it.Key()
		if len(key) != len(c.curPrefix)+8 || !bytes.HasPrefix(key, c.curPrefix) {
			continue
		}
		first := binary.BigEndian.Uint64(key[len(c.curPrefix):])
		if StateChangePostingEpoch(first) != c.curEpoch {
			return 0, false, fmt.Errorf("rawdb: v4 posting key firstBlock %d mismatches epoch %d", first, c.curEpoch)
		}
		if first > c.toBlock {
			c.done = true
			c.epochItDone = true
			c.Close()
			return 0, false, nil
		}
		c.hasPeek = true
		c.peekFirst = first
		return first, true, nil
	}
}

func (c *stateChangePostingV4Cursor) loadPeekedInEpoch() error {
	first := c.peekFirst
	c.hasPeek = false
	c.merger.spillInlineToHeap()
	blocks, err := decodeStateChangePostingInto(first, c.it.Value(), c.merger.scratch[:0])
	if err != nil {
		return err
	}
	if last := blocks[len(blocks)-1]; StateChangePostingEpoch(last) != c.curEpoch {
		return fmt.Errorf("rawdb: v4 posting block %d crosses epoch %d", last, c.curEpoch)
	}
	c.hasLastLoaded = true
	c.lastLoadedFirst = first
	c.merger.addDecoded(blocks, c.fromBlock, c.toBlock)
	return nil
}

func (c *stateChangePostingV4Cursor) Next() (uint64, bool, error) {
	for {
		if c.merger.empty() {
			if c.it == nil || c.epochItDone {
				if c.done {
					return 0, false, nil
				}
				opened, err := c.openNextEpoch()
				if err != nil || !opened {
					return 0, false, err
				}
			}
			_, ok, err := c.peekNextKeyInEpoch()
			if err != nil {
				return 0, false, err
			}
			if !ok {
				continue
			}
			if err := c.loadPeekedInEpoch(); err != nil {
				return 0, false, err
			}
			continue
		}
		minB, _ := c.merger.peekMin()
		if c.hasYielded && minB <= c.lastYielded {
			c.merger.popMin()
			continue
		}
		if !c.hasLastLoaded || minB > c.lastLoadedFirst {
			nextFirst, ok, err := c.peekNextKeyInEpoch()
			if err != nil {
				return 0, false, err
			}
			if ok && nextFirst < minB {
				if err := c.loadPeekedInEpoch(); err != nil {
					return 0, false, err
				}
				continue
			}
		}
		b := c.merger.popMin()
		if c.hasYielded && b == c.lastYielded {
			continue
		}
		c.hasYielded = true
		c.lastYielded = b
		return b, true, nil
	}
}

// iterateStateChangePostingCandidatesContext is the cancellable form used by
// archive RPC reads. It merges legacy v3 and epoch-prefixed v4 hash candidates
// in strictly increasing block order; every candidate must subsequently be
// checked against the original latest key reconstructed from its authoritative
// changeset. Posting frames can outlive their pruned authoritative changesets,
// so a canceled request must stop while skipping stale candidates rather than
// only after a matching callback is reached.
func iterateStateChangePostingCandidatesContext(ctx context.Context, db ethdb.Iteratee, latestKey []byte, fromBlock, toBlock uint64, fn func(uint64) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if fromBlock > toBlock {
		return nil
	}
	hash := stateChangePostingHash(latestKey)
	v3 := newStateChangePostingV3Cursor(ctx, db, hash, fromBlock, toBlock)
	defer v3.Close()
	v4 := newStateChangePostingV4Cursor(ctx, db, hash, fromBlock, toBlock)
	defer v4.Close()

	b3, ok3, err := v3.Next()
	if err != nil {
		return err
	}
	b4, ok4, err := v4.Next()
	if err != nil {
		return err
	}
	var lastBlock uint64
	hasLast := false
	for ok3 || ok4 {
		var (
			blockNum  uint64
			advanceV3 bool
			advanceV4 bool
		)
		switch {
		case ok3 && (!ok4 || b3 < b4):
			blockNum = b3
			advanceV3 = true
		case ok4 && (!ok3 || b4 < b3):
			blockNum = b4
			advanceV4 = true
		default:
			blockNum = b3
			advanceV3 = true
			advanceV4 = true
		}
		// A steady-state ETL pass or v3->v4 upgrade can pack canonical blocks
		// that already carry earlier inline singleton posting rows. Skip
		// duplicates and enforce strictly increasing candidate order. Invoke
		// fn before advancing cursors so first-match callers do not eagerly
		// open subsequent V4 epoch iterators after returning cont=false.
		if !hasLast || blockNum > lastBlock {
			if err := ctx.Err(); err != nil {
				return err
			}
			hasLast = true
			lastBlock = blockNum
			cont, err := fn(blockNum)
			if err != nil || !cont {
				return err
			}
		}
		if advanceV3 {
			b3, ok3, err = v3.Next()
			if err != nil {
				return err
			}
		}
		if advanceV4 {
			b4, ok4, err = v4.Next()
			if err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

type StateChangePostingBuildResult struct {
	FromBlock     uint64
	ToBlock       uint64
	SourceRows    uint64
	DirectoryRows uint64
	PostingRows   uint64
	ETL           etl.Stats
}

type stateChangePostingCollector struct {
	postings         *etl.Collector
	directory        *etl.Collector
	latestKeyScratch []byte
	result           StateChangePostingBuildResult
}

func newStateChangePostingCollector(fromBlock, toBlock uint64, opts etl.Options) (*stateChangePostingCollector, error) {
	postings, err := etl.NewCollector(opts)
	if err != nil {
		return nil, err
	}
	directory, err := etl.NewCollector(opts)
	if err != nil {
		_ = postings.Close()
		return nil, err
	}
	return &stateChangePostingCollector{postings: postings, directory: directory, result: StateChangePostingBuildResult{FromBlock: fromBlock, ToBlock: toBlock}}, nil
}

func (c *stateChangePostingCollector) Close() {
	_ = c.postings.Close()
	_ = c.directory.Close()
}

func (c *stateChangePostingCollector) Collect(change *StateDomainChange) error {
	latestKey, err := appendStateDomainChangeLatestKey(c.latestKeyScratch[:0], change)
	if err != nil {
		return err
	}
	c.latestKeyScratch = latestKey
	hash := stateChangePostingHash(latestKey)
	epoch := StateChangePostingEpoch(change.BlockNum)
	if err := c.postings.PutEncoded(8+sha256.Size+8, 0, func(sortKey, _ []byte) {
		binary.BigEndian.PutUint64(sortKey[:8], epoch)
		copy(sortKey[8:8+sha256.Size], hash[:])
		binary.BigEndian.PutUint64(sortKey[8+sha256.Size:], change.BlockNum)
	}); err != nil {
		return err
	}
	if err := c.directory.PutEncoded(len(stateChangeKeyDirectoryPrefix)+len(latestKey), 0, func(key, _ []byte) {
		copy(key, stateChangeKeyDirectoryPrefix)
		copy(key[len(stateChangeKeyDirectoryPrefix):], latestKey)
	}); err != nil {
		return err
	}
	c.result.SourceRows++
	return nil
}

func (c *stateChangePostingCollector) Load(writer ethdb.KeyValueWriter, interrupted func() bool) (*StateChangePostingBuildResult, error) {
	directoryStats, err := c.directory.LoadInterruptible(writer, interrupted)
	if errors.Is(err, etl.ErrLoadInterrupted) {
		return nil, ErrStateHistoryIndexRebuildInterrupted
	}
	if err != nil {
		return nil, err
	}
	c.result.DirectoryRows = directoryStats.AppliedPuts
	postingWriter := newStateChangePostingETLWriter(writer, int(StateChangePostingFrameRows))
	defer postingWriter.Close()
	stats, err := c.postings.LoadInterruptible(postingWriter, interrupted)
	if errors.Is(err, etl.ErrLoadInterrupted) {
		return nil, ErrStateHistoryIndexRebuildInterrupted
	}
	if err == nil {
		err = postingWriter.Finish()
	}
	if err != nil {
		return nil, err
	}
	c.result.PostingRows = postingWriter.rows
	stats.BatchWrites += postingWriter.batchWrites
	c.result.ETL = stats
	result := c.result
	return &result, nil
}

type stateChangePostingETLWriter struct {
	target      ethdb.KeyValueWriter
	batch       ethdb.Batch
	frameRows   int
	epoch       uint64
	hash        [sha256.Size]byte
	blocks      []uint64
	haveKey     bool
	rows        uint64
	batchWrites uint64
}

func newStateChangePostingETLWriter(target ethdb.KeyValueWriter, frameRows int) *stateChangePostingETLWriter {
	w := &stateChangePostingETLWriter{target: target, frameRows: frameRows}
	if batcher, ok := target.(ethdb.Batcher); ok {
		w.batch = batcher.NewBatch()
	}
	return w
}

func (w *stateChangePostingETLWriter) Put(key, _ []byte) error {
	if len(key) != 8+sha256.Size+8 {
		return fmt.Errorf("rawdb: state change posting ETL key length %d", len(key))
	}
	epoch := binary.BigEndian.Uint64(key[:8])
	var hash [sha256.Size]byte
	copy(hash[:], key[8:8+sha256.Size])
	blockNum := binary.BigEndian.Uint64(key[8+sha256.Size:])
	if StateChangePostingEpoch(blockNum) != epoch {
		return fmt.Errorf("rawdb: state change posting ETL block %d mismatches epoch %d", blockNum, epoch)
	}
	if w.haveKey && (epoch != w.epoch || hash != w.hash) {
		if err := w.flushAll(); err != nil {
			return err
		}
	}
	if !w.haveKey || epoch != w.epoch || hash != w.hash {
		w.epoch, w.hash, w.haveKey = epoch, hash, true
	}
	if len(w.blocks) != 0 && w.blocks[len(w.blocks)-1] >= blockNum {
		return fmt.Errorf("rawdb: unordered state change posting ETL block %d", blockNum)
	}
	w.blocks = append(w.blocks, blockNum)
	if len(w.blocks) == w.frameRows {
		return w.flushFrame()
	}
	return nil
}

func (w *stateChangePostingETLWriter) Delete([]byte) error {
	return errors.New("rawdb: unexpected state change posting ETL delete")
}

func (w *stateChangePostingETLWriter) Finish() error {
	if err := w.flushAll(); err != nil {
		return err
	}
	return w.flushBatch()
}

func (w *stateChangePostingETLWriter) Close() {
	if w.batch != nil {
		w.batch.Close()
	}
}

func (w *stateChangePostingETLWriter) flushBatch() error {
	if w.batch == nil || w.batch.ValueSize() == 0 {
		return nil
	}
	if err := w.batch.Write(); err != nil {
		return err
	}
	w.batch.Reset()
	w.batchWrites++
	return nil
}

func (w *stateChangePostingETLWriter) flushAll() error {
	if err := w.flushFrame(); err != nil {
		return err
	}
	w.haveKey = false
	return nil
}

func (w *stateChangePostingETLWriter) flushFrame() error {
	if len(w.blocks) == 0 {
		return nil
	}
	value, err := encodeStateChangePosting(w.blocks)
	if err != nil {
		return err
	}
	target := w.target
	if w.batch != nil {
		target = w.batch
	}
	ObserveStateChangePostingWrite(w.hash)
	if err := target.Put(stateChangePostingV4Key(w.hash, w.blocks[0]), value); err != nil {
		return err
	}
	ObserveStateChangePostingWrite(w.hash)
	w.rows++
	w.blocks = w.blocks[:0]
	if w.batch != nil && w.batch.ValueSize() >= ethdb.IdealBatchSize {
		return w.flushBatch()
	}
	return nil
}

// PruneStateChangePostingV4EpochsThrough drops every wholly expired v4 posting
// epoch [0, (prunedThrough+1)/65536) in O(1) via DeleteRange whenever at least
// one expired v4 key is present. When no expired v4 rows exist, no range
// tombstone is written.
func PruneStateChangePostingV4EpochsThrough(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64) (epochsDropped uint64, rangeDeleted bool, err error) {
	_, _, epochsDropped, rangeDeleted, err = pruneStateChangePostingV4EpochRange(ctx, db, 0, stateChangePostingExpiredEndEpoch(prunedThrough))
	return epochsDropped, rangeDeleted, err
}

// PruneStateChangePostingV4EpochsThroughRange drops every wholly expired v4
// posting epoch in [0, (prunedThrough+1)/65536) and returns the exact deleted
// half-open epoch range [firstDeletedEpoch, endDeletedEpochExclusive) so
// callers can schedule bounded manual compaction strictly over reclaimed epochs
// instead of rewriting active epochs.
func PruneStateChangePostingV4EpochsThroughRange(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64) (firstDeletedEpoch, endDeletedEpochExclusive, epochsDropped uint64, rangeDeleted bool, err error) {
	return pruneStateChangePostingV4EpochRange(ctx, db, 0, stateChangePostingExpiredEndEpoch(prunedThrough))
}

func pruneStateChangePostingV4EpochRange(ctx context.Context, db ethdb.KeyValueStore, startEpoch, endEpochExclusive uint64) (firstDeletedEpoch, endDeletedEpochExclusive, epochsDropped uint64, rangeDeleted bool, err error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, 0, 0, false, err
	}
	if db == nil {
		return 0, 0, 0, false, errors.New("rawdb: nil database for v4 posting epoch prune")
	}
	if startEpoch >= endEpochExclusive {
		return 0, 0, 0, false, nil
	}
	var startSeek [8]byte
	binary.BigEndian.PutUint64(startSeek[:], startEpoch)
	probe := db.NewIterator(stateChangePostingV4Prefix, startSeek[:])
	hasNext := probe.Next()
	if !hasNext {
		err := probe.Error()
		probe.Release()
		return 0, 0, 0, false, err
	}
	firstKey := bytes.Clone(probe.Key())
	probeErr := probe.Error()
	probe.Release()
	if probeErr != nil {
		return 0, 0, 0, false, probeErr
	}
	isV4, firstEpoch, _, _, valid := parseStateChangePostingKey(firstKey)
	if !valid || !isV4 {
		return 0, 0, 0, false, fmt.Errorf("rawdb: malformed v4 state change posting key length %d", len(firstKey))
	}
	if firstEpoch >= endEpochExclusive {
		return 0, 0, 0, false, nil
	}
	startKey := stateChangePostingV4EpochPrefix(firstEpoch)
	var endKey []byte
	if endEpochExclusive > stateChangePostingMaxEpoch {
		endKey = prefixUpperBound(stateChangePostingV4Prefix)
	} else {
		endKey = stateChangePostingV4EpochPrefix(endEpochExclusive)
	}
	span := endEpochExclusive - firstEpoch
	if deleter, ok := db.(ethdb.KeyValueRangeDeleter); ok {
		err := deleter.DeleteRange(startKey, endKey)
		if err == nil {
			postingV4EpochRangeDeletesCounter.Inc(1)
			postingV4EpochsDroppedCounter.Inc(int64(span))
			return firstEpoch, endEpochExclusive, span, true, nil
		}
		if !errors.Is(err, ethdb.ErrTooManyKeys) {
			return 0, 0, 0, false, err
		}
	}
	// Fallback for stores without DeleteRange support (e.g. test memorydb).
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, 0, false, err
		}
		it := db.NewIterator(stateChangePostingV4Prefix, startKey[len(stateChangePostingV4Prefix):])
		keys := make([][]byte, 0, resetScanBatch)
		for it.Next() {
			k := it.Key()
			if bytes.Compare(k, endKey) >= 0 {
				break
			}
			keys = append(keys, bytes.Clone(k))
			if len(keys) >= resetScanBatch {
				break
			}
		}
		itErr := it.Error()
		it.Release()
		if itErr != nil {
			return 0, 0, 0, false, itErr
		}
		if len(keys) == 0 {
			break
		}
		batch := db.NewBatch()
		for _, k := range keys {
			if err := batch.Delete(k); err != nil {
				batch.Close()
				return 0, 0, 0, false, err
			}
		}
		if err := batch.Write(); err != nil {
			batch.Close()
			return 0, 0, 0, false, err
		}
		batch.Close()
		if len(keys) < resetScanBatch {
			break
		}
	}
	postingV4EpochRangeDeletesCounter.Inc(1)
	postingV4EpochsDroppedCounter.Inc(int64(span))
	return firstEpoch, endEpochExclusive, span, true, nil
}

// hasStateChangePostingForHash checks whether hash has at least one live
// posting row in either legacy v3 or epoch-prefixed v4.
func hasStateChangePostingForHash(db ethdb.Iteratee, hash [sha256.Size]byte) (bool, error) {
	it := db.NewIterator(stateChangePostingHashPrefix(hash), nil)
	found := it.Next()
	err := it.Error()
	it.Release()
	if err != nil || found {
		return found, err
	}
	return hasStateChangePostingV4ForHash(db, hash)
}

func hasStateChangePostingV4ForHash(db ethdb.Iteratee, hash [sha256.Size]byte) (bool, error) {
	var nextEpoch uint64
	for {
		var start [8]byte
		binary.BigEndian.PutUint64(start[:], nextEpoch)
		probe := db.NewIterator(stateChangePostingV4Prefix, start[:])
		hasNext := probe.Next()
		if !hasNext {
			err := probe.Error()
			probe.Release()
			return false, err
		}
		key := bytes.Clone(probe.Key())
		probeErr := probe.Error()
		probe.Release()
		if probeErr != nil {
			return false, probeErr
		}
		isV4, epoch, firstHash, _, valid := parseStateChangePostingKey(key)
		if !valid || !isV4 {
			return false, fmt.Errorf("rawdb: malformed v4 state change posting key length %d", len(key))
		}
		if bytes.Equal(firstHash[:], hash[:]) {
			return true, nil
		}
		if bytes.Compare(firstHash[:], hash[:]) < 0 {
			hitIt := db.NewIterator(stateChangePostingV4EpochHashPrefix(epoch, hash), nil)
			found := hitIt.Next()
			err := hitIt.Error()
			hitIt.Release()
			if err != nil || found {
				return found, err
			}
		}
		if epoch >= stateChangePostingMaxEpoch {
			return false, nil
		}
		nextEpoch = epoch + 1
	}
}

// hasStateChangePostingV4InPrefixSeeker checks whether hash has at least one
// live v4 posting row in a PrefixSeeker view (without using NewIterator) and
// returns the first validated key/value bytes for scan-budget accounting.
func hasStateChangePostingV4InPrefixSeeker(view pointread.PrefixSeeker, hash [sha256.Size]byte) (key, value []byte, present bool, err error) {
	var nextEpoch uint64
	for {
		var start [8]byte
		binary.BigEndian.PutUint64(start[:], nextEpoch)
		probeKey, probeVal, ok, seekErr := view.SeekPrefix(stateChangePostingV4Prefix, start[:])
		if seekErr != nil || !ok {
			return nil, nil, false, seekErr
		}
		isV4, epoch, firstHash, firstBlock, valid := parseStateChangePostingKey(probeKey)
		if !valid || !isV4 {
			return nil, nil, false, errors.New("rawdb: malformed protected staging v4 posting")
		}
		if bytes.Equal(firstHash[:], hash[:]) {
			if len(probeVal) > maxStateChangePostingEncodedBytes {
				return nil, nil, false, errors.New("rawdb: malformed protected staging v4 posting")
			}
			if _, _, err := stateChangePostingLastBlock(firstBlock, probeVal); err != nil {
				return nil, nil, false, err
			}
			return probeKey, probeVal, true, nil
		}
		if bytes.Compare(firstHash[:], hash[:]) < 0 {
			postingPrefix := stateChangePostingV4EpochHashPrefix(epoch, hash)
			hitKey, hitVal, hitOK, hitErr := view.SeekPrefix(postingPrefix, nil)
			if hitErr != nil {
				return nil, nil, false, hitErr
			}
			if hitOK {
				if len(hitKey) != len(postingPrefix)+8 || !bytes.HasPrefix(hitKey, postingPrefix) || len(hitVal) > maxStateChangePostingEncodedBytes {
					return nil, nil, false, errors.New("rawdb: malformed protected staging v4 posting")
				}
				hitFirst := binary.BigEndian.Uint64(hitKey[len(postingPrefix):])
				if StateChangePostingEpoch(hitFirst) != epoch {
					return nil, nil, false, errors.New("rawdb: malformed protected staging v4 posting")
				}
				if _, _, err := stateChangePostingLastBlock(hitFirst, hitVal); err != nil {
					return nil, nil, false, err
				}
				return hitKey, hitVal, true, nil
			}
		}
		if epoch >= stateChangePostingMaxEpoch {
			return nil, nil, false, nil
		}
		nextEpoch = epoch + 1
	}
}

type StateChangePostingPruneResult struct {
	PostingRowsScanned     uint64
	PostingRowsDeleted     uint64
	PostingV4EpochsDropped uint64
	PostingV4RangeDeletes  uint64
	// Half-open epoch range [PostingV4DeletedStartEpoch, PostingV4DeletedEndEpoch)
	// reclaimed by DeleteRange when PostingV4RangeDeletes > 0.
	PostingV4DeletedStartEpoch uint64
	PostingV4DeletedEndEpoch   uint64
	DirectoryRowsScanned       uint64
	DirectoryRowsDeleted       uint64
}

// StateChangePostingPruneProgress reports bounded checkpoints while pruning
// the derived state-change index. Callers must treat Result as a snapshot; the
// final authoritative counters are returned by the prune function.
type StateChangePostingPruneProgress struct {
	Phase  string
	Result StateChangePostingPruneResult
}

type StateChangePostingPruneProgressFn func(StateChangePostingPruneProgress)

const stateChangePostingPruneProgressRows uint64 = 65_536

// PruneStaleStateChangePostingIndex reclaims only wholly stale immutable
// frames. Mixed live/stale frames remain unchanged and are filtered exactly by
// the mandatory changeset collision check.
func PruneStaleStateChangePostingIndex(db ethdb.KeyValueStore) (StateChangePostingPruneResult, error) {
	return pruneStaleStateChangePostingIndex(context.Background(), db, 0, false, nil)
}

// PruneStaleStateChangePostingIndexContext is the cancellable form used by
// online maintenance when no authoritative prune watermark is available.
func PruneStaleStateChangePostingIndexContext(ctx context.Context, db ethdb.KeyValueStore) (StateChangePostingPruneResult, error) {
	return pruneStaleStateChangePostingIndex(ctx, db, 0, false, nil)
}

// PruneStaleStateChangePostingIndexThroughContext reclaims immutable posting
// frames after hot StateDomainChanges have durably been pruned through the
// inclusive block watermark. Wholly expired v4 epochs are dropped in O(1) via
// DeleteRange, while any remaining legacy v3 rows and straddling v4 epoch
// frames are cleaned sequentially without random changeset reads. Frames that
// cross the watermark are conservatively retained until a later pass advances
// beyond them.
func PruneStaleStateChangePostingIndexThroughContext(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64) (StateChangePostingPruneResult, error) {
	return pruneStaleStateChangePostingIndex(ctx, db, prunedThrough, true, nil)
}

// PruneStaleStateChangePostingIndexThroughContextWithProgress is the offline
// maintenance form. The durable hot-prune watermark makes the posting sweep
// sequential, and progress checkpoints keep long scans observable.
func PruneStaleStateChangePostingIndexThroughContextWithProgress(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64, progress StateChangePostingPruneProgressFn) (StateChangePostingPruneResult, error) {
	return pruneStaleStateChangePostingIndex(ctx, db, prunedThrough, true, progress)
}

func pruneStaleStateChangePostingIndex(ctx context.Context, db ethdb.KeyValueStore, prunedThrough uint64, hasPruneWatermark bool, progress StateChangePostingPruneProgressFn) (StateChangePostingPruneResult, error) {
	var result StateChangePostingPruneResult
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	// With a durable watermark, retain a conservative fingerprint set for
	// hashes which still have a posting. The following directory sweep can then
	// perform two ordered scans instead of opening one Pebble iterator per
	// logical key. A 64-bit collision can only retain an orphan directory; it
	// can never delete a live one. The set is bounded by the unpruned hot suffix
	// rather than all history.
	var livePostingFingerprints map[uint64]struct{}
	if hasPruneWatermark {
		livePostingFingerprints = make(map[uint64]struct{})
	}
	report := func(phase string) {
		if progress != nil {
			progress(StateChangePostingPruneProgress{Phase: phase, Result: result})
		}
	}
	var expiredEndEpoch uint64
	if hasPruneWatermark {
		expiredEndEpoch = stateChangePostingExpiredEndEpoch(prunedThrough)
		if firstEpoch, endEpoch, dropped, didRange, err := PruneStateChangePostingV4EpochsThroughRange(ctx, db, prunedThrough); err != nil {
			return result, err
		} else if didRange {
			result.PostingV4EpochsDropped += dropped
			result.PostingV4RangeDeletes++
			result.PostingV4DeletedStartEpoch = firstEpoch
			result.PostingV4DeletedEndEpoch = endEpoch
		}
	}
	batch := db.NewBatch()
	defer batch.Close()
	scanPostingPrefix := func(prefix, start []byte, v4FastEpochLimit bool) error {
		postingIt := db.NewIterator(prefix, start)
		defer postingIt.Release()
		for postingIt.Next() {
			if err := ctx.Err(); err != nil {
				return err
			}
			key := postingIt.Key()
			isV4, epoch, wantHash, first, valid := parseStateChangePostingKey(key)
			if !valid {
				return fmt.Errorf("rawdb: malformed state change posting key length %d", len(key))
			}
			result.PostingRowsScanned++
			if v4FastEpochLimit && isV4 && hasPruneWatermark && epoch > expiredEndEpoch {
				// Every block in epochs > expiredEndEpoch is strictly > prunedThrough.
				livePostingFingerprints[binary.BigEndian.Uint64(wantHash[:8])] = struct{}{}
				if result.PostingRowsScanned%stateChangePostingPruneProgressRows == 0 {
					report("postings")
				}
				continue
			}
			blocks, err := decodeStateChangePosting(first, postingIt.Value())
			if err != nil {
				return err
			}
			// Hot-prune progress advances only after all authoritative changesets in
			// the covered prefix have been deleted. Trust that durable boundary. A
			// frame crossing the boundary is conservatively retained; verifying it
			// with random changeset reads would turn an otherwise ordered scan into
			// hours of point/range I/O on a large hot suffix.
			live := hasPruneWatermark && blocks[len(blocks)-1] > prunedThrough
			if !hasPruneWatermark {
				for _, blockNum := range blocks {
					if err := ctx.Err(); err != nil {
						return err
					}
					err := IterateStateDomainChanges(db, blockNum, func(change *StateDomainChange) (bool, error) {
						if err := ctx.Err(); err != nil {
							return false, err
						}
						latestKey, err := stateDomainChangeLatestKey(change)
						if err != nil {
							return false, err
						}
						hash := stateChangePostingHash(latestKey)
						if hash == wantHash {
							live = true
							return false, nil
						}
						return true, nil
					})
					if err != nil {
						return err
					}
					if live {
						break
					}
				}
			}
			if !live {
				if err := batch.Delete(key); err != nil {
					return err
				}
				result.PostingRowsDeleted++
			} else if hasPruneWatermark {
				livePostingFingerprints[binary.BigEndian.Uint64(wantHash[:8])] = struct{}{}
			}
			if result.PostingRowsScanned%stateChangePostingPruneProgressRows == 0 {
				report("postings")
			}
			if batch.ValueSize() >= ethdb.IdealBatchSize {
				if err := batch.Write(); err != nil {
					return err
				}
				batch.Reset()
			}
		}
		return postingIt.Error()
	}
	if err := scanPostingPrefix(stateChangePostingPrefix, nil, false); err != nil {
		return result, err
	}
	var v4Start []byte
	if hasPruneWatermark && expiredEndEpoch > 0 && expiredEndEpoch <= stateChangePostingMaxEpoch {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], expiredEndEpoch)
		v4Start = buf[:]
	}
	if !hasPruneWatermark || expiredEndEpoch <= stateChangePostingMaxEpoch {
		if err := scanPostingPrefix(stateChangePostingV4Prefix, v4Start, true); err != nil {
			return result, err
		}
	}
	if err := batch.Write(); err != nil {
		return result, err
	}
	batch.Reset()
	report("postings-complete")

	directoryIt := db.NewIterator(stateChangeKeyDirectoryPrefix, nil)
	for directoryIt.Next() {
		if err := ctx.Err(); err != nil {
			directoryIt.Release()
			return result, err
		}
		key := directoryIt.Key()
		if !bytes.HasPrefix(key, stateChangeKeyDirectoryPrefix) || len(key) == len(stateChangeKeyDirectoryPrefix) {
			directoryIt.Release()
			return result, errors.New("rawdb: malformed state change key directory row")
		}
		result.DirectoryRowsScanned++
		hash := stateChangePostingHash(key[len(stateChangeKeyDirectoryPrefix):])
		hasPosting := false
		if hasPruneWatermark {
			_, hasPosting = livePostingFingerprints[binary.BigEndian.Uint64(hash[:])]
		} else {
			var err error
			hasPosting, err = hasStateChangePostingForHash(db, hash)
			if err != nil {
				directoryIt.Release()
				return result, err
			}
		}
		if !hasPosting {
			if err := batch.Delete(key); err != nil {
				directoryIt.Release()
				return result, err
			}
			result.DirectoryRowsDeleted++
		}
		if result.DirectoryRowsScanned%stateChangePostingPruneProgressRows == 0 {
			report("directory")
		}
		if batch.ValueSize() >= ethdb.IdealBatchSize {
			if err := batch.Write(); err != nil {
				directoryIt.Release()
				return result, err
			}
			batch.Reset()
		}
	}
	directoryErr := directoryIt.Error()
	directoryIt.Release()
	if directoryErr != nil {
		return result, directoryErr
	}
	if err := batch.Write(); err != nil {
		return result, err
	}
	report("directory-complete")
	return result, nil
}

// CollectStateChangePostingHashesForBlocks gathers the deduplicated posting
// key hashes touched by physical StateDomainChange rows in blockNums.
func CollectStateChangePostingHashesForBlocks(db ethdb.Iteratee, blockNums []uint64) ([][sha256.Size]byte, error) {
	if db == nil {
		return nil, errors.New("rawdb: nil database for collecting state change posting hashes")
	}
	if len(blockNums) == 0 {
		return nil, nil
	}
	var deduper stateChangePostingDeduper
	deduper.Reset()
	latestKeyScratch := make([]byte, 0, 128)
	hashes := make([][sha256.Size]byte, 0, len(blockNums)*4)
	for _, blockNum := range blockNums {
		if err := iteratePhysicalStateDomainChangesBorrowed(db, blockNum, func(change *StateDomainChange) (bool, error) {
			var err error
			latestKeyScratch, err = appendStateDomainChangeLatestKey(latestKeyScratch[:0], change)
			if err != nil {
				return false, err
			}
			hash := stateChangePostingHash(latestKeyScratch)
			if deduper.Seen(hash) {
				return true, nil
			}
			hashes = append(hashes, hash)
			return true, nil
		}); err != nil {
			return nil, err
		}
	}
	return hashes, nil
}

// TruncateStateChangePostingsAbove removes orphaned block heights strictly
// greater than keepThrough from both v4 and legacy v3 posting frames for the
// given key hashes. Frames starting above keepThrough are deleted; frames
// starting at or below keepThrough whose last block exceeds keepThrough are
// re-encoded in-place with only their blocks <= keepThrough.
func TruncateStateChangePostingsAbove(db ethdb.KeyValueStore, keepThrough uint64, maxOrphanBlock uint64, hashes [][sha256.Size]byte) error {
	if db == nil {
		return errors.New("rawdb: nil database for state change posting truncation")
	}
	if len(hashes) == 0 || maxOrphanBlock <= keepThrough {
		return nil
	}
	startEpoch := StateChangePostingEpoch(keepThrough)
	endEpoch := StateChangePostingEpoch(maxOrphanBlock)

	var v4Epochs []uint64
	if endEpoch-startEpoch <= stateChangePostingV4DirectEpochWindow {
		v4Epochs = make([]uint64, 0, endEpoch-startEpoch+1)
		for epoch := startEpoch; ; epoch++ {
			v4Epochs = append(v4Epochs, epoch)
			if epoch == endEpoch {
				break
			}
		}
	} else {
		nextEpoch := startEpoch
		for nextEpoch <= endEpoch {
			var start [8]byte
			binary.BigEndian.PutUint64(start[:], nextEpoch)
			probe := db.NewIterator(stateChangePostingV4Prefix, start[:])
			hasNext := probe.Next()
			if !hasNext {
				err := probe.Error()
				probe.Release()
				if err != nil {
					return err
				}
				break
			}
			key := bytes.Clone(probe.Key())
			probeErr := probe.Error()
			probe.Release()
			if probeErr != nil {
				return probeErr
			}
			isV4, foundEpoch, _, _, valid := parseStateChangePostingKey(key)
			if !valid || !isV4 {
				return fmt.Errorf("rawdb: malformed v4 state change posting key length %d", len(key))
			}
			if foundEpoch > endEpoch {
				break
			}
			v4Epochs = append(v4Epochs, foundEpoch)
			if foundEpoch >= stateChangePostingMaxEpoch || foundEpoch == endEpoch {
				break
			}
			nextEpoch = foundEpoch + 1
		}
	}

	batch := db.NewBatch()
	defer batch.Close()
	pendingOps := 0
	flushBatch := func(force bool) error {
		if pendingOps == 0 {
			return nil
		}
		if !force && batch.ValueSize() < ethdb.IdealBatchSize && pendingOps < resetScanBatch {
			return nil
		}
		if err := batch.Write(); err != nil {
			return err
		}
		batch.Reset()
		pendingOps = 0
		return nil
	}

	var scratch [StateChangePostingFrameRows]uint64
	truncatePrefix := func(hash [sha256.Size]byte, prefix []byte, isV4 bool, expectedEpoch uint64) error {
		it := db.NewIterator(prefix, nil)
		defer it.Release()
		for it.Next() {
			key := it.Key()
			if len(key) != len(prefix)+8 || !bytes.HasPrefix(key, prefix) {
				continue
			}
			firstBlock := binary.BigEndian.Uint64(key[len(prefix):])
			if isV4 && StateChangePostingEpoch(firstBlock) != expectedEpoch {
				return fmt.Errorf("rawdb: v4 posting key firstBlock %d mismatches epoch %d", firstBlock, expectedEpoch)
			}
			if firstBlock > keepThrough {
				if err := batch.Delete(bytes.Clone(key)); err != nil {
					return err
				}
				pendingOps++
				continue
			}
			val := it.Value()
			lastBlock, _, err := stateChangePostingLastBlock(firstBlock, val)
			if err != nil {
				return err
			}
			if isV4 && StateChangePostingEpoch(lastBlock) != expectedEpoch {
				return fmt.Errorf("rawdb: v4 posting block %d crosses epoch %d", lastBlock, expectedEpoch)
			}
			if lastBlock <= keepThrough {
				continue
			}
			blocks, err := decodeStateChangePostingInto(firstBlock, val, scratch[:0])
			if err != nil {
				return err
			}
			keptCount := 0
			for keptCount < len(blocks) && blocks[keptCount] <= keepThrough {
				keptCount++
			}
			if keptCount == 0 {
				if err := batch.Delete(bytes.Clone(key)); err != nil {
					return err
				}
				pendingOps++
				continue
			}
			encoded, err := encodeStateChangePosting(blocks[:keptCount])
			if err != nil {
				return err
			}
			ObserveStateChangePostingWrite(hash)
			if err := batch.Put(bytes.Clone(key), encoded); err != nil {
				return err
			}
			ObserveStateChangePostingWrite(hash)
			pendingOps++
		}
		return it.Error()
	}

	seen := make(map[[sha256.Size]byte]struct{}, len(hashes))
	for _, hash := range hashes {
		if _, dup := seen[hash]; dup {
			continue
		}
		seen[hash] = struct{}{}
		for _, epoch := range v4Epochs {
			if err := truncatePrefix(hash, stateChangePostingV4EpochHashPrefix(epoch, hash), true, epoch); err != nil {
				return err
			}
		}
		if err := truncatePrefix(hash, stateChangePostingHashPrefix(hash), false, 0); err != nil {
			return err
		}
		if err := flushBatch(false); err != nil {
			return err
		}
	}
	return flushBatch(true)
}
