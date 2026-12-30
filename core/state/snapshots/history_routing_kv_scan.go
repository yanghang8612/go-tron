package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	historyRoutingHashCopyBufferSize = 1 << 20
	routingKVWindowSize              = 128 << 10
	routingKVWindowCount             = 4
	routingKVDirBatchBlocks          = 256
	routingKVDirBulkMaxBytes         = 256 << 10
)

var historyRoutingHashCopyBufferPool = sync.Pool{
	New: func() any {
		return new([historyRoutingHashCopyBufferSize]byte)
	},
}

func copyHistoryRoutingPooled(dst io.Writer, src io.Reader) (int64, error) {
	buf := historyRoutingHashCopyBufferPool.Get().(*[historyRoutingHashCopyBufferSize]byte)
	defer historyRoutingHashCopyBufferPool.Put(buf)
	return io.CopyBuffer(dst, src, buf[:])
}

// historyRoutingKeyRange defines a half-open lexicographical key interval
// [Start, End). An empty Start is unbounded below; an empty End is unbounded
// above.
type historyRoutingKeyRange struct {
	Start []byte
	End   []byte
}

// historyRoutingKVScanStats records dictionary block visit counts for tests
// and diagnostics.
type historyRoutingKVScanStats struct {
	TotalBlocks   uint64
	DecodedBlocks uint64
	SkippedBlocks uint64
}

var (
	// accountHistoryRoutingKeyRanges covers every key accepted by
	// accountRoutingKey:
	//   - 0x01 (StateFlatDomainAccountLatest): 21 bytes
	//   - 0x03 (StateFlatDomainKVGeneration):  21 bytes
	// Because dictionary keys are strictly sorted lexicographically, visiting
	// only [0x01, 0x02) and [0x03, 0x04) skips 100% of pure 0x02 (KVLatest /
	// ContractStorage) blocks and any non-flat legacy blocks while preserving
	// zero false negatives across all V6-V12 accessor versions.
	accountHistoryRoutingKeyRanges = []historyRoutingKeyRange{
		{
			Start: []byte{byte(rawdb.StateFlatDomainAccountLatest)},
			End:   []byte{byte(rawdb.StateFlatDomainAccountLatest) + 1},
		},
		{
			Start: []byte{byte(rawdb.StateFlatDomainKVGeneration)},
			End:   []byte{byte(rawdb.StateFlatDomainKVGeneration) + 1},
		},
	}

	// storageHistoryRoutingKeyRanges covers every key accepted by
	// storageRoutingKey / contractStorageHistoryRoutingKey:
	//   - 0x02 (StateFlatDomainKVLatest): >=31 bytes, domain == ContractStorage
	// Visiting [0x02, 0x03) skips pure 0x01 (AccountLatest), 0x03
	// (KVGeneration), and any non-0x02 legacy blocks with zero false negatives.
	storageHistoryRoutingKeyRanges = []historyRoutingKeyRange{
		{
			Start: []byte{byte(rawdb.StateFlatDomainKVLatest)},
			End:   []byte{byte(rawdb.StateFlatDomainKVLatest) + 1},
		},
	}
)

type routingKVWindow struct {
	start int64
	end   int64
	tick  uint64
	valid bool
	data  [routingKVWindowSize]byte
}

// routingKVWindowReader is a request-private 4-window LRU sliding-window
// ReaderAt (512 KiB total, pooled) used during authenticated routing scans so
// contiguous block-directory, key-block, owner-directory, and owner-page reads
// coalesce into 128 KiB pread(2) calls without evicting each other.
type routingKVWindowReader struct {
	source  io.ReaderAt
	size    int64
	tick    uint64
	windows [routingKVWindowCount]routingKVWindow
}

var routingKVWindowReaderPool = sync.Pool{
	New: func() any {
		return new(routingKVWindowReader)
	},
}

func acquireRoutingKVWindowReader(source io.ReaderAt, size uint64) *routingKVWindowReader {
	r := routingKVWindowReaderPool.Get().(*routingKVWindowReader)
	r.source = source
	r.size = int64(size)
	r.tick = 0
	for i := range r.windows {
		r.windows[i].valid = false
		r.windows[i].tick = 0
	}
	return r
}

func releaseRoutingKVWindowReader(reader **routingKVWindowReader) {
	if reader == nil || *reader == nil {
		return
	}
	r := *reader
	*reader = nil
	r.source = nil
	r.size = 0
	r.tick = 0
	for i := range r.windows {
		r.windows[i].valid = false
		r.windows[i].tick = 0
	}
	routingKVWindowReaderPool.Put(r)
}

func (r *routingKVWindowReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, errors.New("snapshots: negative routing kv scan read offset")
	}
	if len(p) == 0 {
		return 0, nil
	}
	if r == nil || r.source == nil || off >= r.size {
		return 0, io.EOF
	}
	if len(p) > routingKVWindowSize {
		return r.source.ReadAt(p, off)
	}
	written := 0
	for written < len(p) && off < r.size {
		w := r.windowContaining(off)
		if w == nil {
			var err error
			w, err = r.fillWindow(off)
			if err != nil {
				return written, err
			}
		}
		start := off - w.start
		available := w.end - off
		need := int64(len(p) - written)
		if available > need {
			available = need
		}
		copy(p[written:written+int(available)], w.data[start:start+available])
		written += int(available)
		off += available
	}
	if written < len(p) {
		return written, io.EOF
	}
	return written, nil
}

func (r *routingKVWindowReader) windowContaining(off int64) *routingKVWindow {
	for i := range r.windows {
		w := &r.windows[i]
		if w.valid && off >= w.start && off < w.end {
			r.tick++
			w.tick = r.tick
			return w
		}
	}
	return nil
}

func (r *routingKVWindowReader) fillWindow(off int64) (*routingKVWindow, error) {
	victim := 0
	for i := range r.windows {
		if !r.windows[i].valid {
			victim = i
			break
		}
		if r.windows[i].tick < r.windows[victim].tick {
			victim = i
		}
	}
	w := &r.windows[victim]
	start := (off / routingKVWindowSize) * routingKVWindowSize
	length := r.size - start
	if length > routingKVWindowSize {
		length = routingKVWindowSize
	}
	n, err := r.source.ReadAt(w.data[:length], start)
	if int64(n) != length {
		if err == nil {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	r.tick++
	w.start = start
	w.end = start + length
	w.tick = r.tick
	w.valid = true
	return w, nil
}

func normalizeHistoryRoutingKeyRanges(ranges []historyRoutingKeyRange) []historyRoutingKeyRange {
	if len(ranges) == 0 {
		return nil
	}
	valid := make([]historyRoutingKeyRange, 0, len(ranges))
	for _, r := range ranges {
		if len(r.End) > 0 && bytes.Compare(r.Start, r.End) >= 0 {
			continue
		}
		valid = append(valid, r)
	}
	if len(valid) <= 1 {
		return valid
	}
	sort.Slice(valid, func(i, j int) bool {
		return bytes.Compare(valid[i].Start, valid[j].Start) < 0
	})
	merged := valid[:1]
	for _, cur := range valid[1:] {
		prev := &merged[len(merged)-1]
		if len(prev.End) == 0 {
			break
		}
		if bytes.Compare(cur.Start, prev.End) <= 0 {
			if len(cur.End) == 0 || bytes.Compare(cur.End, prev.End) > 0 {
				prev.End = cur.End
			}
			continue
		}
		merged = append(merged, cur)
	}
	return merged
}

// findHistoryRoutingBlockBounds returns the half-open dictionary block index
// interval [first, lastExcl) that can overlap [rng.Start, rng.End).
//
// Because dictionary keys are strictly ascending across blocks and directory
// entry i stores the exact uncompressed firstKey F[i] of block i:
//   - Every key in block i is >= F[i], and if i+1 < blockCount, < F[i+1].
//   - Any block i with F[i+1] <= Start has all keys < Start (skipped).
//   - Any block i with F[i] >= End has all keys >= End (skipped).
func findHistoryRoutingBlockBounds(search *historyAccessorKeySearch, blockCount uint64, rng historyRoutingKeyRange) (first, lastExcl uint64, err error) {
	if blockCount == 0 {
		return 0, 0, nil
	}
	if len(rng.Start) > 0 {
		_, idx, found, err := search.find(rng.Start)
		if err != nil {
			return 0, 0, err
		}
		if found {
			first = idx
		}
	}
	lastExcl = blockCount
	if len(rng.End) > 0 {
		blk, idx, found, err := search.find(rng.End)
		if err != nil {
			return 0, 0, err
		}
		if !found {
			lastExcl = 0
		} else if bytes.Equal(blk.firstKey, rng.End) {
			lastExcl = idx
		} else {
			lastExcl = idx + 1
		}
	}
	if lastExcl <= first {
		return first, first, nil
	}
	return first, lastExcl, nil
}

// readHistoryAccessorBlockDirectoryChunk bulk-reads a contiguous slice of block
// directory entries starting at pos (up to chunkEnd), verifying every offset,
// CRC32, key count, and ascending firstKey order.
func readHistoryAccessorBlockDirectoryChunk(
	r io.ReaderAt,
	h stateDomainChangeBinaryAccessorV6Header,
	pos, chunkEnd uint64,
	offsetsBuf *[(routingKVDirBatchBlocks + 1) * 8]byte,
	offs *[routingKVDirBatchBlocks + 1]uint64,
	dirRaw *[]byte,
	blocksOut []stateDomainChangeBinaryAccessorV6Block,
) ([]stateDomainChangeBinaryAccessorV6Block, uint64, error) {
	count := chunkEnd - pos
	if count == 0 || count > routingKVDirBatchBlocks {
		return nil, pos, errors.New("snapshots: invalid routing block directory chunk size")
	}
	dirStart := h.headerSize
	entriesStart := dirStart + h.blockCount*8
	dirEnd := dirStart + h.blockDirLen - h.sparseLen

	needOffsets := count
	if chunkEnd < h.blockCount {
		needOffsets++
	}
	if _, err := r.ReadAt(offsetsBuf[:needOffsets*8], int64(dirStart+pos*8)); err != nil {
		return nil, pos, err
	}
	for i := uint64(0); i < needOffsets; i++ {
		offs[i] = binary.BigEndian.Uint64(offsetsBuf[i*8:])
	}
	if chunkEnd == h.blockCount {
		offs[count] = dirEnd
	}
	for i := uint64(0); i < count; i++ {
		off, next := offs[i], offs[i+1]
		if off < entriesStart || off >= next || next > dirEnd ||
			next-off < 2+stateDomainChangeBinaryAccessorV6BlockTail ||
			next-off > 2+math.MaxUint16+stateDomainChangeBinaryAccessorV6BlockTail ||
			(pos+i == 0 && off != entriesStart) {
			return nil, pos, errors.New("snapshots: invalid V6 accessor block directory offset")
		}
	}
	effectiveCount := count
	for effectiveCount > 1 && offs[effectiveCount]-offs[0] > routingKVDirBulkMaxBytes {
		effectiveCount--
	}
	baseOff := offs[0]
	span := offs[effectiveCount] - baseOff
	if uint64(cap(*dirRaw)) < span {
		*dirRaw = make([]byte, span)
	} else {
		*dirRaw = (*dirRaw)[:span]
	}
	raw := *dirRaw
	if _, err := r.ReadAt(raw, int64(baseOff)); err != nil {
		return nil, pos, err
	}
	maxKeys := h.effectiveBlockKeys()
	blocks := blocksOut[:0]
	for i := uint64(0); i < effectiveCount; i++ {
		blk, err := decodeHistoryAccessorDirectoryEntryWithMaxKeys(raw[offs[i]-baseOff:offs[i+1]-baseOff], maxKeys)
		if err != nil {
			return nil, pos, err
		}
		if isHistoryKeyClusteredAccessor(h.version) {
			base := (pos + i) * uint64(maxKeys)
			if base >= h.keyCount || uint64(blk.keyCount) != min(uint64(maxKeys), h.keyCount-base) {
				return nil, pos, errors.New("snapshots: inconsistent V13 directory chunk block key count")
			}
		}
		if i > 0 && bytes.Compare(blocks[i-1].firstKey, blk.firstKey) >= 0 {
			return nil, pos, errors.New("snapshots: V6 accessor block keys not sorted")
		}
		blocks = append(blocks, blk)
	}
	return blocks, pos + effectiveCount, nil
}

// iterateHistoryRoutingSourceKeysForRanges authenticates the exact open .kv
// accessor (full SHA-256 against manifest checksum) and its .seg dictionary
// commitment via withAuthenticatedHistoryRoutingDictionary, then visits ONLY
// dictionary blocks overlapping the requested half-open key ranges.
func iterateHistoryRoutingSourceKeysForRanges(
	ctx context.Context,
	dir string,
	source accountRoutingHistorySource,
	ranges []historyRoutingKeyRange,
	fn func([]byte) error,
) error {
	return iterateHistoryRoutingSourceKeysForRangesWithStats(ctx, dir, source.history, source.accessor, ranges, nil, fn)
}

func iterateHistoryRoutingSourceKeysForRangesWithStats(
	ctx context.Context,
	dir string,
	history, accessor SegmentRef,
	ranges []historyRoutingKeyRange,
	stats *historyRoutingKVScanStats,
	fn func([]byte) error,
) error {
	return withAuthenticatedHistoryRoutingDictionary(ctx, dir, history, accessor, func(r io.ReaderAt, size uint64, h stateDomainChangeBinaryAccessorV6Header) error {
		return iterateHistoryRoutingDictionaryKeysForRanges(ctx, r, size, h, ranges, stats, fn)
	})
}

// iterateHistoryRoutingDictionaryKeysForRanges visits matching dictionary keys
// in order. Each key borrows the scan's reusable keyArena until fn returns.
// Copy keys that need to outlive the callback.
func iterateHistoryRoutingDictionaryKeysForRanges(
	ctx context.Context,
	r io.ReaderAt,
	size uint64,
	h stateDomainChangeBinaryAccessorV6Header,
	ranges []historyRoutingKeyRange,
	stats *historyRoutingKVScanStats,
	fn func([]byte) error,
) error {
	if stats != nil {
		*stats = historyRoutingKVScanStats{TotalBlocks: h.blockCount}
	}
	normalized := normalizeHistoryRoutingKeyRanges(ranges)
	if len(normalized) == 0 || h.blockCount == 0 {
		if stats != nil {
			stats.SkippedBlocks = h.blockCount
		}
		return contextError(ctx)
	}

	win := acquireRoutingKVWindowReader(r, size)
	defer releaseRoutingKVWindowReader(&win)

	search := historyAccessorKeySearch{r: win, h: h}
	var (
		offsetsBuf     [(routingKVDirBatchBlocks + 1) * 8]byte
		offs           [routingKVDirBatchBlocks + 1]uint64
		dirRaw         []byte
		blocksBuf      [routingKVDirBatchBlocks]stateDomainChangeBinaryAccessorV6Block
		prevBatchKey   []byte
		prevBatchIdx   uint64
		havePrevBatch  bool
		cachedBlockIdx uint64
		cachedRecords  []stateDomainChangeBinaryAccessorV6Record
		haveCached     bool
		decodedBlocks  uint64
		v13Scratch     v13BlockDecodeScratch
	)
	defer v13Scratch.reset()

	emitBlockRecords := func(records []stateDomainChangeBinaryAccessorV6Record, rng historyRoutingKeyRange) error {
		for _, rec := range records {
			if len(rng.Start) > 0 && bytes.Compare(rec.key, rng.Start) < 0 {
				continue
			}
			if len(rng.End) > 0 && bytes.Compare(rec.key, rng.End) >= 0 {
				break
			}
			if err := fn(rec.key); err != nil {
				return err
			}
		}
		return nil
	}

	for _, rng := range normalized {
		if err := contextError(ctx); err != nil {
			return err
		}
		first, lastExcl, err := findHistoryRoutingBlockBounds(&search, h.blockCount, rng)
		if err != nil {
			return err
		}
		if first >= lastExcl {
			continue
		}
		for pos := first; pos < lastExcl; {
			if err := contextError(ctx); err != nil {
				return err
			}
			if haveCached && cachedBlockIdx == pos {
				if err := emitBlockRecords(cachedRecords, rng); err != nil {
					return err
				}
				pos++
				continue
			}
			chunkEnd := min(pos+routingKVDirBatchBlocks, lastExcl)
			blocks, actualEnd, err := readHistoryAccessorBlockDirectoryChunk(
				win, h, pos, chunkEnd, &offsetsBuf, &offs, &dirRaw, blocksBuf[:0],
			)
			if err != nil {
				return err
			}
			if havePrevBatch && pos == prevBatchIdx+1 && bytes.Compare(prevBatchKey, blocks[0].firstKey) >= 0 {
				return errors.New("snapshots: V6 accessor block keys not sorted")
			}
			prevBatchKey = append(prevBatchKey[:0], blocks[len(blocks)-1].firstKey...)
			prevBatchIdx = actualEnd - 1
			havePrevBatch = true

			for i, blk := range blocks {
				if err := contextError(ctx); err != nil {
					return err
				}
				blockIdx := pos + uint64(i)
				haveCached = false
				cachedRecords = nil
				records, err := stateDomainChangeBinaryAccessorV6ReadBlockInto(
					win, size, h, blk, uint32(blockIdx*uint64(h.effectiveBlockKeys())), &v13Scratch,
				)
				if err != nil {
					return err
				}
				decodedBlocks++
				cachedBlockIdx, cachedRecords, haveCached = blockIdx, records, true
				if err := emitBlockRecords(records, rng); err != nil {
					return err
				}
			}
			pos = actualEnd
		}
	}
	if stats != nil {
		stats.DecodedBlocks = decodedBlocks
		if h.blockCount >= decodedBlocks {
			stats.SkippedBlocks = h.blockCount - decodedBlocks
		}
	}
	return contextError(ctx)
}
