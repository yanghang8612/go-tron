package archivejournal

import (
	"bytes"
	"cmp"
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	rowFlagPrevExists uint16 = 1 << 0

	// stateRowLocBytes is the approximate per-row memory charge of stateRowLoc
	// plus index slice/map bucket overhead.
	activeRowChargeBytes = 88

	// DefaultMaxSealedIndexBytes caps lazy sealed-extent index builds so a huge
	// 4M-record bulk-sync extent never balloons RPC heap; extents exceeding this
	// budget fall back cleanly to block-bounded sequential frame scan.
	DefaultMaxSealedIndexBytes = 128 << 20

	// DefaultMaxTotalSealedIndexBytes bounds aggregate retained sealedStateIndex
	// memory across ALL uncoldified sealed extents in stateStream.
	DefaultMaxTotalSealedIndexBytes = 256 << 20

	// maxTotalFrameCacheExtents bounds how many sealed/active extents may
	// simultaneously retain a 2 MiB validatedStateFrameCache (32 * 2 MiB = 64 MiB).
	maxTotalFrameCacheExtents = 32

	// maxCachedStateFrameBytes bounds the maximum individual frame size stored
	// in an extent's validated-frame LRU cache. Frames larger than this (e.g.,
	// multi-MB drax-0 blocks) are verified & extracted via bounded 64 KiB
	// streaming chunks without retaining multi-MB buffers in cache.
	maxCachedStateFrameBytes      = 1 << 20
	maxValidatedFrameCacheBytes   = 2 << 20
	maxValidatedFrameCacheEntries = 32
	maxInlineScanFrameBytes       = 4 << 20
)

type validatedFrameEntry struct {
	frameOff uint64
	frame    []byte
}

// validatedStateFrameCache caches CRC32C-verified immutable state block frame
// bytes per extent so indexed RPC reads serve LogicalKey and Prev strictly from
// authenticated frame buffers without repeated full-frame re-reads.
type validatedStateFrameCache struct {
	mu       sync.Mutex
	curBytes int
	lru      *list.List
	byOff    map[uint64]*list.Element
}

func (c *validatedStateFrameCache) get(frameOff uint64) ([]byte, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byOff == nil {
		return nil, false
	}
	elem, ok := c.byOff[frameOff]
	if !ok {
		return nil, false
	}
	c.lru.MoveToFront(elem)
	return elem.Value.(*validatedFrameEntry).frame, true
}

func (c *validatedStateFrameCache) put(frameOff uint64, frame []byte) {
	if c == nil || len(frame) == 0 || len(frame) > maxCachedStateFrameBytes {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byOff == nil {
		c.lru = list.New()
		c.byOff = make(map[uint64]*list.Element, 8)
	}
	if elem, exists := c.byOff[frameOff]; exists {
		c.lru.MoveToFront(elem)
		return
	}
	entry := &validatedFrameEntry{frameOff: frameOff, frame: frame}
	elem := c.lru.PushFront(entry)
	c.byOff[frameOff] = elem
	c.curBytes += len(frame)
	for (c.curBytes > maxValidatedFrameCacheBytes || c.lru.Len() > maxValidatedFrameCacheEntries) && c.lru.Len() > 1 {
		tail := c.lru.Back()
		if tail == nil {
			break
		}
		ev := tail.Value.(*validatedFrameEntry)
		c.lru.Remove(tail)
		delete(c.byOff, ev.frameOff)
		c.curBytes -= len(ev.frame)
	}
}

func (c *validatedStateFrameCache) clear() {
	if c == nil {
		return
	}
	c.mu.Lock()
	c.lru = nil
	c.byOff = nil
	c.curBytes = 0
	c.mu.Unlock()
}

type sealedIndexLRUEntry struct {
	ext   *stateExtent
	bytes int64
}

// sealedIndexLRU enforces stream-wide global memory caps on retained
// sealedStateIndex structures and per-extent validatedStateFrameCache instances
// across all extents in a stateStream so multi-epoch coldification backlog can
// never accumulate unbounded RPC cache memory.
type sealedIndexLRU struct {
	mu          sync.Mutex
	maxBytes    int64
	curBytes    int64
	lru         *list.List // *sealedIndexLRUEntry (front = MRU, back = LRU)
	byExt       map[*stateExtent]*list.Element
	frameLRU    *list.List // *stateExtent (front = MRU, back = LRU)
	frameByExt  map[*stateExtent]*list.Element
	maxFrameExt int
}

func newSealedIndexLRU(maxBytes int64) *sealedIndexLRU {
	return &sealedIndexLRU{
		maxBytes:    maxBytes,
		lru:         list.New(),
		byExt:       make(map[*stateExtent]*list.Element),
		frameLRU:    list.New(),
		frameByExt:  make(map[*stateExtent]*list.Element),
		maxFrameExt: maxTotalFrameCacheExtents,
	}
}

func (c *sealedIndexLRU) register(ext *stateExtent, idx *sealedStateIndex) bool {
	if ext == nil || idx == nil {
		return false
	}
	if c == nil {
		ext.sealedIdxPtr.Store(idx)
		return true
	}
	sz := idx.approxBytes()
	if c.maxBytes <= 0 || sz > c.maxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if elem, ok := c.byExt[ext]; ok {
		prev := elem.Value.(*sealedIndexLRUEntry)
		c.curBytes -= prev.bytes
		prev.bytes = sz
		c.curBytes += sz
		c.lru.MoveToFront(elem)
	} else {
		elem := c.lru.PushFront(&sealedIndexLRUEntry{ext: ext, bytes: sz})
		c.byExt[ext] = elem
		c.curBytes += sz
	}
	ext.sealedIdxPtr.Store(idx)
	for c.curBytes > c.maxBytes && c.lru.Len() > 1 {
		tail := c.lru.Back()
		if tail == nil {
			break
		}
		ev := tail.Value.(*sealedIndexLRUEntry)
		if ev.ext == ext {
			break
		}
		c.lru.Remove(tail)
		delete(c.byExt, ev.ext)
		c.curBytes -= ev.bytes
		ev.ext.sealedIdxPtr.Store(nil)
	}
	return true
}

func (c *sealedIndexLRU) touch(ext *stateExtent) {
	if c == nil || ext == nil {
		return
	}
	c.mu.Lock()
	if elem, ok := c.byExt[ext]; ok {
		c.lru.MoveToFront(elem)
	}
	c.mu.Unlock()
}

func (c *sealedIndexLRU) touchFrameCache(ext *stateExtent) {
	if c == nil || ext == nil || c.maxFrameExt <= 0 {
		return
	}
	c.mu.Lock()
	var evicted []*stateExtent
	if elem, ok := c.frameByExt[ext]; ok {
		c.frameLRU.MoveToFront(elem)
	} else {
		elem := c.frameLRU.PushFront(ext)
		c.frameByExt[ext] = elem
		for c.frameLRU.Len() > c.maxFrameExt {
			tail := c.frameLRU.Back()
			if tail == nil {
				break
			}
			victim := tail.Value.(*stateExtent)
			if victim == ext {
				break
			}
			c.frameLRU.Remove(tail)
			delete(c.frameByExt, victim)
			evicted = append(evicted, victim)
		}
	}
	c.mu.Unlock()
	for _, v := range evicted {
		v.frameCache.clear()
	}
}

func (c *sealedIndexLRU) remove(ext *stateExtent) {
	if c == nil || ext == nil {
		return
	}
	c.mu.Lock()
	if elem, ok := c.byExt[ext]; ok {
		ev := elem.Value.(*sealedIndexLRUEntry)
		c.lru.Remove(elem)
		delete(c.byExt, ext)
		c.curBytes -= ev.bytes
		if c.curBytes < 0 {
			c.curBytes = 0
		}
	}
	if fe, ok := c.frameByExt[ext]; ok {
		c.frameLRU.Remove(fe)
		delete(c.frameByExt, ext)
	}
	c.mu.Unlock()
	ext.sealedIdxPtr.Store(nil)
	ext.frameCache.clear()
}

func (c *sealedIndexLRU) currentBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	b := c.curBytes
	c.mu.Unlock()
	return b
}

// stateRowLoc is a 56-byte pointer-free locator for one StateDomainChange row
// inside a journal extent file.
type stateRowLoc struct {
	keyHash  uint64
	blockNum uint64
	txNum    uint64
	seq      uint64
	keyOff   uint64
	prevOff  uint64
	prevLen  uint32
	keyLen   uint16
	flags    uint16
}

func (l stateRowLoc) prevExists() bool { return l.flags&rowFlagPrevExists != 0 }

func compareStateRowLocOrder(a, b stateRowLoc) int {
	if c := cmp.Compare(a.txNum, b.txNum); c != 0 {
		return c
	}
	if c := cmp.Compare(a.blockNum, b.blockNum); c != 0 {
		return c
	}
	return cmp.Compare(a.seq, b.seq)
}

// activeStateIndex is the bounded in-memory key/owner -> fileOffset index for
// the single active (unsealed) state extent at live tip.
type activeStateIndex struct {
	mu          sync.RWMutex
	maxBytes    int64
	approxBytes int64
	overflowed  bool
	rows        []stateRowLoc
	byKeyHash   map[uint64][]uint32
	byOwner     map[common.AccountID][]uint32
}

func newActiveStateIndex(maxBytes int64) *activeStateIndex {
	if maxBytes <= 0 {
		return nil
	}
	return &activeStateIndex{
		maxBytes:  maxBytes,
		byKeyHash: make(map[uint64][]uint32, 1024),
		byOwner:   make(map[common.AccountID][]uint32, 256),
	}
}

func (idx *activeStateIndex) isOverflowed() bool {
	if idx == nil {
		return true
	}
	idx.mu.RLock()
	ov := idx.overflowed
	idx.mu.RUnlock()
	return ov
}

// IndexFrame parses a published GTSF block frame (verifying HeaderCRC32C and
// PayloadCRC32C) and records every row's file offset in the active index. If
// the byte budget would be exceeded, the index marks itself overflowed and
// releases its maps so RAM remains strictly bounded. Returns true if the index
// overflowed (hinting the stream to micro-seal).
func (idx *activeStateIndex) IndexFrame(frameOff uint64, frame []byte) (overflowed bool, err error) {
	if idx == nil {
		return false, nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.overflowed {
		return true, nil
	}
	hdr, err := DecodeStateFrameHeader(frame)
	if err != nil {
		return false, err
	}
	if hdr.RowCount == 0 {
		return false, nil
	}
	needBytes := int64(hdr.RowCount) * activeRowChargeBytes
	if idx.approxBytes+needBytes > idx.maxBytes {
		idx.markOverflowedLocked()
		return true, nil
	}
	_, err = IterateStateFrameRows(frameOff, frame, true, func(h StateFrameHeader, row DecodedStateRow) (bool, error) {
		owner, ok := LogicalKeyOwner(row.LogicalKey)
		if !ok {
			return false, errors.New("archivejournal: invalid logical key in active index")
		}
		var flags uint16
		if row.PrevExists {
			flags |= rowFlagPrevExists
		}
		kh := HashLogicalKey(row.LogicalKey)
		rowIdx := uint32(len(idx.rows))
		idx.rows = append(idx.rows, stateRowLoc{
			keyHash:  kh,
			blockNum: h.BlockNum,
			txNum:    row.TxNum,
			seq:      row.Seq,
			keyOff:   row.KeyFileOffset,
			prevOff:  row.PrevFileOffset,
			prevLen:  row.PrevLen,
			keyLen:   uint16(len(row.LogicalKey)),
			flags:    flags,
		})
		idx.byKeyHash[kh] = append(idx.byKeyHash[kh], rowIdx)
		idx.byOwner[owner] = append(idx.byOwner[owner], rowIdx)
		idx.approxBytes += activeRowChargeBytes
		return true, nil
	})
	if err != nil {
		idx.markOverflowedLocked()
		return true, err
	}
	return false, nil
}

func (idx *activeStateIndex) markOverflowedLocked() {
	idx.overflowed = true
	idx.rows = nil
	idx.byKeyHash = nil
	idx.byOwner = nil
	idx.approxBytes = 0
}

// MarkOverflowed safely invalidates an active index (e.g., when SyncActive
// transitions false -> true mid-extent) so concurrent readers never observe an
// incomplete index and fall back cleanly to block-bounded frame scanning.
func (idx *activeStateIndex) MarkOverflowed() {
	if idx == nil {
		return
	}
	idx.mu.Lock()
	idx.markOverflowedLocked()
	idx.mu.Unlock()
}

// collectKeyCandidates copies all matching stateRowLocs for keyHash in
// [minBlock, maxBlock] and (targetTx, headTx] without doing disk I/O under lock.
// Returns (locs, usable). If usable is false, caller must fall back to frame scan.
func (idx *activeStateIndex) collectKeyCandidates(keyHash uint64, keyLen int, minBlock, maxBlock, targetTx, headTx uint64) ([]stateRowLoc, bool) {
	if idx == nil {
		return nil, false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.overflowed {
		return nil, false
	}
	list := idx.byKeyHash[keyHash]
	if len(list) == 0 {
		return nil, true
	}
	// Rows in list are strictly ascending by (txNum, blockNum, seq).
	start := sort.Search(len(list), func(i int) bool {
		return idx.rows[list[i]].txNum > targetTx
	})
	var out []stateRowLoc
	for i := start; i < len(list); i++ {
		loc := idx.rows[list[i]]
		if loc.txNum > headTx {
			break
		}
		if loc.blockNum < minBlock || loc.blockNum > maxBlock {
			continue
		}
		if int(loc.keyLen) != keyLen {
			continue
		}
		out = append(out, loc)
	}
	return out, true
}

func (idx *activeStateIndex) collectOwnerCandidates(owner common.AccountID, minBlock, maxBlock, targetTx, headTx uint64) ([]stateRowLoc, bool) {
	if idx == nil {
		return nil, false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.overflowed {
		return nil, false
	}
	list := idx.byOwner[owner]
	if len(list) == 0 {
		return nil, true
	}
	start := sort.Search(len(list), func(i int) bool {
		return idx.rows[list[i]].txNum > targetTx
	})
	var out []stateRowLoc
	for i := start; i < len(list); i++ {
		loc := idx.rows[list[i]]
		if loc.txNum > headTx {
			break
		}
		if loc.blockNum < minBlock || loc.blockNum > maxBlock {
			continue
		}
		out = append(out, loc)
	}
	return out, true
}

// ownerSpan locates an owner's contiguous chronological range inside
// sealedStateIndex.byOwner.
type ownerSpan struct {
	owner common.AccountID
	start uint32
	end   uint32
}

// sealedStateIndex is an immutable, pointer-free sorted offset index over a
// sealed state extent. It serves O(log N) point lookups via byKey (sorted by
// keyHash, txNum, blockNum, seq) and O(log U + log M) owner prefix/domain
// lookups via ownerSpans + byOwner (chronological per owner).
type sealedStateIndex struct {
	byKey      []stateRowLoc
	ownerSpans []ownerSpan
	byOwner    []uint32 // indices into byKey, ascending (txNum, blockNum, seq) per owner
}

const minSealedStateIndexChargeBytes = 64

func (s *sealedStateIndex) approxBytes() int64 {
	if s == nil {
		return 0
	}
	return minSealedStateIndexChargeBytes + int64(len(s.byKey))*56 + int64(len(s.ownerSpans))*28 + int64(len(s.byOwner))*4
}

// PromoteToSealed converts an intact activeStateIndex directly into an immutable
// sealedStateIndex without re-reading the extent file.
func (idx *activeStateIndex) PromoteToSealed() *sealedStateIndex {
	if idx == nil {
		return nil
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	if idx.overflowed {
		return nil
	}
	return buildSealedStateIndexFromRows(idx.rows, idx.byOwner)
}

func buildSealedStateIndexFromRows(rows []stateRowLoc, byOwnerMap map[common.AccountID][]uint32) *sealedStateIndex {
	if len(rows) == 0 {
		return &sealedStateIndex{}
	}
	n := len(rows)
	// Track each original row's new index inside sorted byKey so byOwner indices
	// stay valid without duplicating 56B stateRowLoc structs.
	order := make([]uint32, n)
	for i := range order {
		order[i] = uint32(i)
	}
	slices.SortFunc(order, func(i, j uint32) int {
		a, b := rows[i], rows[j]
		if c := cmp.Compare(a.keyHash, b.keyHash); c != 0 {
			return c
		}
		return compareStateRowLocOrder(a, b)
	})
	byKey := make([]stateRowLoc, n)
	oldToNew := make([]uint32, n)
	for newPos, oldPos := range order {
		byKey[newPos] = rows[oldPos]
		oldToNew[oldPos] = uint32(newPos)
	}

	owners := make([]common.AccountID, 0, len(byOwnerMap))
	for o := range byOwnerMap {
		owners = append(owners, o)
	}
	slices.SortFunc(owners, func(a, b common.AccountID) int {
		return bytes.Compare(a[:], b[:])
	})

	spans := make([]ownerSpan, len(owners))
	byOwner := make([]uint32, 0, n)
	for i, o := range owners {
		list := byOwnerMap[o]
		start := uint32(len(byOwner))
		for _, oldPos := range list {
			byOwner = append(byOwner, oldToNew[oldPos])
		}
		spans[i] = ownerSpan{owner: o, start: start, end: uint32(len(byOwner))}
	}
	return &sealedStateIndex{
		byKey:      byKey,
		ownerSpans: spans,
		byOwner:    byOwner,
	}
}

// buildSealedStateIndexFromExtent scans a sealed extent's blocks sequentially
// (verifying HeaderCRC32C and PayloadCRC32C for every block) to build its
// immutable sorted offset index lazily on first RPC read.
func buildSealedStateIndexFromExtent(file extentFile, blocks []BlockMeta, recordCount uint64, maxBytes int64) (*sealedStateIndex, bool, error) {
	if maxBytes <= 0 || int64(recordCount)*activeRowChargeBytes > maxBytes {
		return nil, false, nil
	}
	rows := make([]stateRowLoc, 0, recordCount)
	byOwner := make(map[common.AccountID][]uint32)
	var frameBuf []byte
	for _, bm := range blocks {
		if bm.RowCount == 0 {
			continue
		}
		if int(bm.FrameLen) <= maxInlineScanFrameBytes {
			if cap(frameBuf) < int(bm.FrameLen) {
				frameBuf = make([]byte, int(bm.FrameLen))
			} else {
				frameBuf = frameBuf[:int(bm.FrameLen)]
			}
			if _, err := file.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
				return nil, false, err
			}
			if _, err := IterateStateFrameRows(bm.FrameOff, frameBuf, true, func(h StateFrameHeader, row DecodedStateRow) (bool, error) {
				owner, ok := LogicalKeyOwner(row.LogicalKey)
				if !ok {
					return false, errors.New("archivejournal: invalid logical key in sealed extent")
				}
				var flags uint16
				if row.PrevExists {
					flags |= rowFlagPrevExists
				}
				rowIdx := uint32(len(rows))
				rows = append(rows, stateRowLoc{
					keyHash:  HashLogicalKey(row.LogicalKey),
					blockNum: h.BlockNum,
					txNum:    row.TxNum,
					seq:      row.Seq,
					keyOff:   row.KeyFileOffset,
					prevOff:  row.PrevFileOffset,
					prevLen:  row.PrevLen,
					keyLen:   uint16(len(row.LogicalKey)),
					flags:    flags,
				})
				byOwner[owner] = append(byOwner[owner], rowIdx)
				return true, nil
			}); err != nil {
				return nil, false, err
			}
			continue
		}
		// Large (>4 MiB) frame: stream via ScanStateExtentFrames to verify
		// PayloadCRC32C with bounded 64 KiB scratch instead of allocating a
		// multi-MB frameBuf.
		sr := io.NewSectionReader(file, int64(bm.FrameOff), int64(bm.FrameLen))
		if err := ScanStateExtentFrames(sr, bm.FrameOff, bm.FrameOff+uint64(bm.FrameLen), nil, func(h StateFrameHeader, txNum, seq uint64, logicalKey []byte, prevExists bool, prevFileOff uint64, prevLen uint32, _ io.Reader) error {
			owner, ok := LogicalKeyOwner(logicalKey)
			if !ok {
				return errors.New("archivejournal: invalid logical key in sealed extent")
			}
			var flags uint16
			if prevExists {
				flags |= rowFlagPrevExists
			}
			rowIdx := uint32(len(rows))
			rows = append(rows, stateRowLoc{
				keyHash:  HashLogicalKey(logicalKey),
				blockNum: h.BlockNum,
				txNum:    txNum,
				seq:      seq,
				keyOff:   prevFileOff - uint64(len(logicalKey)),
				prevOff:  prevFileOff,
				prevLen:  prevLen,
				keyLen:   uint16(len(logicalKey)),
				flags:    flags,
			})
			byOwner[owner] = append(byOwner[owner], rowIdx)
			return nil
		}); err != nil {
			return nil, false, err
		}
	}
	return buildSealedStateIndexFromRows(rows, byOwner), true, nil
}

func (s *sealedStateIndex) keyRange(keyHash uint64, targetTx uint64) (int, int) {
	if s == nil || len(s.byKey) == 0 {
		return 0, 0
	}
	lo := sort.Search(len(s.byKey), func(i int) bool {
		e := s.byKey[i]
		if e.keyHash != keyHash {
			return e.keyHash > keyHash
		}
		return e.txNum > targetTx
	})
	hi := lo
	for hi < len(s.byKey) && s.byKey[hi].keyHash == keyHash {
		hi++
	}
	return lo, hi
}

func (s *sealedStateIndex) ownerSlice(owner common.AccountID) []uint32 {
	if s == nil || len(s.ownerSpans) == 0 {
		return nil
	}
	i := sort.Search(len(s.ownerSpans), func(i int) bool {
		return bytes.Compare(s.ownerSpans[i].owner[:], owner[:]) >= 0
	})
	if i >= len(s.ownerSpans) || s.ownerSpans[i].owner != owner {
		return nil
	}
	sp := s.ownerSpans[i]
	return s.byOwner[sp.start:sp.end]
}

// getVerifiedFrame returns a CRC32C-verified full frame buffer from the extent's
// bounded LRU cache when bm.FrameLen <= maxCachedStateFrameBytes. Returns
// (nil, false, nil) when the frame exceeds maxCachedStateFrameBytes and must be
// stream-verified via VerifyStateFrameAndExtract.
func (e *stateExtent) getVerifiedFrame(bm BlockMeta) ([]byte, bool, error) {
	if bm.FrameLen > maxCachedStateFrameBytes {
		return nil, false, nil
	}
	if frame, ok := e.frameCache.get(bm.FrameOff); ok {
		return frame, true, nil
	}
	frame, _, err := VerifyAndReadStateFrame(e.file, bm)
	if err != nil {
		return nil, false, err
	}
	e.frameCache.put(bm.FrameOff, frame)
	if e.cacheTracker != nil {
		e.cacheTracker.touchFrameCache(e)
	}
	return frame, true, nil
}

// readRowFromLoc verifies frame payload CRC32C (either via the bounded
// validated-frame LRU cache for normal frames or single-pass 64 KiB streaming
// verification for multi-MB frames), validates wantKey when non-nil, and
// constructs *rawdb.StateDomainChange.
func readRowFromLoc(
	ext *stateExtent,
	blocks []BlockMeta,
	loc stateRowLoc,
	wantKey []byte,
) (*rawdb.StateDomainChange, bool, error) {
	if wantKey != nil && int(loc.keyLen) != len(wantKey) {
		return nil, false, nil
	}
	bm, ok := findBlockMeta(blocks, loc.blockNum)
	if !ok {
		return nil, false, fmt.Errorf("%w: block %d missing from extent block dir", ErrCorruptFrame, loc.blockNum)
	}

	var (
		kb   []byte
		prev []byte
	)
	if frame, cached, err := ext.getVerifiedFrame(bm); err != nil {
		return nil, false, err
	} else if cached {
		if loc.keyOff < bm.FrameOff+StateFrameHeaderSize || loc.keyOff+uint64(loc.keyLen) > bm.FrameOff+uint64(len(frame)) {
			return nil, false, fmt.Errorf("%w: key offset out of bounds in block %d", ErrCorruptFrame, loc.blockNum)
		}
		kStart := loc.keyOff - bm.FrameOff
		kb = frame[kStart : kStart+uint64(loc.keyLen)]
		if wantKey != nil && !bytes.Equal(kb, wantKey) {
			return nil, false, nil
		}
		if loc.prevExists() && loc.prevLen > 0 {
			if loc.prevOff < bm.FrameOff+StateFrameHeaderSize || loc.prevOff+uint64(loc.prevLen) > bm.FrameOff+uint64(len(frame)) {
				return nil, false, fmt.Errorf("%w: prev offset out of bounds in block %d", ErrCorruptFrame, loc.blockNum)
			}
			pStart := loc.prevOff - bm.FrameOff
			prev = append([]byte(nil), frame[pStart:pStart+uint64(loc.prevLen)]...)
		}
	} else {
		_, extractedKey, extractedPrev, err := VerifyStateFrameAndExtract(
			ext.file, bm,
			loc.keyOff, loc.keyLen,
			loc.prevExists() && loc.prevLen > 0, loc.prevOff, loc.prevLen,
		)
		if err != nil {
			return nil, false, err
		}
		kb = extractedKey
		if wantKey != nil && !bytes.Equal(kb, wantKey) {
			return nil, false, nil
		}
		prev = extractedPrev
	}

	flat, owner, gen, dom, key, err := DecodeLogicalKey(kb)
	if err != nil {
		return nil, false, err
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   loc.blockNum,
		BlockHash:  bm.BlockHash,
		TxNum:      loc.txNum,
		Seq:        loc.seq,
		FlatDomain: flat,
		Owner:      owner,
		Generation: gen,
		Domain:     dom,
		PrevExists: loc.prevExists(),
		Prev:       prev,
	}
	if len(key) > 0 {
		out.Key = append([]byte(nil), key...)
	}
	return out, true, nil
}

func findBlockMeta(blocks []BlockMeta, blockNum uint64) (BlockMeta, bool) {
	if len(blocks) == 0 {
		return BlockMeta{}, false
	}
	first := blocks[0].BlockNum
	if blockNum < first {
		return BlockMeta{}, false
	}
	idx := blockNum - first
	if idx < uint64(len(blocks)) && blocks[idx].BlockNum == blockNum {
		return blocks[idx], true
	}
	pos := sort.Search(len(blocks), func(i int) bool {
		return blocks[i].BlockNum >= blockNum
	})
	if pos < len(blocks) && blocks[pos].BlockNum == blockNum {
		return blocks[pos], true
	}
	return BlockMeta{}, false
}

// queryExtentFirstByKey resolves the earliest mutation for wantKey in
// [minBlock, maxBlock] and (targetTx, headTx] within one pinned extent.
func queryExtentFirstByKey(
	ctx context.Context,
	ext *pinnedStateExtent,
	minBlock, maxBlock, targetTx, headTx uint64,
	wantKey []byte,
	keyHash uint64,
) (*rawdb.StateDomainChange, error) {
	var found *rawdb.StateDomainChange
	err := queryExtentKeyRows(ctx, ext, minBlock, maxBlock, targetTx, headTx, wantKey, keyHash, func(ch *rawdb.StateDomainChange) (bool, error) {
		found = ch
		return false, nil
	})
	return found, err
}

type pendingStateKey struct {
	keyStr     string
	logicalKey []byte
	hash       uint64
}

// queryExtentFirstByKeys resolves earliest mutations across one pinned extent
// for all keys in remaining, populating out and returning the unresolved tail.
// Indexed extents use O(log N) per key with CRC-verified reads; unindexed
// extents scan each qualifying block frame AT MOST ONCE for all remaining keys.
func queryExtentFirstByKeys(
	ctx context.Context,
	ext *pinnedStateExtent,
	minBlock, maxBlock, targetTx, headTx uint64,
	remaining []pendingStateKey,
	out map[string]*rawdb.StateDomainChange,
) ([]pendingStateKey, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return remaining, err
		}
	}
	if len(remaining) == 0 || len(ext.blocks) == 0 || minBlock > maxBlock {
		return remaining, nil
	}
	firstBlk := ext.blocks[0]
	lastBlk := ext.blocks[len(ext.blocks)-1]
	// The shared index may already include blocks published after PinView.
	minBlock, maxBlock = max(minBlock, firstBlk.BlockNum), min(maxBlock, lastBlk.BlockNum)
	headTx = min(headTx, lastBlk.EndTxNum)
	if lastBlk.BlockNum < minBlock || firstBlk.BlockNum > maxBlock || lastBlk.EndTxNum <= targetTx || firstBlk.BeginTxNum > headTx {
		return remaining, nil
	}

	// Fast O(log N) indexed path when sealed or usable active index is available.
	if sIdx := ext.extent.sealedIdxPtr.Load(); sIdx != nil {
		if ext.extent.cacheTracker != nil {
			ext.extent.cacheTracker.touch(ext.extent)
		}
		return querySealedIndexFirstByKeys(ctx, ext, sIdx, minBlock, maxBlock, targetTx, headTx, remaining, out)
	}
	if ext.sealed {
		if sIdx, ok, err := ext.extent.ensureSealedIndex(ext.fullBlocks, ext.recordCount); err != nil {
			return remaining, err
		} else if ok && sIdx != nil {
			return querySealedIndexFirstByKeys(ctx, ext, sIdx, minBlock, maxBlock, targetTx, headTx, remaining, out)
		}
	} else if aIdx := ext.extent.activeIdxPtr.Load(); aIdx != nil && !aIdx.isOverflowed() {
		nextRem := remaining[:0]
		allUsable := true
		for i, pk := range remaining {
			if ctx != nil && i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return remaining, err
				}
			}
			locs, usable := aIdx.collectKeyCandidates(pk.hash, len(pk.logicalKey), minBlock, maxBlock, targetTx, headTx)
			if !usable {
				// Index overflowed concurrently: fall through to single-pass scan
				// for pk and all remaining keys not yet checked.
				nextRem = append(nextRem, remaining[i:]...)
				allUsable = false
				break
			}
			var found *rawdb.StateDomainChange
			for _, loc := range locs {
				ch, matched, err := readRowFromLoc(ext.extent, ext.blocks, loc, pk.logicalKey)
				if err != nil {
					return remaining, err
				}
				if matched {
					found = ch
					break
				}
			}
			if found != nil {
				out[pk.keyStr] = found
			} else {
				nextRem = append(nextRem, pk)
			}
		}
		if allUsable {
			return nextRem, nil
		}
		remaining = nextRem
	}

	// Unindexed fallback: scan each qualifying block ONCE for ALL remaining keys!
	return scanBlocksByKeys(ctx, ext.extent.file, ext.blocks, minBlock, maxBlock, targetTx, headTx, remaining, out)
}

func querySealedIndexFirstByKeys(
	ctx context.Context,
	ext *pinnedStateExtent,
	sIdx *sealedStateIndex,
	minBlock, maxBlock, targetTx, headTx uint64,
	remaining []pendingStateKey,
	out map[string]*rawdb.StateDomainChange,
) ([]pendingStateKey, error) {
	nextRem := remaining[:0]
	for idx, pk := range remaining {
		if ctx != nil && idx&255 == 0 {
			if err := ctx.Err(); err != nil {
				return remaining, err
			}
		}
		lo, hi := sIdx.keyRange(pk.hash, targetTx)
		var found *rawdb.StateDomainChange
		for i := lo; i < hi; i++ {
			loc := sIdx.byKey[i]
			if loc.txNum > headTx {
				break
			}
			if loc.blockNum < minBlock || loc.blockNum > maxBlock {
				continue
			}
			ch, matched, err := readRowFromLoc(ext.extent, ext.blocks, loc, pk.logicalKey)
			if err != nil {
				return remaining, err
			}
			if matched {
				found = ch
				break
			}
		}
		if found != nil {
			out[pk.keyStr] = found
		} else {
			nextRem = append(nextRem, pk)
		}
	}
	return nextRem, nil
}

func scanBlocksByKeys(
	ctx context.Context,
	r io.ReaderAt,
	blocks []BlockMeta,
	minBlock, maxBlock, targetTx, headTx uint64,
	remaining []pendingStateKey,
	out map[string]*rawdb.StateDomainChange,
) ([]pendingStateKey, error) {
	if len(remaining) == 0 {
		return nil, nil
	}
	byHash := make(map[uint64][]int, len(remaining))
	resolved := make([]bool, len(remaining))
	unresolved := len(remaining)
	for i, pk := range remaining {
		byHash[pk.hash] = append(byHash[pk.hash], i)
	}

	startIdx := sort.Search(len(blocks), func(i int) bool {
		return blocks[i].BlockNum >= minBlock && blocks[i].EndTxNum > targetTx
	})
	var frameBuf []byte
	for i := startIdx; i < len(blocks) && unresolved > 0; i++ {
		if ctx != nil && i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return remaining, err
			}
		}
		bm := blocks[i]
		if bm.BlockNum > maxBlock || bm.BeginTxNum > headTx {
			break
		}
		if bm.RowCount == 0 {
			continue
		}
		if int(bm.FrameLen) <= maxInlineScanFrameBytes {
			if cap(frameBuf) < int(bm.FrameLen) {
				frameBuf = make([]byte, int(bm.FrameLen))
			} else {
				frameBuf = frameBuf[:int(bm.FrameLen)]
			}
			if _, err := r.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
				return remaining, err
			}
			_, err := IterateStateFrameRows(bm.FrameOff, frameBuf, true, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
				if !matchesStateBlockMeta(hdr, bm) {
					return false, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
				}
				if row.TxNum <= targetTx {
					return true, nil
				}
				if row.TxNum > headTx {
					return false, nil
				}
				kh := HashLogicalKey(row.LogicalKey)
				cands := byHash[kh]
				if len(cands) == 0 {
					return true, nil
				}
				for ci, idx := range cands {
					if resolved[idx] || !bytes.Equal(row.LogicalKey, remaining[idx].logicalKey) {
						continue
					}
					ch, err := row.ToStateDomainChange(hdr)
					if err != nil {
						return false, err
					}
					out[remaining[idx].keyStr] = ch
					resolved[idx] = true
					unresolved--
					// Remove resolved candidate from bucket.
					cands[ci] = cands[len(cands)-1]
					cands = cands[:len(cands)-1]
					if len(cands) == 0 {
						delete(byHash, kh)
					} else {
						byHash[kh] = cands
					}
					break
				}
				return unresolved > 0, nil
			})
			if err != nil {
				return remaining, err
			}
			continue
		}

		// Large (>4 MiB) frame: stream with full PayloadCRC32C verification.
		type deferredMatch struct {
			idx int
			ch  *rawdb.StateDomainChange
		}
		var blockMatches []deferredMatch
		sr := io.NewSectionReader(r, int64(bm.FrameOff), int64(bm.FrameLen))
		err := ScanStateExtentFrames(sr, bm.FrameOff, bm.FrameOff+uint64(bm.FrameLen), nil, func(hdr StateFrameHeader, txNum, seq uint64, logicalKey []byte, prevExists bool, _ uint64, prevLen uint32, prevReader io.Reader) error {
			if !matchesStateBlockMeta(hdr, bm) {
				return fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
			}
			if txNum <= targetTx || txNum > headTx || unresolved == 0 {
				return nil
			}
			kh := HashLogicalKey(logicalKey)
			cands := byHash[kh]
			if len(cands) == 0 {
				return nil
			}
			for ci, idx := range cands {
				if resolved[idx] || !bytes.Equal(logicalKey, remaining[idx].logicalKey) {
					continue
				}
				flat, owner, gen, dom, key, derr := DecodeLogicalKey(logicalKey)
				if derr != nil {
					return derr
				}
				var prev []byte
				if prevExists && prevLen > 0 {
					prev = make([]byte, int(prevLen))
					if _, rerr := io.ReadFull(prevReader, prev); rerr != nil {
						return rerr
					}
				}
				ch := &rawdb.StateDomainChange{
					BlockNum:   hdr.BlockNum,
					BlockHash:  hdr.BlockHash,
					TxNum:      txNum,
					Seq:        seq,
					FlatDomain: flat,
					Owner:      owner,
					Generation: gen,
					Domain:     dom,
					PrevExists: prevExists,
					Prev:       prev,
				}
				if len(key) > 0 {
					ch.Key = append([]byte(nil), key...)
				}
				blockMatches = append(blockMatches, deferredMatch{idx: idx, ch: ch})
				resolved[idx] = true
				unresolved--
				cands[ci] = cands[len(cands)-1]
				cands = cands[:len(cands)-1]
				if len(cands) == 0 {
					delete(byHash, kh)
				} else {
					byHash[kh] = cands
				}
				break
			}
			return nil
		})
		if err != nil {
			return remaining, err
		}
		for _, m := range blockMatches {
			out[remaining[m.idx].keyStr] = m.ch
		}
	}

	nextRem := remaining[:0]
	for i, pk := range remaining {
		if !resolved[i] {
			nextRem = append(nextRem, pk)
		}
	}
	return nextRem, nil
}

// queryExtentKeyRows streams all mutations matching wantKey in [minBlock, maxBlock]
// and (targetTx, headTx] in chronological order using O(log N) keyHash indexing
// when available (with full frame PayloadCRC32C verification), falling back to
// block-bounded CRC-verified frame scanning otherwise.
func queryExtentKeyRows(
	ctx context.Context,
	ext *pinnedStateExtent,
	minBlock, maxBlock, targetTx, headTx uint64,
	wantKey []byte,
	keyHash uint64,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(ext.blocks) == 0 || minBlock > maxBlock {
		return nil
	}
	firstBlk := ext.blocks[0]
	lastBlk := ext.blocks[len(ext.blocks)-1]
	// The shared index may already include blocks published after PinView.
	minBlock, maxBlock = max(minBlock, firstBlk.BlockNum), min(maxBlock, lastBlk.BlockNum)
	headTx = min(headTx, lastBlk.EndTxNum)
	if lastBlk.BlockNum < minBlock || firstBlk.BlockNum > maxBlock || lastBlk.EndTxNum <= targetTx || firstBlk.BeginTxNum > headTx {
		return nil
	}

	visitSealed := func(sIdx *sealedStateIndex) error {
		lo, hi := sIdx.keyRange(keyHash, targetTx)
		for i := lo; i < hi; i++ {
			if ctx != nil && (i-lo)&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			loc := sIdx.byKey[i]
			if loc.txNum > headTx {
				break
			}
			if loc.blockNum < minBlock || loc.blockNum > maxBlock {
				continue
			}
			ch, matched, err := readRowFromLoc(ext.extent, ext.blocks, loc, wantKey)
			if err != nil {
				return err
			}
			if !matched {
				continue
			}
			cont, err := fn(ch)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}

	if sIdx := ext.extent.sealedIdxPtr.Load(); sIdx != nil {
		if ext.extent.cacheTracker != nil {
			ext.extent.cacheTracker.touch(ext.extent)
		}
		return visitSealed(sIdx)
	}
	if ext.sealed {
		if sIdx, ok, err := ext.extent.ensureSealedIndex(ext.fullBlocks, ext.recordCount); err != nil {
			return err
		} else if ok && sIdx != nil {
			return visitSealed(sIdx)
		}
	} else if aIdx := ext.extent.activeIdxPtr.Load(); aIdx != nil {
		locs, usable := aIdx.collectKeyCandidates(keyHash, len(wantKey), minBlock, maxBlock, targetTx, headTx)
		if usable {
			for i, loc := range locs {
				if ctx != nil && i&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				ch, matched, err := readRowFromLoc(ext.extent, ext.blocks, loc, wantKey)
				if err != nil {
					return err
				}
				if !matched {
					continue
				}
				cont, err := fn(ch)
				if err != nil || !cont {
					return err
				}
			}
			return nil
		}
	}

	// Fallback: block-bounded sequential CRC-verified frame scan.
	return scanBlocksByKey(ctx, ext.extent.file, ext.blocks, minBlock, maxBlock, targetTx, headTx, wantKey, fn)
}

func scanBlocksByKey(
	ctx context.Context,
	r io.ReaderAt,
	blocks []BlockMeta,
	minBlock, maxBlock, targetTx, headTx uint64,
	wantKey []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	startIdx := sort.Search(len(blocks), func(i int) bool {
		return blocks[i].BlockNum >= minBlock && blocks[i].EndTxNum > targetTx
	})
	var frameBuf []byte
	for i := startIdx; i < len(blocks); i++ {
		if ctx != nil && i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		bm := blocks[i]
		if bm.BlockNum > maxBlock || bm.BeginTxNum > headTx {
			break
		}
		if bm.RowCount == 0 {
			continue
		}
		if cap(frameBuf) < int(bm.FrameLen) {
			frameBuf = make([]byte, int(bm.FrameLen))
		} else {
			frameBuf = frameBuf[:int(bm.FrameLen)]
		}
		if _, err := r.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
			return err
		}
		stopped := false
		_, err := IterateStateFrameRows(bm.FrameOff, frameBuf, true, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
			if !matchesStateBlockMeta(hdr, bm) {
				return false, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
			}
			if row.TxNum <= targetTx {
				return true, nil
			}
			if row.TxNum > headTx {
				return false, nil
			}
			if !bytes.Equal(row.LogicalKey, wantKey) {
				return true, nil
			}
			ch, err := row.ToStateDomainChange(hdr)
			if err != nil {
				return false, err
			}
			cont, err := fn(ch)
			if err != nil {
				return false, err
			}
			if !cont {
				stopped = true
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		if stopped {
			return nil
		}
	}
	return nil
}

// verifiedLocContext carries optional already-CRC-verified frame bytes so
// readChangeFromVerifiedLoc can slice Prev directly with zero extra disk I/O
// (or stream-verify large >1 MiB frames on demand).
type verifiedLocContext struct {
	ext   *stateExtent
	bm    BlockMeta
	frame []byte // non-nil when bm's complete frame is already CRC-verified in RAM
}

// queryExtentOwnerRows scans one extent for an owner's mutations in
// [minBlock, maxBlock] and (targetTx, headTx] in ascending chronological order,
// verifying PayloadCRC32C on every accessed block frame.
func queryExtentOwnerRows(
	ctx context.Context,
	ext *pinnedStateExtent,
	minBlock, maxBlock, targetTx, headTx uint64,
	owner common.AccountID,
	visit func(loc stateRowLoc, logicalKey []byte, vctx verifiedLocContext) (bool, error),
) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if len(ext.blocks) == 0 || minBlock > maxBlock {
		return nil
	}
	firstBlk := ext.blocks[0]
	lastBlk := ext.blocks[len(ext.blocks)-1]
	// The shared index may already include blocks published after PinView.
	minBlock, maxBlock = max(minBlock, firstBlk.BlockNum), min(maxBlock, lastBlk.BlockNum)
	headTx = min(headTx, lastBlk.EndTxNum)
	if lastBlk.BlockNum < minBlock || firstBlk.BlockNum > maxBlock || lastBlk.EndTxNum <= targetTx || firstBlk.BeginTxNum > headTx {
		return nil
	}

	visitIndexedLoc := func(loc stateRowLoc) (bool, error) {
		bm, ok := findBlockMeta(ext.blocks, loc.blockNum)
		if !ok {
			return false, fmt.Errorf("%w: block %d missing from extent block dir", ErrCorruptFrame, loc.blockNum)
		}
		if frame, cached, err := ext.extent.getVerifiedFrame(bm); err != nil {
			return false, err
		} else if cached {
			if loc.keyOff < bm.FrameOff+StateFrameHeaderSize || loc.keyOff+uint64(loc.keyLen) > bm.FrameOff+uint64(len(frame)) {
				return false, fmt.Errorf("%w: key offset out of bounds in block %d", ErrCorruptFrame, loc.blockNum)
			}
			kStart := loc.keyOff - bm.FrameOff
			kb := frame[kStart : kStart+uint64(loc.keyLen)]
			return visit(loc, kb, verifiedLocContext{ext: ext.extent, bm: bm, frame: frame})
		}
		_, kb, _, err := VerifyStateFrameAndExtract(ext.extent.file, bm, loc.keyOff, loc.keyLen, false, 0, 0)
		if err != nil {
			return false, err
		}
		return visit(loc, kb, verifiedLocContext{ext: ext.extent, bm: bm})
	}

	visitLocs := func(locs []stateRowLoc) error {
		for i, loc := range locs {
			if ctx != nil && i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if loc.txNum <= targetTx {
				continue
			}
			if loc.txNum > headTx {
				break
			}
			if loc.blockNum < minBlock || loc.blockNum > maxBlock {
				continue
			}
			cont, err := visitIndexedLoc(loc)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}

	visitSealed := func(sIdx *sealedStateIndex) error {
		indices := sIdx.ownerSlice(owner)
		if len(indices) == 0 {
			return nil
		}
		start := sort.Search(len(indices), func(i int) bool {
			return sIdx.byKey[indices[i]].txNum > targetTx
		})
		for i := start; i < len(indices); i++ {
			if ctx != nil && (i-start)&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			loc := sIdx.byKey[indices[i]]
			if loc.txNum > headTx {
				break
			}
			if loc.blockNum < minBlock || loc.blockNum > maxBlock {
				continue
			}
			cont, err := visitIndexedLoc(loc)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}

	if sIdx := ext.extent.sealedIdxPtr.Load(); sIdx != nil {
		if ext.extent.cacheTracker != nil {
			ext.extent.cacheTracker.touch(ext.extent)
		}
		return visitSealed(sIdx)
	}
	if ext.sealed {
		if sIdx, ok, err := ext.extent.ensureSealedIndex(ext.fullBlocks, ext.recordCount); err != nil {
			return err
		} else if ok && sIdx != nil {
			return visitSealed(sIdx)
		}
	} else if aIdx := ext.extent.activeIdxPtr.Load(); aIdx != nil {
		locs, usable := aIdx.collectOwnerCandidates(owner, minBlock, maxBlock, targetTx, headTx)
		if usable {
			return visitLocs(locs)
		}
	}

	// Fallback: block-bounded sequential CRC-verified frame scan.
	startIdx := sort.Search(len(ext.blocks), func(i int) bool {
		return ext.blocks[i].BlockNum >= minBlock && ext.blocks[i].EndTxNum > targetTx
	})
	var frameBuf []byte
	for i := startIdx; i < len(ext.blocks); i++ {
		if ctx != nil && i&63 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		bm := ext.blocks[i]
		if bm.BlockNum > maxBlock || bm.BeginTxNum > headTx {
			break
		}
		if bm.RowCount == 0 {
			continue
		}
		if cap(frameBuf) < int(bm.FrameLen) {
			frameBuf = make([]byte, int(bm.FrameLen))
		} else {
			frameBuf = frameBuf[:int(bm.FrameLen)]
		}
		if _, err := ext.extent.file.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
			return err
		}
		stopped := false
		_, err := IterateStateFrameRows(bm.FrameOff, frameBuf, true, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
			if !matchesStateBlockMeta(hdr, bm) {
				return false, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
			}
			if row.TxNum <= targetTx {
				return true, nil
			}
			if row.TxNum > headTx {
				return false, nil
			}
			rowOwner, ok := LogicalKeyOwner(row.LogicalKey)
			if !ok || rowOwner != owner {
				return true, nil
			}
			var flags uint16
			if row.PrevExists {
				flags |= rowFlagPrevExists
			}
			loc := stateRowLoc{
				keyHash:  HashLogicalKey(row.LogicalKey),
				blockNum: hdr.BlockNum,
				txNum:    row.TxNum,
				seq:      row.Seq,
				keyOff:   row.KeyFileOffset,
				prevOff:  row.PrevFileOffset,
				prevLen:  row.PrevLen,
				keyLen:   uint16(len(row.LogicalKey)),
				flags:    flags,
			}
			cont, err := visit(loc, row.LogicalKey, verifiedLocContext{ext: ext.extent, bm: bm, frame: frameBuf})
			if err != nil {
				return false, err
			}
			if !cont {
				stopped = true
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return err
		}
		if stopped {
			return nil
		}
	}
	return nil
}

// readChangeFromVerifiedLoc reads Prev strictly from a CRC32C-verified frame
// buffer (or via single-pass streaming frame verification for multi-MB frames).
func readChangeFromVerifiedLoc(
	vctx verifiedLocContext,
	loc stateRowLoc,
	flat rawdb.StateFlatDomain,
	owner common.Address,
	gen uint64,
	dom kvdomains.KVDomain,
	key []byte,
) (*rawdb.StateDomainChange, error) {
	var prev []byte
	if loc.prevExists() && loc.prevLen > 0 {
		if vctx.frame != nil {
			if loc.prevOff < vctx.bm.FrameOff+StateFrameHeaderSize || loc.prevOff+uint64(loc.prevLen) > vctx.bm.FrameOff+uint64(len(vctx.frame)) {
				return nil, fmt.Errorf("%w: prev offset out of bounds in block %d", ErrCorruptFrame, loc.blockNum)
			}
			pStart := loc.prevOff - vctx.bm.FrameOff
			prev = append([]byte(nil), vctx.frame[pStart:pStart+uint64(loc.prevLen)]...)
		} else {
			_, _, extractedPrev, err := VerifyStateFrameAndExtract(
				vctx.ext.file, vctx.bm,
				0, 0,
				true, loc.prevOff, loc.prevLen,
			)
			if err != nil {
				return nil, err
			}
			prev = extractedPrev
		}
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   loc.blockNum,
		BlockHash:  vctx.bm.BlockHash,
		TxNum:      loc.txNum,
		Seq:        loc.seq,
		FlatDomain: flat,
		Owner:      owner,
		Generation: gen,
		Domain:     dom,
		PrevExists: loc.prevExists(),
		Prev:       prev,
	}
	if len(key) > 0 {
		out.Key = append([]byte(nil), key...)
	}
	return out, nil
}
