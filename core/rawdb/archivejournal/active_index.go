package archivejournal

import (
	"bytes"
	"cmp"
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
)

// stateRowLoc is a 56-byte pointer-free locator for one StateDomainChange row
// inside a journal extent file. Keeping keyOff and prevOff separate lets exact
// key verification pread only ~50B logicalKey bytes without touching multi-MB
// Prev payloads (such as 4.36 MiB drax-0 values) on hash collisions.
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

// IndexFrame parses a published GTSF block frame and records every row's file
// offset in the active index. If the byte budget would be exceeded, the index
// marks itself overflowed and releases its maps so RAM remains strictly bounded.
// Returns true if the index overflowed (hinting the stream to micro-seal).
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
	_, err = IterateStateFrameRows(frameOff, frame, false, func(h StateFrameHeader, row DecodedStateRow) (bool, error) {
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
// to build its immutable sorted offset index lazily on first RPC read.
func buildSealedStateIndexFromExtent(file extentFile, blocks []BlockMeta, recordCount uint64, maxBytes int64) (*sealedStateIndex, bool, error) {
	if maxBytes > 0 && int64(recordCount)*activeRowChargeBytes > maxBytes {
		return nil, false, nil
	}
	rows := make([]stateRowLoc, 0, recordCount)
	byOwner := make(map[common.AccountID][]uint32)
	var frameBuf []byte
	for _, bm := range blocks {
		if bm.RowCount == 0 {
			continue
		}
		if cap(frameBuf) < int(bm.FrameLen) {
			frameBuf = make([]byte, int(bm.FrameLen))
		} else {
			frameBuf = frameBuf[:int(bm.FrameLen)]
		}
		if _, err := file.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
			return nil, false, err
		}
		if _, err := IterateStateFrameRows(bm.FrameOff, frameBuf, false, func(h StateFrameHeader, row DecodedStateRow) (bool, error) {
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

// readRowFromLoc verifies logicalKey (when wantKey != nil) via small pread of
// keyOff..keyLen, then preads prevOff..prevLen and constructs *rawdb.StateDomainChange.
func readRowFromLoc(
	r io.ReaderAt,
	blocks []BlockMeta,
	loc stateRowLoc,
	wantKey []byte,
	keyBuf *[]byte,
) (*rawdb.StateDomainChange, bool, error) {
	if wantKey != nil && int(loc.keyLen) != len(wantKey) {
		return nil, false, nil
	}
	if cap(*keyBuf) < int(loc.keyLen) {
		*keyBuf = make([]byte, int(loc.keyLen))
	}
	kb := (*keyBuf)[:int(loc.keyLen)]
	if _, err := r.ReadAt(kb, int64(loc.keyOff)); err != nil {
		return nil, false, err
	}
	if wantKey != nil && !bytes.Equal(kb, wantKey) {
		return nil, false, nil
	}
	flat, owner, gen, dom, key, err := DecodeLogicalKey(kb)
	if err != nil {
		return nil, false, err
	}
	var prev []byte
	if loc.prevExists() && loc.prevLen > 0 {
		prev = make([]byte, int(loc.prevLen))
		if _, err := r.ReadAt(prev, int64(loc.prevOff)); err != nil {
			return nil, false, err
		}
	}
	var blkHash common.Hash
	if bm, ok := findBlockMeta(blocks, loc.blockNum); ok {
		blkHash = bm.BlockHash
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   loc.blockNum,
		BlockHash:  blkHash,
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

// queryExtentKeyRows streams all mutations matching wantKey in [minBlock, maxBlock]
// and (targetTx, headTx] in chronological order using O(log N) keyHash indexing
// when available, falling back to block-bounded frame scanning otherwise.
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
	if lastBlk.BlockNum < minBlock || firstBlk.BlockNum > maxBlock || lastBlk.EndTxNum <= targetTx || firstBlk.BeginTxNum > headTx {
		return nil
	}

	var keyBuf []byte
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
			ch, matched, err := readRowFromLoc(ext.extent.file, ext.blocks, loc, wantKey, &keyBuf)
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
				ch, matched, err := readRowFromLoc(ext.extent.file, ext.blocks, loc, wantKey, &keyBuf)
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

	// Fallback: block-bounded sequential frame scan (used during bulk sync when
	// activeIdx is off, or when a huge sealed extent exceeds sealed-index cap).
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
		_, err := IterateStateFrameRows(bm.FrameOff, frameBuf, false, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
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

// queryExtentOwnerRows scans one extent for an owner's mutations in
// [minBlock, maxBlock] and (targetTx, headTx] in ascending chronological order.
func queryExtentOwnerRows(
	ctx context.Context,
	ext *pinnedStateExtent,
	minBlock, maxBlock, targetTx, headTx uint64,
	owner common.AccountID,
	visit func(loc stateRowLoc, logicalKey []byte) (bool, error),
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
	if lastBlk.BlockNum < minBlock || firstBlk.BlockNum > maxBlock || lastBlk.EndTxNum <= targetTx || firstBlk.BeginTxNum > headTx {
		return nil
	}

	var keyBuf []byte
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
			if cap(keyBuf) < int(loc.keyLen) {
				keyBuf = make([]byte, int(loc.keyLen))
			}
			kb := keyBuf[:int(loc.keyLen)]
			if _, err := ext.extent.file.ReadAt(kb, int64(loc.keyOff)); err != nil {
				return err
			}
			cont, err := visit(loc, kb)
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
			if cap(keyBuf) < int(loc.keyLen) {
				keyBuf = make([]byte, int(loc.keyLen))
			}
			kb := keyBuf[:int(loc.keyLen)]
			if _, err := ext.extent.file.ReadAt(kb, int64(loc.keyOff)); err != nil {
				return err
			}
			cont, err := visit(loc, kb)
			if err != nil || !cont {
				return err
			}
		}
		return nil
	}

	if sIdx := ext.extent.sealedIdxPtr.Load(); sIdx != nil {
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

	// Fallback: block-bounded sequential frame scan.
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
		_, err := IterateStateFrameRows(bm.FrameOff, frameBuf, false, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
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
			cont, err := visit(loc, row.LogicalKey)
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

// readChangeFromVerifiedLoc reads only Prev for a loc whose logicalKey has
// already been parsed/validated by the caller.
func readChangeFromVerifiedLoc(
	r io.ReaderAt,
	blocks []BlockMeta,
	loc stateRowLoc,
	flat rawdb.StateFlatDomain,
	owner common.Address,
	gen uint64,
	dom kvdomains.KVDomain,
	key []byte,
) (*rawdb.StateDomainChange, error) {
	var prev []byte
	if loc.prevExists() && loc.prevLen > 0 {
		prev = make([]byte, int(loc.prevLen))
		if _, err := r.ReadAt(prev, int64(loc.prevOff)); err != nil {
			return nil, fmt.Errorf("archivejournal: pread prev at block %d off %d len %d: %w", loc.blockNum, loc.prevOff, loc.prevLen, err)
		}
	}
	var blkHash common.Hash
	if bm, ok := findBlockMeta(blocks, loc.blockNum); ok {
		blkHash = bm.BlockHash
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   loc.blockNum,
		BlockHash:  blkHash,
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
