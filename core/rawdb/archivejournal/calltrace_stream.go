package archivejournal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
)

func callTraceExtentFileName(epoch, seq uint64) string {
	return fmt.Sprintf("ct-e%08d-%012d.cjrn", epoch, seq)
}

func isCallTraceExtentFileName(name string) bool {
	return strings.HasPrefix(name, "ct-e") && strings.HasSuffix(name, ".cjrn")
}

type callTraceExtent struct {
	fs   journalFS
	path string
	file extentFile

	seq       uint64
	epochID   uint64
	fromBlock uint64
	fromTxNum uint64

	// Writer-owned (guarded by callTraceStream.writeMu):
	writtenEndOff        uint64
	writtenDataEnd       uint64
	writtenToBlock       uint64
	writtenToTxNum       uint64
	writtenRecords       uint64
	writtenSealed        bool
	writtenEpochComplete bool
	writtenBlockDir      []BlockMeta
	dirty                bool
	pendingFrames        []pendingCallTraceFrame

	// Reader-visible published state (guarded by callTraceStream.mu):
	publishedBlocks        int
	publishedEndOff        uint64
	publishedDataEnd       uint64
	publishedToBlock       uint64
	publishedToTxNum       uint64
	publishedRecords       uint64
	publishedSealed        bool
	publishedEpochComplete bool
	publishedFileBytes     int64
	blockDir               []BlockMeta
	detached               bool

	refCount        atomic.Int64
	unlinkOnRelease atomic.Bool
}

type pendingCallTraceFrame struct {
	meta  BlockMeta
	frame []byte // retained until PublishAppended indexes live-tip if !SyncActive
}

func (e *callTraceExtent) retain() { e.refCount.Add(1) }

func (e *callTraceExtent) release() error {
	if e.refCount.Add(-1) != 0 {
		return nil
	}
	var closeErr, rmErr error
	if e.file != nil {
		closeErr = e.file.Close()
		e.file = nil
	}
	if e.unlinkOnRelease.Load() && e.fs != nil && e.path != "" {
		rmErr = e.fs.removeFile(e.path)
	}
	return errors.Join(closeErr, rmErr)
}

func (e *callTraceExtent) publishedMetaLocked() ExtentMeta {
	return ExtentMeta{
		Seq:           e.seq,
		Kind:          StreamCallTrace,
		EpochID:       e.epochID,
		FromBlock:     e.fromBlock,
		ToBlock:       e.publishedToBlock,
		FromTxNum:     e.fromTxNum,
		ToTxNum:       e.publishedToTxNum,
		RecordCount:   e.publishedRecords,
		FileBytes:     e.publishedFileBytes,
		DataEndOff:    e.publishedDataEnd,
		Sealed:        e.publishedSealed,
		EpochComplete: e.publishedEpochComplete,
		Path:          e.path,
	}
}

type callTraceStream struct {
	fs             journalFS
	dir            string
	epochBlocks    uint64
	maxExtentBytes int64
	syncActiveFn   func() bool
	tipIdx         *callTraceTipIndex

	writeMu       sync.Mutex
	closed        bool
	nextSeq       uint64
	active        *callTraceExtent
	dirtyExtents  []*callTraceExtent
	pendingSync   bool
	dirSyncNeeded bool
	hasWritten    bool
	lastBlock     uint64

	mu      sync.RWMutex
	extents []*callTraceExtent // ascending by Seq, non-detached

	// Lock-free O(1) backlog atomics (ONLY complete sealed 65,536-block epochs).
	readyBytes  atomic.Uint64
	readyEpochs atomic.Uint64
}

func newCallTraceStream(fs journalFS, dir string, cfg Config) (*callTraceStream, error) {
	if err := fs.ensureDir(dir); err != nil {
		return nil, err
	}
	epochBlocks := cfg.CallTraceEpochBlocks
	if epochBlocks == 0 {
		epochBlocks = rawdb.CallTracePostingEpochBlocks
	}
	maxBytes := cfg.CallTraceMaxExtentBytes
	if maxBytes <= 0 {
		maxBytes = 256 << 20
	}
	tipIdx := newCallTraceTipIndex(fs, dir, epochBlocks, cfg.CallTraceTipChunkBlocks, cfg.CallTraceTipIndexMax)
	return &callTraceStream{
		fs:             fs,
		dir:            dir,
		epochBlocks:    epochBlocks,
		maxExtentBytes: maxBytes,
		syncActiveFn:   cfg.SyncActive,
		tipIdx:         tipIdx,
		nextSeq:        1,
	}, nil
}

func (s *callTraceStream) isSyncing() bool {
	return s.syncActiveFn != nil && s.syncActiveFn()
}

func (s *callTraceStream) Backlog() (drainableBytes, readyEpochs uint64) {
	return s.readyBytes.Load(), s.readyEpochs.Load()
}

// recomputeBacklogLocked counts ONLY complete sealed 65,536-block epochs so
// backpressure can never deadlock waiting on a partial active epoch.
func (s *callTraceStream) recomputeBacklogLocked() {
	var (
		totalBytes uint64
		epochs     uint64
		curEpoch   uint64
		curBytes   uint64
		hasEpoch   bool
	)
	for _, e := range s.extents {
		if e.detached || !e.publishedSealed {
			continue
		}
		if !hasEpoch || e.epochID != curEpoch {
			curEpoch = e.epochID
			curBytes = uint64(e.publishedFileBytes)
			hasEpoch = true
		} else {
			curBytes += uint64(e.publishedFileBytes)
		}
		if e.publishedEpochComplete {
			totalBytes += curBytes
			epochs++
			hasEpoch = false
			curBytes = 0
		}
	}
	s.readyBytes.Store(totalBytes)
	s.readyEpochs.Store(epochs)
}

func (s *callTraceStream) createExtentLocked(epoch, fromBlock, fromTxNum uint64) (*callTraceExtent, error) {
	seq := s.nextSeq
	path := filepath.Join(s.dir, callTraceExtentFileName(epoch, seq))
	f, err := s.fs.createFile(path)
	if err != nil {
		return nil, err
	}
	hdr := EncodeExtentHeader(ExtentHeader{
		Version:   FormatVersion,
		Kind:      StreamCallTrace,
		Seq:       seq,
		FromBlock: fromBlock,
		FromTxNum: fromTxNum,
		EpochID:   epoch,
	})
	if _, err := f.WriteAt(hdr[:], 0); err != nil {
		_ = f.Close()
		_ = s.fs.removeFile(path)
		return nil, err
	}
	s.nextSeq = seq + 1
	s.dirSyncNeeded = true

	ext := &callTraceExtent{
		fs:               s.fs,
		path:             path,
		file:             f,
		seq:              seq,
		epochID:          epoch,
		fromBlock:        fromBlock,
		fromTxNum:        fromTxNum,
		writtenEndOff:    ExtentHeaderSize,
		writtenDataEnd:   ExtentHeaderSize,
		publishedEndOff:  ExtentHeaderSize,
		publishedDataEnd: ExtentHeaderSize,
		dirty:            true,
	}
	ext.refCount.Store(1)
	s.mu.Lock()
	s.extents = append(s.extents, ext)
	s.mu.Unlock()
	s.dirtyExtents = append(s.dirtyExtents, ext)
	s.active = ext
	return ext, nil
}

func (s *callTraceStream) markDirtyLocked(ext *callTraceExtent) {
	if ext.dirty {
		return
	}
	ext.dirty = true
	s.dirtyExtents = append(s.dirtyExtents, ext)
}

func (s *callTraceStream) sealExtentWriteLocked(ext *callTraceExtent, epochComplete bool) error {
	if ext == nil || ext.writtenSealed || len(ext.writtenBlockDir) == 0 {
		return nil
	}
	blockDirOff := ext.writtenEndOff
	dirBytes, dirCRC := EncodeBlockDir(ext.writtenBlockDir)
	if _, err := ext.file.WriteAt(dirBytes, int64(blockDirOff)); err != nil {
		return err
	}
	var flags uint32
	if epochComplete {
		flags |= FooterFlagEpochComplete
	}
	footer := EncodeExtentFooter(ExtentFooter{
		ToBlock:        ext.writtenToBlock,
		ToTxNum:        ext.writtenToTxNum,
		RecordCount:    ext.writtenRecords,
		BlockDirOff:    blockDirOff,
		BlockCount:     uint32(len(ext.writtenBlockDir)),
		BlockDirCRC32C: dirCRC,
		Flags:          flags,
	})
	footerOff := blockDirOff + uint64(len(dirBytes))
	if _, err := ext.file.WriteAt(footer[:], int64(footerOff)); err != nil {
		return err
	}
	ext.writtenDataEnd = blockDirOff
	ext.writtenEndOff = footerOff + ExtentFooterSize
	ext.writtenSealed = true
	ext.writtenEpochComplete = epochComplete
	s.markDirtyLocked(ext)
	s.pendingSync = true
	if s.active == ext {
		s.active = nil
	}
	return nil
}

type parsedCallTraceFrame struct {
	hdr CallTraceFrameHeader
	raw []byte
}

func (s *callTraceStream) validateFramesLocked(frames [][]byte) ([]parsedCallTraceFrame, error) {
	if s.closed {
		return nil, ErrJournalClosed
	}
	parsed := make([]parsedCallTraceFrame, len(frames))
	prevBlk := s.lastBlock
	hasPrev := s.hasWritten
	for i, raw := range frames {
		hdr, err := DecodeCallTraceFrameHeader(raw)
		if err != nil {
			return nil, err
		}
		if len(raw) != CallTraceFrameHeaderSize+int(hdr.PayloadLen) {
			return nil, fmt.Errorf("%w: calltrace frame size %d != %d", ErrCorruptFrame, len(raw), CallTraceFrameHeaderSize+int(hdr.PayloadLen))
		}
		if hasPrev && hdr.BlockNum != prevBlk+1 {
			return nil, fmt.Errorf("%w: calltrace block %d after %d", ErrNonMonotonicBlock, hdr.BlockNum, prevBlk)
		}
		parsed[i] = parsedCallTraceFrame{hdr: hdr, raw: raw}
		prevBlk = hdr.BlockNum
		hasPrev = true
	}
	return parsed, nil
}

func (s *callTraceStream) writeValidatedFramesLocked(parsed []parsedCallTraceFrame) error {
	if len(parsed) == 0 {
		return nil
	}
	wantTipIndex := !s.isSyncing()
	for _, pf := range parsed {
		epoch := pf.hdr.BlockNum / s.epochBlocks
		epochEnd := (epoch+1)*s.epochBlocks - 1

		ext := s.active
		if ext != nil && ext.epochID != epoch {
			// Defensive: close any previous partial epoch before starting the next.
			if err := s.sealExtentWriteLocked(ext, ext.writtenToBlock == (ext.epochID+1)*s.epochBlocks-1); err != nil {
				return err
			}
			ext = nil
		}
		if ext != nil && len(ext.writtenBlockDir) > 0 && int64(ext.writtenEndOff)+int64(len(pf.raw)) > s.maxExtentBytes {
			// Mid-epoch byte rotation (epochComplete = false).
			if err := s.sealExtentWriteLocked(ext, false); err != nil {
				return err
			}
			ext = nil
		}
		if ext == nil {
			var err error
			ext, err = s.createExtentLocked(epoch, pf.hdr.BlockNum, pf.hdr.BeginTxNum)
			if err != nil {
				return err
			}
		}

		frameOff := ext.writtenEndOff
		if _, err := ext.file.WriteAt(pf.raw, int64(frameOff)); err != nil {
			return err
		}
		endTx := pf.hdr.BeginTxNum
		if pf.hdr.TxCount > 0 {
			endTx = pf.hdr.BeginTxNum + uint64(pf.hdr.TxCount) - 1
		}
		bm := BlockMeta{
			BlockNum:   pf.hdr.BlockNum,
			BlockHash:  pf.hdr.BlockHash,
			BeginTxNum: pf.hdr.BeginTxNum,
			EndTxNum:   endTx,
			FrameOff:   frameOff,
			FrameLen:   uint32(len(pf.raw)),
			RowCount:   pf.hdr.TxCount,
		}
		ext.writtenEndOff += uint64(len(pf.raw))
		ext.writtenDataEnd = ext.writtenEndOff
		ext.writtenToBlock = pf.hdr.BlockNum
		if endTx > ext.writtenToTxNum {
			ext.writtenToTxNum = endTx
		}
		ext.writtenRecords++
		ext.writtenBlockDir = append(ext.writtenBlockDir, bm)
		var retained []byte
		if wantTipIndex {
			retained = pf.raw
		}
		ext.pendingFrames = append(ext.pendingFrames, pendingCallTraceFrame{meta: bm, frame: retained})
		s.markDirtyLocked(ext)
		s.pendingSync = true
		s.hasWritten = true
		s.lastBlock = pf.hdr.BlockNum

		if pf.hdr.BlockNum == epochEnd {
			if err := s.sealExtentWriteLocked(ext, true); err != nil {
				return err
			}
		}
	}
	return nil
}

// AppendFrames validates and writes a contiguous sequence of GTCF block frames.
func (s *callTraceStream) AppendFrames(frames [][]byte) error {
	if len(frames) == 0 {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	parsed, err := s.validateFramesLocked(frames)
	if err != nil {
		return err
	}
	return s.writeValidatedFramesLocked(parsed)
}

func (s *callTraceStream) Sync() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	for _, ext := range s.dirtyExtents {
		if err := ext.file.Sync(); err != nil {
			return err
		}
		if ext.writtenSealed {
			if err := ext.file.CloseWrite(); err != nil {
				return err
			}
		}
	}
	if s.dirSyncNeeded {
		if err := s.fs.syncDir(s.dir); err != nil {
			return err
		}
		s.dirSyncNeeded = false
	}
	s.pendingSync = false
	return nil
}

func (s *callTraceStream) PublishAppended() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	if s.pendingSync {
		return ErrUnpublishedPending
	}
	if len(s.dirtyExtents) == 0 {
		return nil
	}

	if !s.isSyncing() && s.tipIdx != nil {
		for _, ext := range s.dirtyExtents {
			for _, pf := range ext.pendingFrames {
				if len(pf.frame) == 0 {
					continue
				}
				hdr, rec, err := DecodeCallTraceBlockFrame(pf.frame, false)
				if err != nil {
					return err
				}
				if err := s.tipIdx.IndexBlock(hdr, rec); err != nil {
					return err
				}
			}
		}
	}

	s.mu.Lock()
	for _, ext := range s.dirtyExtents {
		for _, pf := range ext.pendingFrames {
			ext.blockDir = append(ext.blockDir, pf.meta)
		}
		ext.pendingFrames = nil
		ext.publishedBlocks = len(ext.blockDir)
		ext.publishedEndOff = ext.writtenEndOff
		ext.publishedDataEnd = ext.writtenDataEnd
		ext.publishedToBlock = ext.writtenToBlock
		ext.publishedToTxNum = ext.writtenToTxNum
		ext.publishedRecords = ext.writtenRecords
		ext.publishedSealed = ext.writtenSealed
		ext.publishedEpochComplete = ext.writtenEpochComplete
		ext.publishedFileBytes = int64(ext.writtenEndOff)
		ext.dirty = false
	}
	s.dirtyExtents = s.dirtyExtents[:0]
	s.recomputeBacklogLocked()
	s.mu.Unlock()
	return nil
}

func newCallTraceExtentHandleLocked(ext *callTraceExtent) *ExtentHandle {
	blocks := make([]BlockMeta, ext.publishedBlocks)
	copy(blocks, ext.blockDir[:ext.publishedBlocks])
	return &ExtentHandle{
		meta:     ext.publishedMetaLocked(),
		file:     ext.file,
		blockDir: blocks,
		release:  ext.release,
	}
}

// NextSealedEpoch returns pinned handles for all extents belonging to the oldest
// complete sealed 65,536-block epoch. Caller must call Release() on every handle.
func (s *callTraceStream) NextSealedEpoch() (epoch uint64, handles []*ExtentHandle, ok bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var (
		foundEpoch uint64
		hasEpoch   bool
		group      []*callTraceExtent
	)
	for _, ext := range s.extents {
		if ext.detached || !ext.publishedSealed {
			continue
		}
		if !hasEpoch || ext.epochID != foundEpoch {
			foundEpoch = ext.epochID
			hasEpoch = true
			group = group[:0]
		}
		group = append(group, ext)
		if ext.publishedEpochComplete {
			handles = make([]*ExtentHandle, len(group))
			for i, g := range group {
				g.retain()
				handles[i] = newCallTraceExtentHandleLocked(g)
			}
			return foundEpoch, handles, true
		}
	}
	return 0, nil, false
}

// ReclaimUpTo detaches and refcount-unlinks all sealed call-trace extents and
// ephemeral .ctip chunks with ToBlock <= toBlock.
func (s *callTraceStream) ReclaimUpTo(toBlock uint64) (removed int, bytesFreed uint64, err error) {
	s.mu.Lock()
	var detached []*callTraceExtent
	kept := s.extents[:0]
	for _, ext := range s.extents {
		if ext.publishedSealed && ext.publishedToBlock <= toBlock {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			detached = append(detached, ext)
			removed++
			bytesFreed += uint64(ext.publishedFileBytes)
		} else {
			kept = append(kept, ext)
		}
	}
	s.extents = kept
	s.recomputeBacklogLocked()
	s.mu.Unlock()

	for _, ext := range detached {
		err = errors.Join(err, ext.release())
	}
	if s.tipIdx != nil {
		err = errors.Join(err, s.tipIdx.ReclaimUpTo(toBlock))
	}
	return removed, bytesFreed, err
}

func (s *callTraceStream) Close() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.mu.Lock()
	all := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	for _, ext := range all {
		ext.detached = true
	}
	s.readyBytes.Store(0)
	s.readyEpochs.Store(0)
	s.mu.Unlock()

	var err error
	for _, ext := range all {
		err = errors.Join(err, ext.release())
	}
	if s.tipIdx != nil {
		err = errors.Join(err, s.tipIdx.Close())
	}
	return err
}

// --- Pinned CallTrace Read View ---

type pinnedCallTraceExtent struct {
	extent *callTraceExtent
	blocks []BlockMeta
}

// CallTraceView is a refcount-pinned, race-free read view over published
// CallTraceJournal extents and live-tip .ctip chunks <= maxBlock.
type CallTraceView struct {
	maxBlock uint64
	extents  []pinnedCallTraceExtent
	tip      *pinnedTipSnapshot
	closed   atomic.Bool
}

func (s *callTraceStream) PinView(maxBlock uint64) (*CallTraceView, func()) {
	s.mu.RLock()
	var pinned []pinnedCallTraceExtent
	for _, ext := range s.extents {
		if ext.detached || ext.publishedBlocks == 0 || ext.fromBlock > maxBlock {
			continue
		}
		blocks := ext.blockDir[:ext.publishedBlocks]
		if blocks[len(blocks)-1].BlockNum > maxBlock {
			cut := sort.Search(len(blocks), func(i int) bool {
				return blocks[i].BlockNum > maxBlock
			})
			if cut == 0 {
				continue
			}
			blocks = blocks[:cut]
		}
		ext.retain()
		pinned = append(pinned, pinnedCallTraceExtent{
			extent: ext,
			blocks: blocks[:len(blocks):len(blocks)],
		})
	}
	s.mu.RUnlock()

	var tipSnap *pinnedTipSnapshot
	if s.tipIdx != nil {
		tipSnap = s.tipIdx.pin(maxBlock)
	}
	v := &CallTraceView{maxBlock: maxBlock, extents: pinned, tip: tipSnap}
	return v, v.Close
}

func (v *CallTraceView) Close() {
	if v == nil || !v.closed.CompareAndSwap(false, true) {
		return
	}
	for _, pe := range v.extents {
		_ = pe.extent.release()
	}
	v.extents = nil
	if v.tip != nil {
		v.tip.release()
		v.tip = nil
	}
}

func (v *CallTraceView) Bounds() (fromBlock, toBlock uint64, ok bool) {
	if v == nil || len(v.extents) == 0 {
		return 0, 0, false
	}
	first := v.extents[0].blocks[0].BlockNum
	lastExt := v.extents[len(v.extents)-1]
	last := lastExt.blocks[len(lastExt.blocks)-1].BlockNum
	return first, last, true
}

func (v *CallTraceView) ReadBlock(blockNum uint64) (CallTraceFrameHeader, *rawdb.CallTraceBlockRecord, bool, error) {
	if v == nil || v.closed.Load() || len(v.extents) == 0 || blockNum > v.maxBlock {
		return CallTraceFrameHeader{}, nil, false, nil
	}
	i := sort.Search(len(v.extents), func(i int) bool {
		b := v.extents[i].blocks
		return b[len(b)-1].BlockNum >= blockNum
	})
	if i >= len(v.extents) {
		return CallTraceFrameHeader{}, nil, false, nil
	}
	pe := &v.extents[i]
	bm, ok := findBlockMeta(pe.blocks, blockNum)
	if !ok {
		return CallTraceFrameHeader{}, nil, false, nil
	}
	frame := make([]byte, bm.FrameLen)
	if _, err := pe.extent.file.ReadAt(frame, int64(bm.FrameOff)); err != nil {
		return CallTraceFrameHeader{}, nil, false, err
	}
	hdr, rec, err := DecodeCallTraceBlockFrame(frame, true)
	if err != nil {
		return CallTraceFrameHeader{}, nil, false, err
	}
	return hdr, rec, true, nil
}

// IterateAddressCallTraces streams matching CallTraceHit entries for addr across
// [fromBlock, toBlock] in ascending (!desc) or descending (desc) global txNum
// order, using .ctip chunks and active live-tip map where indexed and falling
// back seamlessly to pinned .cjrn block scans for any unindexed sub-range.
func (v *CallTraceView) IterateAddressCallTraces(
	ctx context.Context,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) error {
	if v == nil || len(v.extents) == 0 || toBlock < fromBlock {
		return nil
	}
	if v.closed.Load() {
		return ErrJournalClosed
	}
	viewFrom, viewTo, ok := v.Bounds()
	if !ok {
		return nil
	}
	if fromBlock < viewFrom {
		fromBlock = viewFrom
	}
	if toBlock > viewTo {
		toBlock = viewTo
	}
	if toBlock < fromBlock {
		return nil
	}

	// Partition [fromBlock, toBlock] into ordered segments:
	//   kind 0 = pinned .ctip chunk
	//   kind 1 = pinned in-memory active tip window
	//   kind 2 = direct .cjrn block frame scan
	type spanKind uint8
	const (
		spanChunk  spanKind = 0
		spanActive spanKind = 1
		spanRaw    spanKind = 2
	)
	type querySpan struct {
		kind  spanKind
		from  uint64
		to    uint64
		chunk *callTraceTipChunk
	}

	var spans []querySpan
	cursor := fromBlock
	if v.tip != nil {
		for _, c := range v.tip.chunks {
			if c.toBlock < cursor {
				continue
			}
			if c.fromBlock > toBlock {
				break
			}
			if c.fromBlock > cursor {
				spans = append(spans, querySpan{kind: spanRaw, from: cursor, to: min(toBlock, c.fromBlock-1)})
				cursor = min(toBlock, c.fromBlock-1) + 1
				if cursor > toBlock {
					break
				}
			}
			s := max(cursor, c.fromBlock)
			e := min(toBlock, c.toBlock)
			if s <= e {
				spans = append(spans, querySpan{kind: spanChunk, from: s, to: e, chunk: c})
				cursor = e + 1
			}
		}
		if cursor <= toBlock && v.tip.hasActive && v.tip.activeTo >= cursor && v.tip.activeFrom <= toBlock {
			if v.tip.activeFrom > cursor {
				spans = append(spans, querySpan{kind: spanRaw, from: cursor, to: min(toBlock, v.tip.activeFrom-1)})
				cursor = min(toBlock, v.tip.activeFrom-1) + 1
			}
			if cursor <= toBlock {
				s := max(cursor, v.tip.activeFrom)
				e := min(toBlock, v.tip.activeTo)
				if s <= e {
					spans = append(spans, querySpan{kind: spanActive, from: s, to: e})
					cursor = e + 1
				}
			}
		}
	}
	if cursor <= toBlock {
		spans = append(spans, querySpan{kind: spanRaw, from: cursor, to: toBlock})
	}
	if desc {
		for i, j := 0, len(spans)-1; i < j; i, j = i+1, j-1 {
			spans[i], spans[j] = spans[j], spans[i]
		}
	}

	emitHits := func(hits []rawdb.CallTraceHit, spanFrom, spanTo uint64) (bool, error) {
		if !desc {
			for _, h := range hits {
				if h.BlockNum < spanFrom {
					continue
				}
				if h.BlockNum > spanTo {
					break
				}
				if useCursor && h.TxNum <= cursorTxNum {
					continue
				}
				if roleFilter != 0 && h.Role&roleFilter == 0 {
					continue
				}
				cont, err := fn(h)
				if err != nil || !cont {
					return false, err
				}
			}
			return true, nil
		}
		for i := len(hits) - 1; i >= 0; i-- {
			h := hits[i]
			if h.BlockNum > spanTo {
				continue
			}
			if h.BlockNum < spanFrom {
				break
			}
			if useCursor && h.TxNum >= cursorTxNum {
				continue
			}
			if roleFilter != 0 && h.Role&roleFilter == 0 {
				continue
			}
			cont, err := fn(h)
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}

	for _, sp := range spans {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		switch sp.kind {
		case spanChunk:
			entry, ok := sp.chunk.lookupEntry(addr)
			if !ok {
				continue
			}
			if roleFilter != 0 && entry.aggRole&roleFilter == 0 {
				continue
			}
			hits, err := sp.chunk.readHits(entry)
			if err != nil {
				return err
			}
			cont, err := emitHits(hits, sp.from, sp.to)
			if err != nil || !cont {
				return err
			}
		case spanActive:
			hits, usable := v.tip.activeHitsForAddr(addr, sp.from, sp.to)
			if usable {
				cont, err := emitHits(hits, sp.from, sp.to)
				if err != nil || !cont {
					return err
				}
				continue
			}
			// Active window flushed concurrently: fall back to pinned .cjrn extents.
			cont, err := v.scanRawBlocks(ctx, addr, sp.from, sp.to, roleFilter, desc, cursorTxNum, useCursor, fn)
			if err != nil || !cont {
				return err
			}
		case spanRaw:
			cont, err := v.scanRawBlocks(ctx, addr, sp.from, sp.to, roleFilter, desc, cursorTxNum, useCursor, fn)
			if err != nil || !cont {
				return err
			}
		}
	}
	return nil
}

func (v *CallTraceView) scanRawBlocks(
	ctx context.Context,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) (bool, error) {
	processBlock := func(blk uint64) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		hdr, rec, ok, err := v.ReadBlock(blk)
		if err != nil || !ok || rec == nil || len(rec.Entries) == 0 {
			return true, err
		}
		idx := sort.Search(len(rec.Entries), func(i int) bool {
			return bytes.Compare(rec.Entries[i].Addr[:], addr[:]) >= 0
		})
		if idx >= len(rec.Entries) || rec.Entries[idx].Addr != addr {
			return true, nil
		}
		end := idx + 1
		for end < len(rec.Entries) && rec.Entries[end].Addr == addr {
			end++
		}
		if !desc {
			for i := idx; i < end; i++ {
				e := rec.Entries[i]
				txNum := hdr.BeginTxNum + uint64(e.TxIndex)
				if useCursor && txNum <= cursorTxNum {
					continue
				}
				if roleFilter != 0 && e.Role&roleFilter == 0 {
					continue
				}
				cont, err := fn(rawdb.CallTraceHit{BlockNum: blk, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
				if err != nil || !cont {
					return false, err
				}
			}
			return true, nil
		}
		for i := end - 1; i >= idx; i-- {
			e := rec.Entries[i]
			txNum := hdr.BeginTxNum + uint64(e.TxIndex)
			if useCursor && txNum >= cursorTxNum {
				continue
			}
			if roleFilter != 0 && e.Role&roleFilter == 0 {
				continue
			}
			cont, err := fn(rawdb.CallTraceHit{BlockNum: blk, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}

	if !desc {
		for blk := fromBlock; blk <= toBlock; blk++ {
			cont, err := processBlock(blk)
			if err != nil || !cont {
				return cont, err
			}
		}
		return true, nil
	}
	for blk := toBlock; ; blk-- {
		cont, err := processBlock(blk)
		if err != nil || !cont {
			return cont, err
		}
		if blk == fromBlock {
			break
		}
	}
	return true, nil
}

// FindContractCreation locates the earliest CallTraceRoleCreate hit for addr in this view.
func (v *CallTraceView) FindContractCreation(ctx context.Context, addr common.AccountID) (rawdb.CallTraceHit, bool, error) {
	from, to, ok := v.Bounds()
	if !ok {
		return rawdb.CallTraceHit{}, false, nil
	}
	var hit rawdb.CallTraceHit
	found := false
	err := v.IterateAddressCallTraces(ctx, addr, from, to, rawdb.CallTraceRoleCreate, false, 0, false, func(h rawdb.CallTraceHit) (bool, error) {
		hit = h
		found = true
		return false, nil
	})
	return hit, found, err
}
