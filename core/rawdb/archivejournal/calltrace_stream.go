package archivejournal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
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

func parseCallTraceExtentFileName(name string) (epoch, seq uint64, ok bool) {
	if !isCallTraceExtentFileName(name) {
		return 0, 0, false
	}
	stem := strings.TrimSuffix(strings.TrimPrefix(name, "ct-e"), ".cjrn")
	parts := strings.Split(stem, "-")
	if len(parts) != 2 || len(parts[0]) == 0 || len(parts[1]) == 0 {
		return 0, 0, false
	}
	var err error
	epoch, err = strconv.ParseUint(parts[0], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	seq, err = strconv.ParseUint(parts[1], 10, 64)
	if err != nil || seq == 0 {
		return 0, 0, false
	}
	return epoch, seq, true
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
	countedInBacklog       bool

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

type callTraceEpochStat struct {
	sealedBytes uint64
	sealedCount int
	complete    bool
}

type callTraceStream struct {
	fs             journalFS
	dir            string
	epochBlocks    uint64
	maxExtentBytes int64
	syncActiveFn   func() bool
	tipIdx         *callTraceTipIndex
	truncateSeq    atomic.Uint64

	writeMu                 sync.Mutex
	closed                  bool
	nextSeq                 uint64
	active                  *callTraceExtent
	dirtyExtents            []*callTraceExtent
	pendingSync             bool
	dirSyncNeeded           bool
	validateScratch         rawdb.CallTraceDecodeScratch // guarded strictly by writeMu
	hasWritten              bool
	lastBlock               uint64
	lastEndTx               uint64
	lastTxCount             uint32
	hasBlockAnchor          bool
	anchorBlock             uint64
	publishedHasWritten     bool
	publishedLastBlock      uint64
	publishedLastEndTx      uint64
	publishedLastTxCount    uint32
	publishedHasBlockAnchor bool
	publishedAnchorBlock    uint64

	mu             sync.RWMutex
	extents        []*callTraceExtent // ascending by Seq, non-detached
	epochStats     map[uint64]*callTraceEpochStat
	readyBytesVal  uint64
	readyEpochsVal uint64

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
		epochStats:     make(map[uint64]*callTraceEpochStat),
	}, nil
}

func (s *callTraceStream) isSyncing() bool {
	return s.syncActiveFn != nil && s.syncActiveFn()
}

func (s *callTraceStream) Backlog() (drainableBytes, readyEpochs uint64) {
	return s.readyBytes.Load(), s.readyEpochs.Load()
}

func (s *callTraceStream) resetBacklogLocked() {
	s.epochStats = make(map[uint64]*callTraceEpochStat)
	s.readyBytesVal = 0
	s.readyEpochsVal = 0
	s.readyBytes.Store(0)
	s.readyEpochs.Store(0)
}

// addExtentToBacklogLocked maintains O(1) incremental byte & complete-epoch
// counts for complete sealed 65,536-block epochs only so backpressure can
// never deadlock waiting on a partial active epoch.
func (s *callTraceStream) addExtentToBacklogLocked(e *callTraceExtent) {
	if e == nil || !e.publishedSealed || e.detached || e.countedInBacklog {
		return
	}
	e.countedInBacklog = true
	if s.epochStats == nil {
		s.epochStats = make(map[uint64]*callTraceEpochStat)
	}
	st := s.epochStats[e.epochID]
	if st == nil {
		st = &callTraceEpochStat{}
		s.epochStats[e.epochID] = st
	}
	wasComplete := st.complete
	b := uint64(e.publishedFileBytes)
	st.sealedBytes += b
	st.sealedCount++
	if e.publishedEpochComplete {
		st.complete = true
	}
	if !wasComplete && st.complete {
		s.readyBytesVal += st.sealedBytes
		s.readyEpochsVal++
	} else if wasComplete {
		s.readyBytesVal += b
	}
	s.readyBytes.Store(s.readyBytesVal)
	s.readyEpochs.Store(s.readyEpochsVal)
}

func (s *callTraceStream) removeExtentFromBacklogLocked(e *callTraceExtent) {
	if e == nil || !e.countedInBacklog {
		return
	}
	e.countedInBacklog = false
	st := s.epochStats[e.epochID]
	if st == nil {
		return
	}
	wasComplete := st.complete
	oldBytes := st.sealedBytes
	b := uint64(e.publishedFileBytes)
	if st.sealedBytes >= b {
		st.sealedBytes -= b
	} else {
		st.sealedBytes = 0
	}
	if st.sealedCount > 0 {
		st.sealedCount--
	}
	if e.publishedEpochComplete {
		st.complete = false
	}
	if wasComplete && !st.complete {
		if s.readyBytesVal >= oldBytes {
			s.readyBytesVal -= oldBytes
		} else {
			s.readyBytesVal = 0
		}
		if s.readyEpochsVal > 0 {
			s.readyEpochsVal--
		}
	} else if wasComplete && st.complete {
		if s.readyBytesVal >= b {
			s.readyBytesVal -= b
		} else {
			s.readyBytesVal = 0
		}
	}
	if st.sealedCount == 0 {
		delete(s.epochStats, e.epochID)
	}
	s.readyBytes.Store(s.readyBytesVal)
	s.readyEpochs.Store(s.readyEpochsVal)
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

type callTraceWriteCheckpoint struct {
	active                     *callTraceExtent
	activeWrittenEndOff        uint64
	activeWrittenDataEnd       uint64
	activeWrittenToBlock       uint64
	activeWrittenToTxNum       uint64
	activeWrittenRecords       uint64
	activeWrittenBlockDirLen   int
	activePendingFramesLen     int
	activeWrittenSealed        bool
	activeWrittenEpochComplete bool
	activeDirty                bool
	dirtyExtentsLen            int
	nextSeq                    uint64
	pendingSync                bool
	dirSyncNeeded              bool
	hasWritten                 bool
	lastBlock                  uint64
	lastEndTx                  uint64
	lastTxCount                uint32
	hasBlockAnchor             bool
	anchorBlock                uint64
}

func (s *callTraceStream) snapshotWriteCheckpointLocked() callTraceWriteCheckpoint {
	cp := callTraceWriteCheckpoint{
		active:          s.active,
		dirtyExtentsLen: len(s.dirtyExtents),
		nextSeq:         s.nextSeq,
		pendingSync:     s.pendingSync,
		dirSyncNeeded:   s.dirSyncNeeded,
		hasWritten:      s.hasWritten,
		lastBlock:       s.lastBlock,
		lastEndTx:       s.lastEndTx,
		lastTxCount:     s.lastTxCount,
		hasBlockAnchor:  s.hasBlockAnchor,
		anchorBlock:     s.anchorBlock,
	}
	if s.active != nil {
		cp.activeWrittenEndOff = s.active.writtenEndOff
		cp.activeWrittenDataEnd = s.active.writtenDataEnd
		cp.activeWrittenToBlock = s.active.writtenToBlock
		cp.activeWrittenToTxNum = s.active.writtenToTxNum
		cp.activeWrittenRecords = s.active.writtenRecords
		cp.activeWrittenBlockDirLen = len(s.active.writtenBlockDir)
		cp.activePendingFramesLen = len(s.active.pendingFrames)
		cp.activeWrittenSealed = s.active.writtenSealed
		cp.activeWrittenEpochComplete = s.active.writtenEpochComplete
		cp.activeDirty = s.active.dirty
	}
	return cp
}

func (s *callTraceStream) rollbackToCheckpointLocked(cp callTraceWriteCheckpoint) error {
	var created []*callTraceExtent
	s.mu.Lock()
	kept := s.extents[:0]
	for _, ext := range s.extents {
		if ext.seq >= cp.nextSeq {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			created = append(created, ext)
			continue
		}
		kept = append(kept, ext)
	}
	for i := len(kept); i < len(s.extents); i++ {
		s.extents[i] = nil
	}
	s.extents = kept
	s.mu.Unlock()

	var err error
	for _, ext := range created {
		err = errors.Join(err, ext.release())
	}

	if cp.active != nil {
		err = errors.Join(err, cp.active.file.Truncate(int64(cp.activeWrittenEndOff)))
		err = errors.Join(err, cp.active.file.MarkUnsealed())
		cp.active.writtenEndOff = cp.activeWrittenEndOff
		cp.active.writtenDataEnd = cp.activeWrittenDataEnd
		cp.active.writtenToBlock = cp.activeWrittenToBlock
		cp.active.writtenToTxNum = cp.activeWrittenToTxNum
		cp.active.writtenRecords = cp.activeWrittenRecords
		if cp.activeWrittenBlockDirLen <= len(cp.active.writtenBlockDir) {
			cp.active.writtenBlockDir = cp.active.writtenBlockDir[:cp.activeWrittenBlockDirLen]
		}
		if cp.activePendingFramesLen <= len(cp.active.pendingFrames) {
			cp.active.pendingFrames = cp.active.pendingFrames[:cp.activePendingFramesLen]
		}
		cp.active.writtenSealed = cp.activeWrittenSealed
		cp.active.writtenEpochComplete = cp.activeWrittenEpochComplete
		cp.active.dirty = cp.activeDirty
	}

	for i := cp.dirtyExtentsLen; i < len(s.dirtyExtents); i++ {
		s.dirtyExtents[i] = nil
	}
	s.dirtyExtents = s.dirtyExtents[:cp.dirtyExtentsLen]
	s.active = cp.active
	s.pendingSync = cp.pendingSync
	s.dirSyncNeeded = cp.dirSyncNeeded
	s.hasWritten = cp.hasWritten
	s.lastBlock = cp.lastBlock
	s.lastEndTx = cp.lastEndTx
	s.lastTxCount = cp.lastTxCount
	s.hasBlockAnchor = cp.hasBlockAnchor
	s.anchorBlock = cp.anchorBlock
	if len(created) > 0 {
		err = errors.Join(err, s.fs.syncDir(s.dir))
	}
	return err
}

func (s *callTraceStream) rollbackUnpublishedLocked() error {
	if s.closed {
		return ErrJournalClosed
	}
	if len(s.dirtyExtents) == 0 && !s.pendingSync {
		return nil
	}

	var (
		toRemove []*callTraceExtent
		toRewind []*callTraceExtent
	)
	s.mu.Lock()
	dirtySet := make(map[*callTraceExtent]struct{}, len(s.dirtyExtents))
	for _, ext := range s.dirtyExtents {
		dirtySet[ext] = struct{}{}
	}
	kept := s.extents[:0]
	for _, ext := range s.extents {
		if _, isDirty := dirtySet[ext]; isDirty && ext.publishedBlocks == 0 {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			toRemove = append(toRemove, ext)
			continue
		}
		if _, isDirty := dirtySet[ext]; isDirty {
			toRewind = append(toRewind, ext)
		}
		kept = append(kept, ext)
	}
	for i := len(kept); i < len(s.extents); i++ {
		s.extents[i] = nil
	}
	s.extents = kept
	s.mu.Unlock()

	var err error
	for _, ext := range toRemove {
		err = errors.Join(err, ext.release())
	}
	for _, ext := range toRewind {
		s.mu.RLock()
		pubEndOff := ext.publishedEndOff
		pubDataEnd := ext.publishedDataEnd
		pubToBlock := ext.publishedToBlock
		pubToTxNum := ext.publishedToTxNum
		pubRecords := ext.publishedRecords
		pubSealed := ext.publishedSealed
		pubEpochComplete := ext.publishedEpochComplete
		pubBlocks := ext.publishedBlocks
		pubDir := append([]BlockMeta(nil), ext.blockDir[:pubBlocks]...)
		s.mu.RUnlock()

		if truncErr := ext.file.Truncate(int64(pubEndOff)); truncErr != nil {
			err = errors.Join(err, truncErr)
		}
		if syncErr := ext.file.Sync(); syncErr != nil {
			err = errors.Join(err, syncErr)
		}
		if unsealErr := ext.file.MarkUnsealed(); unsealErr != nil {
			err = errors.Join(err, unsealErr)
		}
		ext.writtenEndOff = pubEndOff
		ext.writtenDataEnd = pubDataEnd
		ext.writtenToBlock = pubToBlock
		ext.writtenToTxNum = pubToTxNum
		ext.writtenRecords = pubRecords
		ext.writtenSealed = pubSealed
		ext.writtenEpochComplete = pubEpochComplete
		ext.writtenBlockDir = pubDir
		ext.pendingFrames = nil
		ext.dirty = false
	}

	s.mu.RLock()
	if len(s.extents) == 0 {
		s.active = nil
		s.hasWritten = s.publishedHasWritten
		s.lastBlock = s.publishedLastBlock
		s.lastEndTx = s.publishedLastEndTx
		s.lastTxCount = s.publishedLastTxCount
		s.hasBlockAnchor = s.publishedHasBlockAnchor
		s.anchorBlock = s.publishedAnchorBlock
	} else {
		lastExt := s.extents[len(s.extents)-1]
		s.hasWritten = true
		s.hasBlockAnchor = false
		s.anchorBlock = 0
		s.lastBlock = lastExt.publishedToBlock
		if lastExt.publishedBlocks > 0 {
			lastBM := lastExt.blockDir[lastExt.publishedBlocks-1]
			s.lastEndTx = lastBM.EndTxNum
			s.lastTxCount = lastBM.RowCount
		} else {
			s.lastEndTx = lastExt.publishedToTxNum
			s.lastTxCount = 0
		}
		if !lastExt.publishedSealed {
			s.active = lastExt
		} else {
			s.active = nil
		}
	}
	s.mu.RUnlock()

	for i := range s.dirtyExtents {
		s.dirtyExtents[i] = nil
	}
	s.dirtyExtents = s.dirtyExtents[:0]
	s.pendingSync = false
	s.dirSyncNeeded = false
	if len(toRemove) > 0 {
		err = errors.Join(err, s.fs.syncDir(s.dir))
	}
	return err
}

func callTraceFrameEndTx(hdr CallTraceFrameHeader) uint64 {
	if hdr.TxCount > 0 {
		return hdr.BeginTxNum + uint64(hdr.TxCount) - 1
	}
	return hdr.BeginTxNum
}

func checkCallTraceTxMonotonic(prevEndTx uint64, prevTxCount uint32, nextBeginTx uint64, nextBlock uint64) error {
	if prevTxCount > 0 {
		if nextBeginTx <= prevEndTx {
			return fmt.Errorf("%w: calltrace beginTx %d <= prevEndTx %d at block %d", ErrNonMonotonicBlock, nextBeginTx, prevEndTx, nextBlock)
		}
		return nil
	}
	if nextBeginTx < prevEndTx {
		return fmt.Errorf("%w: calltrace beginTx %d < prevEndTx %d at block %d", ErrNonMonotonicBlock, nextBeginTx, prevEndTx, nextBlock)
	}
	return nil
}

func (s *callTraceStream) matchesUnpublishedTailLocked(parsed []parsedCallTraceFrame) bool {
	if len(parsed) == 0 || len(s.dirtyExtents) == 0 {
		return false
	}
	type pendingRef struct {
		ext  *callTraceExtent
		meta BlockMeta
	}
	var pending []pendingRef
	for _, ext := range s.dirtyExtents {
		for _, pf := range ext.pendingFrames {
			pending = append(pending, pendingRef{ext: ext, meta: pf.meta})
		}
	}
	if len(parsed) > len(pending) {
		return false
	}
	tail := pending[len(pending)-len(parsed):]
	var diskBuf []byte
	for i, pf := range parsed {
		bm := tail[i].meta
		if bm.BlockNum != pf.hdr.BlockNum || bm.BlockHash != pf.hdr.BlockHash ||
			bm.BeginTxNum != pf.hdr.BeginTxNum || bm.RowCount != pf.hdr.TxCount ||
			int(bm.FrameLen) != len(pf.raw) {
			return false
		}
		if cap(diskBuf) < len(pf.raw) {
			diskBuf = make([]byte, len(pf.raw))
		} else {
			diskBuf = diskBuf[:len(pf.raw)]
		}
		if _, err := tail[i].ext.file.ReadAt(diskBuf, int64(bm.FrameOff)); err != nil {
			return false
		}
		if !bytes.Equal(diskBuf, pf.raw) {
			return false
		}
	}
	return true
}

func (s *callTraceStream) validateFramesOrIdempotentReplayLocked(frames [][]byte) ([]parsedCallTraceFrame, bool, error) {
	if s.closed {
		return nil, false, ErrJournalClosed
	}
	parsed := make([]parsedCallTraceFrame, len(frames))
	for i, raw := range frames {
		hdr, err := ValidateCallTraceBlockFrame(raw, true, &s.validateScratch)
		if err != nil {
			return nil, false, err
		}
		if len(raw) != CallTraceFrameHeaderSize+int(hdr.PayloadLen) {
			return nil, false, fmt.Errorf("%w: calltrace frame size %d != %d", ErrCorruptFrame, len(raw), CallTraceFrameHeaderSize+int(hdr.PayloadLen))
		}
		if i > 0 {
			prev := parsed[i-1].hdr
			if hdr.BlockNum != prev.BlockNum+1 {
				return nil, false, fmt.Errorf("%w: calltrace block %d after %d", ErrNonMonotonicBlock, hdr.BlockNum, prev.BlockNum)
			}
			if err := checkCallTraceTxMonotonic(callTraceFrameEndTx(prev), prev.TxCount, hdr.BeginTxNum, hdr.BlockNum); err != nil {
				return nil, false, err
			}
		}
		parsed[i] = parsedCallTraceFrame{hdr: hdr, raw: raw}
	}
	if s.hasWritten {
		if parsed[0].hdr.BlockNum <= s.lastBlock && s.matchesUnpublishedTailLocked(parsed) {
			return parsed, true, nil
		}
		if parsed[0].hdr.BlockNum != s.lastBlock+1 {
			return nil, false, fmt.Errorf("%w: calltrace block %d after %d", ErrNonMonotonicBlock, parsed[0].hdr.BlockNum, s.lastBlock)
		}
		if err := checkCallTraceTxMonotonic(s.lastEndTx, s.lastTxCount, parsed[0].hdr.BeginTxNum, parsed[0].hdr.BlockNum); err != nil {
			return nil, false, err
		}
	} else if s.hasBlockAnchor {
		if parsed[0].hdr.BlockNum != s.anchorBlock+1 {
			return nil, false, fmt.Errorf("%w: calltrace block %d after cold anchor %d", ErrNonMonotonicBlock, parsed[0].hdr.BlockNum, s.anchorBlock)
		}
	}
	return parsed, false, nil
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
		s.hasBlockAnchor = false
		s.anchorBlock = 0
		s.lastBlock = pf.hdr.BlockNum
		s.lastEndTx = endTx
		s.lastTxCount = pf.hdr.TxCount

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
	parsed, replay, err := s.validateFramesOrIdempotentReplayLocked(frames)
	if err != nil || replay {
		return err
	}
	cp := s.snapshotWriteCheckpointLocked()
	if err := s.writeValidatedFramesLocked(parsed); err != nil {
		_ = s.rollbackToCheckpointLocked(cp)
		return err
	}
	return nil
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
			if err := ext.file.MarkSealed(); err != nil {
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

	// PublishAppended runs AFTER chaindata Pebble batch.Write() has committed, so
	// ephemeral .ctip live-tip index flushing MUST be best-effort and never fail
	// in-memory publication (preventing state/callTrace stream split on ENOSPC/EMFILE;
	// CallTraceView falls back seamlessly to scanning pinned .cjrn frames).
	if !s.isSyncing() && s.tipIdx != nil {
	tipLoop:
		for _, ext := range s.dirtyExtents {
			for _, pf := range ext.pendingFrames {
				if len(pf.frame) == 0 {
					continue
				}
				hdr, rec, err := DecodeCallTraceBlockFrame(pf.frame, false)
				if err != nil {
					s.tipIdx.RecordWriteError()
					s.tipIdx.DropActive()
					break tipLoop
				}
				if err := s.tipIdx.IndexBlock(hdr, rec); err != nil {
					s.tipIdx.RecordWriteError()
					s.tipIdx.DropActive()
					break tipLoop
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
		if ext.writtenSealed {
			ext.writtenBlockDir = nil
		}
		ext.dirty = false
		s.addExtentToBacklogLocked(ext)
	}
	for i := range s.dirtyExtents {
		s.dirtyExtents[i] = nil
	}
	s.dirtyExtents = s.dirtyExtents[:0]
	s.publishedHasWritten = s.hasWritten
	s.publishedLastBlock = s.lastBlock
	s.publishedLastEndTx = s.lastEndTx
	s.publishedLastTxCount = s.lastTxCount
	s.publishedHasBlockAnchor = s.hasBlockAnchor
	s.publishedAnchorBlock = s.anchorBlock
	s.mu.Unlock()
	return nil
}

func newCallTraceExtentHandleLocked(ext *callTraceExtent) *ExtentHandle {
	blocks := ext.blockDir[:ext.publishedBlocks:ext.publishedBlocks]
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
			s.removeExtentFromBacklogLocked(ext)
			if ext.refCount.Load() > 1 {
				protectDetached(ext.file)
			}
			detached = append(detached, ext)
			removed++
			bytesFreed += uint64(ext.publishedFileBytes)
		} else {
			kept = append(kept, ext)
		}
	}
	for i := len(kept); i < len(s.extents); i++ {
		s.extents[i] = nil
	}
	s.extents = kept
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
	s.validateScratch.Reset()
	s.mu.Lock()
	all := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	for _, ext := range all {
		ext.detached = true
		ext.countedInBacklog = false
	}
	s.resetBacklogLocked()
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
	genBefore := s.truncateSeq.Load()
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
	if s.tipIdx != nil && genBefore&1 == 0 {
		cand := s.tipIdx.pin(maxBlock)
		if s.truncateSeq.Load() == genBefore {
			tipSnap = cand
		} else if cand != nil {
			cand.release()
		}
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
	if !matchesCallTraceBlockMeta(hdr, bm) {
		return CallTraceFrameHeader{}, nil, false, fmt.Errorf("%w: calltrace frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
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
	if useCursor {
		fromBlock, toBlock, ok = v.tightenRangeForCursor(fromBlock, toBlock, desc, cursorTxNum)
		if !ok || toBlock < fromBlock {
			return nil
		}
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

// tightenRangeForCursor narrows [fromBlock, toBlock] in O(log E + log B) using
// each pinned extent's monotonic BlockDir txNum bounds so cursor-paginated
// CallTrace scans seek directly to the cursor block instead of reading earlier
// (or later) blocks from disk.
func (v *CallTraceView) tightenRangeForCursor(fromBlock, toBlock uint64, desc bool, cursorTxNum uint64) (uint64, uint64, bool) {
	if len(v.extents) == 0 || toBlock < fromBlock {
		return 0, 0, false
	}
	if !desc {
		// Ascending: need txNum > cursorTxNum -> first block with EndTxNum > cursorTxNum.
		extIdx := sort.Search(len(v.extents), func(i int) bool {
			b := v.extents[i].blocks
			last := b[len(b)-1]
			return last.BlockNum >= fromBlock && last.EndTxNum > cursorTxNum
		})
		if extIdx >= len(v.extents) {
			return 0, 0, false
		}
		blocks := v.extents[extIdx].blocks
		if blocks[0].BlockNum > toBlock {
			return 0, 0, false
		}
		blkIdx := sort.Search(len(blocks), func(i int) bool {
			return blocks[i].BlockNum >= fromBlock && blocks[i].EndTxNum > cursorTxNum
		})
		if blkIdx >= len(blocks) {
			return 0, 0, false
		}
		seekBlk := blocks[blkIdx].BlockNum
		if seekBlk > toBlock {
			return 0, 0, false
		}
		return max(fromBlock, seekBlk), toBlock, true
	}

	// Descending: need txNum < cursorTxNum -> last block with BeginTxNum < cursorTxNum.
	// Find the first extent whose first block already violates BeginTxNum >= cursorTxNum or BlockNum > toBlock.
	extEnd := sort.Search(len(v.extents), func(i int) bool {
		first := v.extents[i].blocks[0]
		return first.BlockNum > toBlock || first.BeginTxNum >= cursorTxNum
	})
	if extEnd == 0 {
		return 0, 0, false
	}
	blocks := v.extents[extEnd-1].blocks
	if blocks[len(blocks)-1].BlockNum < fromBlock {
		return 0, 0, false
	}
	blkEnd := sort.Search(len(blocks), func(i int) bool {
		return blocks[i].BlockNum > toBlock || blocks[i].BeginTxNum >= cursorTxNum
	})
	if blkEnd == 0 {
		return 0, 0, false
	}
	seekBlk := blocks[blkEnd-1].BlockNum
	if seekBlk < fromBlock {
		return 0, 0, false
	}
	return fromBlock, min(toBlock, seekBlk), true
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
	if toBlock < fromBlock || len(v.extents) == 0 {
		return true, nil
	}
	var frameBuf []byte
	processMeta := func(pe *pinnedCallTraceExtent, bm BlockMeta) (bool, error) {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if bm.RowCount == 0 {
			return true, nil
		}
		if useCursor {
			if !desc && bm.EndTxNum <= cursorTxNum {
				return true, nil
			}
			if desc && bm.BeginTxNum >= cursorTxNum {
				return true, nil
			}
		}
		if cap(frameBuf) < int(bm.FrameLen) {
			frameBuf = make([]byte, int(bm.FrameLen))
		} else {
			frameBuf = frameBuf[:int(bm.FrameLen)]
		}
		if _, err := pe.extent.file.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
			return false, err
		}
		hdr, rec, err := DecodeCallTraceBlockFrame(frameBuf, true)
		if err != nil {
			return false, err
		}
		if !matchesCallTraceBlockMeta(hdr, bm) {
			return false, fmt.Errorf("%w: calltrace frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
		}
		if rec == nil || len(rec.Entries) == 0 {
			return true, nil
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
				cont, err := fn(rawdb.CallTraceHit{BlockNum: bm.BlockNum, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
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
			cont, err := fn(rawdb.CallTraceHit{BlockNum: bm.BlockNum, TxIndex: e.TxIndex, TxNum: txNum, Role: e.Role})
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil
	}

	firstExt := sort.Search(len(v.extents), func(i int) bool {
		b := v.extents[i].blocks
		return b[len(b)-1].BlockNum >= fromBlock
	})
	if firstExt >= len(v.extents) {
		return true, nil
	}
	lastExtExcl := sort.Search(len(v.extents), func(i int) bool {
		return v.extents[i].blocks[0].BlockNum > toBlock
	})
	if firstExt >= lastExtExcl {
		return true, nil
	}

	if !desc {
		for ei := firstExt; ei < lastExtExcl; ei++ {
			pe := &v.extents[ei]
			blocks := pe.blocks
			bi := sort.Search(len(blocks), func(i int) bool {
				return blocks[i].BlockNum >= fromBlock
			})
			for ; bi < len(blocks); bi++ {
				if blocks[bi].BlockNum > toBlock {
					return true, nil
				}
				cont, err := processMeta(pe, blocks[bi])
				if err != nil || !cont {
					return cont, err
				}
			}
		}
		return true, nil
	}
	for ei := lastExtExcl - 1; ei >= firstExt; ei-- {
		pe := &v.extents[ei]
		blocks := pe.blocks
		biEnd := sort.Search(len(blocks), func(i int) bool {
			return blocks[i].BlockNum > toBlock
		})
		for bi := biEnd - 1; bi >= 0; bi-- {
			if blocks[bi].BlockNum < fromBlock {
				return true, nil
			}
			cont, err := processMeta(pe, blocks[bi])
			if err != nil || !cont {
				return cont, err
			}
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
