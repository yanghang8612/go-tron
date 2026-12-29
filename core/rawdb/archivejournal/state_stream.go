package archivejournal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

func stateExtentFileName(seq, fromBlock uint64) string {
	return fmt.Sprintf("state-%012d-%010d.sjrn", seq, fromBlock)
}

func isStateExtentFileName(name string) bool {
	return strings.HasPrefix(name, "state-") && strings.HasSuffix(name, ".sjrn")
}

func parseStateExtentFileName(name string) (seq, fromBlock uint64, ok bool) {
	if !isStateExtentFileName(name) {
		return 0, 0, false
	}
	stem := strings.TrimSuffix(strings.TrimPrefix(name, "state-"), ".sjrn")
	parts := strings.Split(stem, "-")
	if len(parts) != 2 || len(parts[0]) == 0 || len(parts[1]) == 0 {
		return 0, 0, false
	}
	var err error
	seq, err = strconv.ParseUint(parts[0], 10, 64)
	if err != nil || seq == 0 {
		return 0, 0, false
	}
	fromBlock, err = strconv.ParseUint(parts[1], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return seq, fromBlock, true
}

// stateExtent represents one .sjrn file on disk or in memory.
// Write-side fields (written*) are touched ONLY under stateStream.writeMu.
// Published fields (published*) are written ONLY under stateStream.writeMu + stateStream.mu.Lock()
// and read under stateStream.mu.RLock().
type stateExtent struct {
	fs   journalFS
	path string
	file extentFile

	seq       uint64
	fromBlock uint64
	fromTxNum uint64

	// Writer-owned (guarded by stateStream.writeMu):
	writtenEndOff    uint64
	writtenDataEnd   uint64
	writtenToBlock   uint64
	writtenToTxNum   uint64
	writtenRecords   uint64
	writtenPrevBytes uint64
	writtenSealed    bool
	writtenBlockDir  []BlockMeta
	dirty            bool
	pendingFrames    []pendingStateFrame

	// Reader-visible published state (guarded by stateStream.mu):
	publishedBlocks    int
	publishedEndOff    uint64
	publishedDataEnd   uint64
	publishedToBlock   uint64
	publishedToTxNum   uint64
	publishedRecords   uint64
	publishedPrevBytes uint64
	publishedSealed    bool
	publishedFileBytes int64
	blockDir           []BlockMeta // append-only under mu.Lock(); readers slice [:publishedBlocks:publishedBlocks]
	detached           bool
	truncating         bool
	countedInBacklog   bool

	// Active & lazy sealed offset indexes (atomic for race-free concurrent RPC reads):
	activeIdxPtr   atomic.Pointer[activeStateIndex]
	sealedIdxMu    sync.Mutex
	sealedIdxPtr   atomic.Pointer[sealedStateIndex]
	sealedIdxTooLg atomic.Bool
	maxSealedIdxB  int64
	cacheTracker   *sealedIndexLRU

	// Bounded LRU of CRC32C-verified block frames for indexed RPC reads.
	frameCache validatedStateFrameCache

	refCount        atomic.Int64
	unlinkOnRelease atomic.Bool
}

type pendingStateFrame struct {
	meta  BlockMeta
	frame []byte // retained briefly until PublishAppended indexes it (if live-tip indexing active)
}

func (e *stateExtent) retain() { e.refCount.Add(1) }

func (e *stateExtent) release() error {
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
	if e.cacheTracker != nil {
		e.cacheTracker.remove(e)
	}
	e.activeIdxPtr.Store(nil)
	e.sealedIdxPtr.Store(nil)
	e.frameCache.clear()
	return errors.Join(closeErr, rmErr)
}

func (e *stateExtent) ensureSealedIndex(blocks []BlockMeta, recordCount uint64) (*sealedStateIndex, bool, error) {
	if s := e.sealedIdxPtr.Load(); s != nil {
		if e.cacheTracker != nil {
			e.cacheTracker.touch(e)
		}
		return s, true, nil
	}
	if e.maxSealedIdxB <= 0 || (e.cacheTracker != nil && e.cacheTracker.maxBytes <= 0) || e.sealedIdxTooLg.Load() {
		return nil, false, nil
	}
	e.sealedIdxMu.Lock()
	defer e.sealedIdxMu.Unlock()
	if s := e.sealedIdxPtr.Load(); s != nil {
		if e.cacheTracker != nil {
			e.cacheTracker.touch(e)
		}
		return s, true, nil
	}
	if e.sealedIdxTooLg.Load() {
		return nil, false, nil
	}
	built, ok, err := buildSealedStateIndexFromExtent(e.file, blocks, recordCount, e.maxSealedIdxB)
	if err != nil {
		return nil, false, err
	}
	if !ok {
		e.sealedIdxTooLg.Store(true)
		return nil, false, nil
	}
	if e.cacheTracker != nil {
		if !e.cacheTracker.register(e, built) {
			e.sealedIdxTooLg.Store(true)
			return nil, false, nil
		}
	} else {
		e.sealedIdxPtr.Store(built)
	}
	return built, true, nil
}

func (e *stateExtent) publishedMetaLocked() ExtentMeta {
	return ExtentMeta{
		Seq:              e.seq,
		Kind:             StreamState,
		FromBlock:        e.fromBlock,
		ToBlock:          e.publishedToBlock,
		FromTxNum:        e.fromTxNum,
		ToTxNum:          e.publishedToTxNum,
		RecordCount:      e.publishedRecords,
		LogicalPrevBytes: e.publishedPrevBytes,
		FileBytes:        e.publishedFileBytes,
		DataEndOff:       e.publishedDataEnd,
		Sealed:           e.publishedSealed,
		Path:             e.path,
	}
}

type stateStream struct {
	fs            journalFS
	dir           string
	bulkLimits    StateSealLimits
	liveTipLimits StateSealLimits
	activeIdxMax  int64
	maxSealedIdxB int64
	cacheTracker  *sealedIndexLRU
	syncActiveFn  func() bool

	writeMu                 sync.Mutex
	closed                  bool
	nextSeq                 uint64
	active                  *stateExtent
	dirtyExtents            []*stateExtent
	pendingSync             bool
	dirSyncNeeded           bool
	hasWritten              bool
	lastBlock               uint64
	lastEndTx               uint64
	hasBlockAnchor          bool
	anchorBlock             uint64
	publishedHasWritten     bool
	publishedLastBlock      uint64
	publishedLastEndTx      uint64
	publishedHasBlockAnchor bool
	publishedAnchorBlock    uint64

	mu             sync.RWMutex
	extents        []*stateExtent // ascending by Seq, all non-detached
	sealedBytesVal uint64
	sealedStepsVal uint64

	// Lock-free O(1) backlog atomics (ONLY published sealed extents).
	sealedBytes atomic.Uint64
	sealedSteps atomic.Uint64
}

func newStateStream(fs journalFS, dir string, cfg Config) (*stateStream, error) {
	if err := fs.ensureDir(dir); err != nil {
		return nil, err
	}
	maxSealed := cfg.MaxSealedIndexBytes
	if maxSealed == 0 {
		maxSealed = DefaultMaxSealedIndexBytes
	}
	var totalSealed int64
	if maxSealed > 0 {
		totalSealed = cfg.MaxTotalSealedIndexBytes
		if totalSealed == 0 {
			totalSealed = max(2*maxSealed, DefaultMaxTotalSealedIndexBytes)
		}
	}
	return &stateStream{
		fs:            fs,
		dir:           dir,
		bulkLimits:    cfg.BulkStateLimits,
		liveTipLimits: cfg.LiveTipStateLimits,
		activeIdxMax:  cfg.LiveTipActiveIndexMax,
		maxSealedIdxB: maxSealed,
		cacheTracker:  newSealedIndexLRU(totalSealed),
		syncActiveFn:  cfg.SyncActive,
		nextSeq:       1,
	}, nil
}

func (s *stateStream) isSyncing() bool {
	return s.syncActiveFn != nil && s.syncActiveFn()
}

func (s *stateStream) activeLimits() StateSealLimits {
	if s.isSyncing() {
		return s.bulkLimits
	}
	return s.liveTipLimits
}

func (s *stateStream) Backlog() (drainableBytes, readySteps uint64) {
	return s.sealedBytes.Load(), s.sealedSteps.Load()
}

func (s *stateStream) resetBacklogLocked() {
	s.sealedBytesVal = 0
	s.sealedStepsVal = 0
	s.sealedBytes.Store(0)
	s.sealedSteps.Store(0)
}

func (s *stateStream) addExtentToBacklogLocked(e *stateExtent) {
	if e == nil || !e.publishedSealed || e.detached || e.countedInBacklog {
		return
	}
	e.countedInBacklog = true
	s.sealedBytesVal += uint64(e.publishedFileBytes)
	s.sealedStepsVal++
	s.sealedBytes.Store(s.sealedBytesVal)
	s.sealedSteps.Store(s.sealedStepsVal)
}

func (s *stateStream) removeExtentFromBacklogLocked(e *stateExtent) {
	if e == nil || !e.countedInBacklog {
		return
	}
	e.countedInBacklog = false
	b := uint64(e.publishedFileBytes)
	if s.sealedBytesVal >= b {
		s.sealedBytesVal -= b
	} else {
		s.sealedBytesVal = 0
	}
	if s.sealedStepsVal > 0 {
		s.sealedStepsVal--
	}
	s.sealedBytes.Store(s.sealedBytesVal)
	s.sealedSteps.Store(s.sealedStepsVal)
}

func (s *stateStream) createExtentLocked(fromBlock, fromTxNum uint64) (*stateExtent, error) {
	seq := s.nextSeq
	path := filepath.Join(s.dir, stateExtentFileName(seq, fromBlock))
	f, err := s.fs.createFile(path)
	if err != nil {
		return nil, err
	}
	hdr := EncodeExtentHeader(ExtentHeader{
		Version:   FormatVersion,
		Kind:      StreamState,
		Seq:       seq,
		FromBlock: fromBlock,
		FromTxNum: fromTxNum,
	})
	if _, err := f.WriteAt(hdr[:], 0); err != nil {
		_ = f.Close()
		_ = s.fs.removeFile(path)
		return nil, err
	}
	s.nextSeq = seq + 1
	s.dirSyncNeeded = true

	var aIdx *activeStateIndex
	if !s.isSyncing() && s.activeIdxMax > 0 {
		aIdx = newActiveStateIndex(s.activeIdxMax)
	}
	ext := &stateExtent{
		fs:               s.fs,
		path:             path,
		file:             f,
		seq:              seq,
		fromBlock:        fromBlock,
		fromTxNum:        fromTxNum,
		writtenEndOff:    ExtentHeaderSize,
		writtenDataEnd:   ExtentHeaderSize,
		publishedEndOff:  ExtentHeaderSize,
		publishedDataEnd: ExtentHeaderSize,
		dirty:            true,
		maxSealedIdxB:    s.maxSealedIdxB,
		cacheTracker:     s.cacheTracker,
	}
	if aIdx != nil {
		ext.activeIdxPtr.Store(aIdx)
	}
	ext.refCount.Store(1)
	s.mu.Lock()
	s.extents = append(s.extents, ext)
	s.mu.Unlock()
	s.dirtyExtents = append(s.dirtyExtents, ext)
	s.active = ext
	return ext, nil
}

func (s *stateStream) markDirtyLocked(ext *stateExtent) {
	if ext.dirty {
		return
	}
	ext.dirty = true
	s.dirtyExtents = append(s.dirtyExtents, ext)
}

func computeFramePrevBytes(frame []byte) (uint64, error) {
	var sum uint64
	_, err := IterateStateFrameRows(0, frame, true, func(_ StateFrameHeader, row DecodedStateRow) (bool, error) {
		sum += uint64(row.PrevLen)
		return true, nil
	})
	return sum, err
}

type parsedStateFrame struct {
	hdr       StateFrameHeader
	prevBytes uint64
	raw       []byte
}

type stateWriteCheckpoint struct {
	active                   *stateExtent
	activeWrittenEndOff      uint64
	activeWrittenDataEnd     uint64
	activeWrittenToBlock     uint64
	activeWrittenToTxNum     uint64
	activeWrittenRecords     uint64
	activeWrittenPrevBytes   uint64
	activeWrittenBlockDirLen int
	activePendingFramesLen   int
	activeWrittenSealed      bool
	activeDirty              bool
	dirtyExtentsLen          int
	nextSeq                  uint64
	pendingSync              bool
	dirSyncNeeded            bool
	hasWritten               bool
	lastBlock                uint64
	lastEndTx                uint64
	hasBlockAnchor           bool
	anchorBlock              uint64
}

func (s *stateStream) snapshotWriteCheckpointLocked() stateWriteCheckpoint {
	cp := stateWriteCheckpoint{
		active:          s.active,
		dirtyExtentsLen: len(s.dirtyExtents),
		nextSeq:         s.nextSeq,
		pendingSync:     s.pendingSync,
		dirSyncNeeded:   s.dirSyncNeeded,
		hasWritten:      s.hasWritten,
		lastBlock:       s.lastBlock,
		lastEndTx:       s.lastEndTx,
		hasBlockAnchor:  s.hasBlockAnchor,
		anchorBlock:     s.anchorBlock,
	}
	if s.active != nil {
		cp.activeWrittenEndOff = s.active.writtenEndOff
		cp.activeWrittenDataEnd = s.active.writtenDataEnd
		cp.activeWrittenToBlock = s.active.writtenToBlock
		cp.activeWrittenToTxNum = s.active.writtenToTxNum
		cp.activeWrittenRecords = s.active.writtenRecords
		cp.activeWrittenPrevBytes = s.active.writtenPrevBytes
		cp.activeWrittenBlockDirLen = len(s.active.writtenBlockDir)
		cp.activePendingFramesLen = len(s.active.pendingFrames)
		cp.activeWrittenSealed = s.active.writtenSealed
		cp.activeDirty = s.active.dirty
	}
	return cp
}

func (s *stateStream) rollbackToCheckpointLocked(cp stateWriteCheckpoint) error {
	var created []*stateExtent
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
		cp.active.writtenPrevBytes = cp.activeWrittenPrevBytes
		if cp.activeWrittenBlockDirLen <= len(cp.active.writtenBlockDir) {
			cp.active.writtenBlockDir = cp.active.writtenBlockDir[:cp.activeWrittenBlockDirLen]
		}
		if cp.activePendingFramesLen <= len(cp.active.pendingFrames) {
			cp.active.pendingFrames = cp.active.pendingFrames[:cp.activePendingFramesLen]
		}
		cp.active.writtenSealed = cp.activeWrittenSealed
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
	s.hasBlockAnchor = cp.hasBlockAnchor
	s.anchorBlock = cp.anchorBlock
	if len(created) > 0 {
		err = errors.Join(err, s.fs.syncDir(s.dir))
	}
	return err
}

func (s *stateStream) rollbackUnpublishedLocked() error {
	if s.closed {
		return ErrJournalClosed
	}
	if len(s.dirtyExtents) == 0 && !s.pendingSync {
		return nil
	}

	var (
		toRemove []*stateExtent
		toRewind []*stateExtent
	)
	s.mu.Lock()
	dirtySet := make(map[*stateExtent]struct{}, len(s.dirtyExtents))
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
		pubPrevBytes := ext.publishedPrevBytes
		pubSealed := ext.publishedSealed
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
		ext.writtenPrevBytes = pubPrevBytes
		ext.writtenSealed = pubSealed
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
		s.hasBlockAnchor = s.publishedHasBlockAnchor
		s.anchorBlock = s.publishedAnchorBlock
	} else {
		lastExt := s.extents[len(s.extents)-1]
		s.hasWritten = true
		s.lastBlock = lastExt.publishedToBlock
		s.lastEndTx = lastExt.publishedToTxNum
		s.hasBlockAnchor = false
		s.anchorBlock = 0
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

func (s *stateStream) matchesUnpublishedTailLocked(parsed []parsedStateFrame) bool {
	if len(parsed) == 0 || len(s.dirtyExtents) == 0 {
		return false
	}
	type pendingRef struct {
		ext  *stateExtent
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
			bm.BeginTxNum != pf.hdr.BeginTxNum || bm.EndTxNum != pf.hdr.EndTxNum ||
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

func (s *stateStream) validateFramesOrIdempotentReplayLocked(frames [][]byte) ([]parsedStateFrame, bool, error) {
	if s.closed {
		return nil, false, ErrJournalClosed
	}
	parsed := make([]parsedStateFrame, len(frames))
	for i, raw := range frames {
		hdr, err := DecodeStateFrameHeader(raw)
		if err != nil {
			return nil, false, err
		}
		if len(raw) != StateFrameHeaderSize+int(hdr.PayloadLen) {
			return nil, false, fmt.Errorf("%w: state frame size %d != %d", ErrCorruptFrame, len(raw), StateFrameHeaderSize+int(hdr.PayloadLen))
		}
		if i > 0 {
			if hdr.BlockNum != parsed[i-1].hdr.BlockNum+1 {
				return nil, false, fmt.Errorf("%w: state block %d after %d", ErrNonMonotonicBlock, hdr.BlockNum, parsed[i-1].hdr.BlockNum)
			}
			if hdr.BeginTxNum <= parsed[i-1].hdr.EndTxNum {
				return nil, false, fmt.Errorf("%w: state beginTx %d <= prevEndTx %d at block %d", ErrNonMonotonicBlock, hdr.BeginTxNum, parsed[i-1].hdr.EndTxNum, hdr.BlockNum)
			}
		}
		pb, err := computeFramePrevBytes(raw)
		if err != nil {
			return nil, false, err
		}
		parsed[i] = parsedStateFrame{hdr: hdr, prevBytes: pb, raw: raw}
	}
	if s.hasWritten {
		if parsed[0].hdr.BlockNum <= s.lastBlock && s.matchesUnpublishedTailLocked(parsed) {
			return parsed, true, nil
		}
		if parsed[0].hdr.BlockNum != s.lastBlock+1 {
			return nil, false, fmt.Errorf("%w: state block %d after %d", ErrNonMonotonicBlock, parsed[0].hdr.BlockNum, s.lastBlock)
		}
		if parsed[0].hdr.BeginTxNum <= s.lastEndTx {
			return nil, false, fmt.Errorf("%w: state beginTx %d <= prevEndTx %d at block %d", ErrNonMonotonicBlock, parsed[0].hdr.BeginTxNum, s.lastEndTx, parsed[0].hdr.BlockNum)
		}
	} else if s.hasBlockAnchor {
		if parsed[0].hdr.BlockNum != s.anchorBlock+1 {
			return nil, false, fmt.Errorf("%w: state block %d after cold anchor %d", ErrNonMonotonicBlock, parsed[0].hdr.BlockNum, s.anchorBlock)
		}
	}
	return parsed, false, nil
}

func (s *stateStream) writeValidatedFramesLocked(parsed []parsedStateFrame) error {
	if len(parsed) == 0 {
		return nil
	}
	limits := s.activeLimits()
	wantLiveIndex := !s.isSyncing() && s.activeIdxMax > 0

	for _, pf := range parsed {
		ext := s.active
		if ext == nil {
			var err error
			ext, err = s.createExtentLocked(pf.hdr.BlockNum, pf.hdr.BeginTxNum)
			if err != nil {
				return err
			}
		} else {
			// Check whether adding this block would exceed limits on an already
			// non-empty extent; if so, seal BEFORE writing this block so each
			// extent obeys its multi-dimensional caps (single giant blocks still
			// fit atomically in a fresh extent and seal immediately after).
			if len(ext.writtenBlockDir) > 0 && s.wouldExceedSealLimits(ext, pf.hdr, pf.prevBytes, uint64(len(pf.raw)), limits) {
				if err := s.sealExtentWriteLocked(ext); err != nil {
					return err
				}
				var err error
				ext, err = s.createExtentLocked(pf.hdr.BlockNum, pf.hdr.BeginTxNum)
				if err != nil {
					return err
				}
			}
		}

		frameOff := ext.writtenEndOff
		if _, err := ext.file.WriteAt(pf.raw, int64(frameOff)); err != nil {
			return err
		}
		bm := BlockMeta{
			BlockNum:   pf.hdr.BlockNum,
			BlockHash:  pf.hdr.BlockHash,
			BeginTxNum: pf.hdr.BeginTxNum,
			EndTxNum:   pf.hdr.EndTxNum,
			FrameOff:   frameOff,
			FrameLen:   uint32(len(pf.raw)),
			RowCount:   pf.hdr.RowCount,
		}
		ext.writtenEndOff += uint64(len(pf.raw))
		ext.writtenDataEnd = ext.writtenEndOff
		ext.writtenToBlock = pf.hdr.BlockNum
		ext.writtenToTxNum = pf.hdr.EndTxNum
		ext.writtenRecords += uint64(pf.hdr.RowCount)
		ext.writtenPrevBytes += pf.prevBytes
		ext.writtenBlockDir = append(ext.writtenBlockDir, bm)

		var retained []byte
		if aIdx := ext.activeIdxPtr.Load(); aIdx != nil {
			if wantLiveIndex && !aIdx.isOverflowed() {
				retained = pf.raw
			} else {
				// SyncActive flipped false -> true mid-extent (or index already overflowed):
				// invalidate activeIdx immediately so neither live queries nor seal promotion
				// can ever expose a partial index missing subsequent blocks.
				aIdx.MarkOverflowed()
				ext.activeIdxPtr.Store(nil)
			}
		}
		ext.pendingFrames = append(ext.pendingFrames, pendingStateFrame{meta: bm, frame: retained})
		s.markDirtyLocked(ext)
		s.pendingSync = true
		s.hasWritten = true
		s.hasBlockAnchor = false
		s.anchorBlock = 0
		s.lastBlock = pf.hdr.BlockNum
		s.lastEndTx = pf.hdr.EndTxNum

		// Seal immediately if the extent has reached/exceeded any limit.
		if s.reachedSealLimits(ext, limits) {
			if err := s.sealExtentWriteLocked(ext); err != nil {
				return err
			}
		}
	}
	return nil
}

// AppendFrames validates and writes a contiguous sequence of encoded GTSF block
// frames to disk (without syncing or publishing yet).
func (s *stateStream) AppendFrames(frames [][]byte) error {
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

func (s *stateStream) wouldExceedSealLimits(ext *stateExtent, nextHdr StateFrameHeader, nextPrevBytes, nextFrameLen uint64, lim StateSealLimits) bool {
	nextBlocks := uint64(len(ext.writtenBlockDir)) + 1
	if lim.MaxBlocks > 0 && nextBlocks > lim.MaxBlocks {
		return true
	}
	nextTxSpan := nextHdr.EndTxNum - ext.fromTxNum + 1
	if lim.MaxTxNums > 0 && nextTxSpan > lim.MaxTxNums {
		return true
	}
	if lim.MaxLogicalPrevBytes > 0 && ext.writtenPrevBytes+nextPrevBytes > lim.MaxLogicalPrevBytes {
		return true
	}
	if lim.MaxRecords > 0 && ext.writtenRecords+uint64(nextHdr.RowCount) > lim.MaxRecords {
		return true
	}
	if lim.MaxFileBytes > 0 && int64(ext.writtenEndOff+nextFrameLen) > lim.MaxFileBytes {
		return true
	}
	return false
}

func (s *stateStream) reachedSealLimits(ext *stateExtent, lim StateSealLimits) bool {
	if len(ext.writtenBlockDir) == 0 {
		return false
	}
	if lim.MaxBlocks > 0 && uint64(len(ext.writtenBlockDir)) >= lim.MaxBlocks {
		return true
	}
	if lim.MaxTxNums > 0 && ext.writtenToTxNum-ext.fromTxNum+1 >= lim.MaxTxNums {
		return true
	}
	if lim.MaxLogicalPrevBytes > 0 && ext.writtenPrevBytes >= lim.MaxLogicalPrevBytes {
		return true
	}
	if lim.MaxRecords > 0 && ext.writtenRecords >= lim.MaxRecords {
		return true
	}
	if lim.MaxFileBytes > 0 && int64(ext.writtenEndOff) >= lim.MaxFileBytes {
		return true
	}
	return false
}

// sealExtentWriteLocked appends BlockDir + 64B SealedFooter to ext without
// renaming the file so open reader FDs remain race-free. Caller holds writeMu.
func (s *stateStream) sealExtentWriteLocked(ext *stateExtent) error {
	if ext == nil || ext.writtenSealed || len(ext.writtenBlockDir) == 0 {
		return nil
	}
	blockDirOff := ext.writtenEndOff
	dirBytes, dirCRC := EncodeBlockDir(ext.writtenBlockDir)
	if _, err := ext.file.WriteAt(dirBytes, int64(blockDirOff)); err != nil {
		return err
	}
	footer := EncodeExtentFooter(ExtentFooter{
		ToBlock:          ext.writtenToBlock,
		ToTxNum:          ext.writtenToTxNum,
		RecordCount:      ext.writtenRecords,
		LogicalPrevBytes: ext.writtenPrevBytes,
		BlockDirOff:      blockDirOff,
		BlockCount:       uint32(len(ext.writtenBlockDir)),
		BlockDirCRC32C:   dirCRC,
	})
	footerOff := blockDirOff + uint64(len(dirBytes))
	if _, err := ext.file.WriteAt(footer[:], int64(footerOff)); err != nil {
		return err
	}
	ext.writtenDataEnd = blockDirOff
	ext.writtenEndOff = footerOff + ExtentFooterSize
	ext.writtenSealed = true
	s.markDirtyLocked(ext)
	s.pendingSync = true
	if s.active == ext {
		s.active = nil
	}
	return nil
}

// Sync durably fdatasyncs every dirty extent (closing write FDs of newly-sealed
// extents after sync) and fsyncs the state journal directory whenever any new
// extent file was created. Strictly precedes chaindata/ Pebble batch commit.
func (s *stateStream) Sync() error {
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

// PublishAppended promotes synced writes into reader-visible state, updates
// active/sealed indexes, and refreshes lock-free backlog counters.
func (s *stateStream) PublishAppended() error {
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

	// Update active/sealed indexes outside s.mu so readers aren't blocked.
	for _, ext := range s.dirtyExtents {
		if aIdx := ext.activeIdxPtr.Load(); aIdx != nil {
			if aIdx.isOverflowed() {
				ext.activeIdxPtr.Store(nil)
				continue
			}
			incomplete := false
			for _, pf := range ext.pendingFrames {
				if len(pf.frame) == 0 {
					if pf.meta.RowCount > 0 {
						incomplete = true
						break
					}
					continue
				}
				ov, err := aIdx.IndexFrame(pf.meta.FrameOff, pf.frame)
				if err != nil || ov {
					incomplete = true
					break
				}
			}
			if incomplete {
				aIdx.MarkOverflowed()
				ext.activeIdxPtr.Store(nil)
			} else if ext.writtenSealed {
				if s.maxSealedIdxB > 0 {
					if promoted := aIdx.PromoteToSealed(); promoted != nil {
						if s.cacheTracker != nil {
							if !s.cacheTracker.register(ext, promoted) {
								ext.sealedIdxTooLg.Store(true)
							}
						} else {
							ext.sealedIdxPtr.Store(promoted)
						}
					}
				}
				ext.activeIdxPtr.Store(nil)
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
		ext.publishedPrevBytes = ext.writtenPrevBytes
		ext.publishedSealed = ext.writtenSealed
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
	s.publishedHasBlockAnchor = s.hasBlockAnchor
	s.publishedAnchorBlock = s.anchorBlock
	s.mu.Unlock()
	return nil
}

// SealActiveIfNonEmpty explicitly seals the current active state extent (for
// live-tip micro-V7 cold seals), syncs, publishes, and returns a pinned handle.
func (s *stateStream) SealActiveIfNonEmpty() (*ExtentHandle, bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return nil, false, ErrJournalClosed
	}
	if s.pendingSync || len(s.dirtyExtents) > 0 {
		return nil, false, ErrUnpublishedPending
	}
	ext := s.active
	if ext == nil || len(ext.writtenBlockDir) == 0 {
		return nil, false, nil
	}
	if err := s.sealExtentWriteLocked(ext); err != nil {
		return nil, false, err
	}
	if err := ext.file.Sync(); err != nil {
		return nil, false, err
	}
	if err := ext.file.CloseWrite(); err != nil {
		return nil, false, err
	}
	if err := ext.file.MarkSealed(); err != nil {
		return nil, false, err
	}
	if s.dirSyncNeeded {
		if err := s.fs.syncDir(s.dir); err != nil {
			return nil, false, err
		}
		s.dirSyncNeeded = false
	}
	s.pendingSync = false

	if aIdx := ext.activeIdxPtr.Load(); aIdx != nil && !aIdx.isOverflowed() {
		if s.maxSealedIdxB > 0 {
			if promoted := aIdx.PromoteToSealed(); promoted != nil {
				if s.cacheTracker != nil {
					if !s.cacheTracker.register(ext, promoted) {
						ext.sealedIdxTooLg.Store(true)
					}
				} else {
					ext.sealedIdxPtr.Store(promoted)
				}
			}
		}
		ext.activeIdxPtr.Store(nil)
	}

	s.mu.Lock()
	ext.publishedEndOff = ext.writtenEndOff
	ext.publishedDataEnd = ext.writtenDataEnd
	ext.publishedSealed = true
	ext.publishedFileBytes = int64(ext.writtenEndOff)
	ext.writtenBlockDir = nil
	ext.dirty = false
	for i := range s.dirtyExtents {
		s.dirtyExtents[i] = nil
	}
	s.dirtyExtents = s.dirtyExtents[:0]
	s.addExtentToBacklogLocked(ext)
	ext.retain()
	handle := newStateExtentHandleLocked(ext)
	s.mu.Unlock()
	return handle, true, nil
}

func newStateExtentHandleLocked(ext *stateExtent) *ExtentHandle {
	blocks := ext.blockDir[:ext.publishedBlocks:ext.publishedBlocks]
	return &ExtentHandle{
		meta:     ext.publishedMetaLocked(),
		file:     ext.file,
		blockDir: blocks,
		release:  ext.release,
	}
}

// NextSealedExtent returns a refcount-pinned handle to the oldest published
// sealed uncoldified state extent. Caller must call handle.Release().
func (s *stateStream) NextSealedExtent() (*ExtentHandle, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, ext := range s.extents {
		if ext.detached || !ext.publishedSealed {
			continue
		}
		ext.retain()
		return newStateExtentHandleLocked(ext), true
	}
	return nil, false
}

// SealedExtents returns pinned handles to all published sealed state extents in order.
func (s *stateStream) SealedExtents() []*ExtentHandle {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var out []*ExtentHandle
	for _, ext := range s.extents {
		if ext.detached || !ext.publishedSealed {
			continue
		}
		ext.retain()
		out = append(out, newStateExtentHandleLocked(ext))
	}
	return out
}

// ReclaimUpTo detaches every published sealed state extent with ToBlock <= toBlock
// and releases its base refcount (deferred os.Remove once all active readers finish).
func (s *stateStream) ReclaimUpTo(toBlock uint64) (removed int, bytesFreed uint64, err error) {
	s.mu.Lock()
	var detached []*stateExtent
	kept := s.extents[:0]
	for _, ext := range s.extents {
		if ext.publishedSealed && !ext.truncating && ext.publishedToBlock <= toBlock {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			s.removeExtentFromBacklogLocked(ext)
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
	return removed, bytesFreed, err
}

func (s *stateStream) Close() error {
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
		ext.countedInBacklog = false
	}
	s.resetBacklogLocked()
	s.mu.Unlock()

	var err error
	for _, ext := range all {
		err = errors.Join(err, ext.release())
	}
	return err
}

// --- Pinned State Read View ---

type pinnedStateExtent struct {
	extent      *stateExtent
	fullBlocks  []BlockMeta // full published block directory (untrimmed) for lazy sealed-index builds
	blocks      []BlockMeta // immutable slice bounded to <= maxBlock at pin time
	recordCount uint64
	sealed      bool
}

// StateView is a refcount-pinned, race-free read view over published StateJournal
// extents <= maxBlock. Calling Close() releases all pinned extents.
type StateView struct {
	maxBlock uint64
	extents  []pinnedStateExtent
	closed   atomic.Bool
}

func (s *stateStream) PinView(maxBlock uint64) (*StateView, func()) {
	s.mu.RLock()
	var pinned []pinnedStateExtent
	for _, ext := range s.extents {
		if ext.detached || ext.publishedBlocks == 0 || ext.fromBlock > maxBlock {
			continue
		}
		fullBlocks := ext.blockDir[:ext.publishedBlocks:ext.publishedBlocks]
		blocks := fullBlocks
		if blocks[len(blocks)-1].BlockNum > maxBlock {
			// Binary search exclusive cutoff > maxBlock.
			cut := sort.Search(len(blocks), func(i int) bool {
				return blocks[i].BlockNum > maxBlock
			})
			if cut == 0 {
				continue
			}
			blocks = blocks[:cut:cut]
		}
		ext.retain()
		pinned = append(pinned, pinnedStateExtent{
			extent:      ext,
			fullBlocks:  fullBlocks,
			blocks:      blocks,
			recordCount: ext.publishedRecords,
			sealed:      ext.publishedSealed,
		})
	}
	s.mu.RUnlock()

	v := &StateView{maxBlock: maxBlock, extents: pinned}
	return v, v.Close
}

func (v *StateView) Close() {
	if v == nil || !v.closed.CompareAndSwap(false, true) {
		return
	}
	for _, pe := range v.extents {
		_ = pe.extent.release()
	}
	v.extents = nil
}

// Bounds returns the inclusive block range covered by this pinned view.
func (v *StateView) Bounds() (fromBlock, toBlock uint64, ok bool) {
	if v == nil || len(v.extents) == 0 {
		return 0, 0, false
	}
	first := v.extents[0].blocks[0].BlockNum
	lastExt := v.extents[len(v.extents)-1]
	last := lastExt.blocks[len(lastExt.blocks)-1].BlockNum
	return first, last, true
}

func (v *StateView) findExtentForBlock(blockNum uint64) (*pinnedStateExtent, BlockMeta, bool) {
	if v == nil || len(v.extents) == 0 || blockNum > v.maxBlock {
		return nil, BlockMeta{}, false
	}
	i := sort.Search(len(v.extents), func(i int) bool {
		b := v.extents[i].blocks
		return b[len(b)-1].BlockNum >= blockNum
	})
	if i >= len(v.extents) {
		return nil, BlockMeta{}, false
	}
	pe := &v.extents[i]
	bm, ok := findBlockMeta(pe.blocks, blockNum)
	if !ok {
		return nil, BlockMeta{}, false
	}
	return pe, bm, true
}

// ReadStateTxRange resolves blockNum's StateTxRange in O(log E + log B) from RAM.
func (v *StateView) ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if v == nil || v.closed.Load() {
		return nil, false, nil
	}
	_, bm, ok := v.findExtentForBlock(blockNum)
	if !ok {
		return nil, false, nil
	}
	return &rawdb.StateTxRange{
		BlockNum:   bm.BlockNum,
		BlockHash:  bm.BlockHash,
		BeginTxNum: bm.BeginTxNum,
		EndTxNum:   bm.EndTxNum,
	}, true, nil
}

// IterateBlockChanges reads one block's complete StateDomainChange rows in
// canonical order via a single pread (used by RestartSyncFromHeight unwind).
func (v *StateView) IterateBlockChanges(blockNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if v == nil || v.closed.Load() {
		return ErrJournalClosed
	}
	pe, bm, ok := v.findExtentForBlock(blockNum)
	if !ok {
		return fmt.Errorf("%w: block %d not in pinned state view", ErrCoverageGap, blockNum)
	}
	if bm.RowCount == 0 {
		return nil
	}
	frame := make([]byte, bm.FrameLen)
	if _, err := pe.extent.file.ReadAt(frame, int64(bm.FrameOff)); err != nil {
		return err
	}
	_, err := IterateStateFrameRows(bm.FrameOff, frame, true, func(hdr StateFrameHeader, row DecodedStateRow) (bool, error) {
		if !matchesStateBlockMeta(hdr, bm) {
			return false, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
		}
		ch, err := row.ToStateDomainChange(hdr)
		if err != nil {
			return false, err
		}
		return fn(ch)
	})
	return err
}

// ReadFirstChangeAfter finds the earliest mutation for raw V7 logicalKey with
// TxNum strictly in (afterTxNum, headTxNum] across this pinned view.
func (v *StateView) ReadFirstChangeAfter(ctx context.Context, logicalKey []byte, afterTxNum, headTxNum uint64) (*rawdb.StateDomainChange, error) {
	if v == nil || len(v.extents) == 0 || afterTxNum >= headTxNum || len(logicalKey) == 0 {
		return nil, nil
	}
	if v.closed.Load() {
		return nil, ErrJournalClosed
	}
	kh := HashLogicalKey(logicalKey)
	for i := range v.extents {
		pe := &v.extents[i]
		ch, err := queryExtentFirstByKey(ctx, pe, 0, v.maxBlock, afterTxNum, headTxNum, logicalKey, kh)
		if err != nil {
			return nil, err
		}
		if ch != nil {
			return ch, nil
		}
	}
	return nil, nil
}

// FirstChangeByKey returns the earliest mutation in blocks (fromBlock, toBlock]
// and txNums (targetTxNum, headTxNum] for one logical key.
func (v *StateView) FirstChangeByKey(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	flatDomain rawdb.StateFlatDomain,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
) (*rawdb.StateDomainChange, error) {
	if v == nil || len(v.extents) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil, nil
	}
	if v.closed.Load() {
		return nil, ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	minBlock := fromBlock + 1
	logicalKey := EncodeLogicalKey(flatDomain, owner, generation, domain, key)
	kh := HashLogicalKey(logicalKey)
	for i := range v.extents {
		pe := &v.extents[i]
		ch, err := queryExtentFirstByKey(ctx, pe, minBlock, toBlock, targetTxNum, headTxNum, logicalKey, kh)
		if err != nil {
			return nil, err
		}
		if ch != nil {
			return ch, nil
		}
	}
	return nil, nil
}

// FirstChangesByKeys batch-resolves earliest mutations for many KVLatest keys.
func (v *StateView) FirstChangesByKeys(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	keys [][]byte,
) (map[string]*rawdb.StateDomainChange, error) {
	out := make(map[string]*rawdb.StateDomainChange)
	if v == nil || len(v.extents) == 0 || len(keys) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if v.closed.Load() {
		return nil, ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	remaining := make([]pendingStateKey, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		ks := string(k)
		if _, dup := seen[ks]; dup {
			continue
		}
		seen[ks] = struct{}{}
		lk := EncodeLogicalKey(rawdb.StateFlatDomainKVLatest, owner, generation, domain, k)
		remaining = append(remaining, pendingStateKey{keyStr: ks, logicalKey: lk, hash: HashLogicalKey(lk)})
	}
	minBlock := fromBlock + 1
	for i := range v.extents {
		if len(remaining) == 0 {
			break
		}
		var err error
		remaining, err = queryExtentFirstByKeys(ctx, &v.extents[i], minBlock, toBlock, targetTxNum, headTxNum, remaining, out)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// FirstChangesByPrefix returns the earliest mutation per distinct key matching
// (owner, generation, domain, prefix) in blocks (fromBlock, toBlock] and txNums (targetTxNum, headTxNum].
func (v *StateView) FirstChangesByPrefix(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	prefix []byte,
	skipKey func(key []byte) bool,
) (map[string]*rawdb.StateDomainChange, error) {
	out := make(map[string]*rawdb.StateDomainChange)
	if v == nil || len(v.extents) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if v.closed.Load() {
		return nil, ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	minBlock := fromBlock + 1
	wantPrefix := AppendLogicalKVPrefix(nil, owner, generation, domain, prefix)
	ownerID := owner.AccountID()
	for i := range v.extents {
		pe := &v.extents[i]
		err := queryExtentOwnerRows(ctx, pe, minBlock, toBlock, targetTxNum, headTxNum, ownerID, func(loc stateRowLoc, logicalKey []byte, vctx verifiedLocContext) (bool, error) {
			if !bytes.HasPrefix(logicalKey, wantPrefix) {
				return true, nil
			}
			flat, rowOwner, rowGen, rowDom, rowKey, err := DecodeLogicalKey(logicalKey)
			if err != nil {
				return false, err
			}
			ks := string(rowKey)
			if _, exists := out[ks]; exists {
				return true, nil
			}
			if skipKey != nil && skipKey(rowKey) {
				return true, nil
			}
			ch, err := readChangeFromVerifiedLoc(vctx, loc, flat, rowOwner, rowGen, rowDom, rowKey)
			if err != nil {
				return false, err
			}
			out[ks] = ch
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// FirstChangesByDomains returns the earliest mutation per (domain, key) for
// an owner/generation across a set of split account KV domains.
func (v *StateView) FirstChangesByDomains(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domains []kvdomains.KVDomain,
	skipKey func(d kvdomains.KVDomain, key []byte) bool,
) (map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, error) {
	out := make(map[kvdomains.KVDomain]map[string]*rawdb.StateDomainChange, len(domains))
	if v == nil || len(v.extents) == 0 || len(domains) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return out, nil
	}
	if v.closed.Load() {
		return nil, ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	wantDom := make(map[kvdomains.KVDomain]struct{}, len(domains))
	for _, d := range domains {
		wantDom[d] = struct{}{}
	}
	minBlock := fromBlock + 1
	ownerID := owner.AccountID()
	for i := range v.extents {
		pe := &v.extents[i]
		err := queryExtentOwnerRows(ctx, pe, minBlock, toBlock, targetTxNum, headTxNum, ownerID, func(loc stateRowLoc, logicalKey []byte, vctx verifiedLocContext) (bool, error) {
			if len(logicalKey) < 1+common.AccountIDLength+10 || rawdb.StateFlatDomain(logicalKey[0]) != rawdb.StateFlatDomainKVLatest {
				return true, nil
			}
			flat, rowOwner, rowGen, rowDom, rowKey, err := DecodeLogicalKey(logicalKey)
			if err != nil {
				return false, err
			}
			if rowGen != generation {
				return true, nil
			}
			if _, ok := wantDom[rowDom]; !ok {
				return true, nil
			}
			byKey := out[rowDom]
			ks := string(rowKey)
			if byKey != nil {
				if _, exists := byKey[ks]; exists {
					return true, nil
				}
			}
			if skipKey != nil && skipKey(rowDom, rowKey) {
				return true, nil
			}
			ch, err := readChangeFromVerifiedLoc(vctx, loc, flat, rowOwner, rowGen, rowDom, rowKey)
			if err != nil {
				return false, err
			}
			if byKey == nil {
				byKey = make(map[string]*rawdb.StateDomainChange)
				out[rowDom] = byKey
			}
			byKey[ks] = ch
			return true, nil
		})
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// IterateChangesByKey streams all matching mutations for one exact logical key
// in chronological order (used by generation-reset rollback paths).
func (v *StateView) IterateChangesByKey(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	flatDomain rawdb.StateFlatDomain,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if v == nil || len(v.extents) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil
	}
	if v.closed.Load() {
		return ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	minBlock := fromBlock + 1
	wantKey := EncodeLogicalKey(flatDomain, owner, generation, domain, key)
	kh := HashLogicalKey(wantKey)
	for i := range v.extents {
		pe := &v.extents[i]
		stopped := false
		err := queryExtentKeyRows(ctx, pe, minBlock, toBlock, targetTxNum, headTxNum, wantKey, kh, func(ch *rawdb.StateDomainChange) (bool, error) {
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

// IterateChangesByPrefix streams all matching mutations for (owner, gen, domain, prefix)
// in chronological order.
func (v *StateView) IterateChangesByPrefix(
	ctx context.Context,
	fromBlock, toBlock, targetTxNum, headTxNum uint64,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	prefix []byte,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if v == nil || len(v.extents) == 0 || targetTxNum >= headTxNum || fromBlock >= toBlock {
		return nil
	}
	if v.closed.Load() {
		return ErrJournalClosed
	}
	if toBlock > v.maxBlock {
		toBlock = v.maxBlock
	}
	minBlock := fromBlock + 1
	wantPrefix := AppendLogicalKVPrefix(nil, owner, generation, domain, prefix)
	ownerID := owner.AccountID()
	for i := range v.extents {
		pe := &v.extents[i]
		stopped := false
		err := queryExtentOwnerRows(ctx, pe, minBlock, toBlock, targetTxNum, headTxNum, ownerID, func(loc stateRowLoc, logicalKey []byte, vctx verifiedLocContext) (bool, error) {
			if !bytes.HasPrefix(logicalKey, wantPrefix) {
				return true, nil
			}
			flat, rowOwner, rowGen, rowDom, rowKey, err := DecodeLogicalKey(logicalKey)
			if err != nil {
				return false, err
			}
			ch, err := readChangeFromVerifiedLoc(vctx, loc, flat, rowOwner, rowGen, rowDom, rowKey)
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

// Ensure ExtentHandle helper types compile cleanly with state_stream.go.
var _ io.ReaderAt = (*diskExtentFile)(nil)
var _ *os.File = (*ExtentHandle)(nil).File()
