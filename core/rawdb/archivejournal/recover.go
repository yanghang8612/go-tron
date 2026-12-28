package archivejournal

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

// validateSealedBlockDir verifies every structural invariant of a sealed
// extent's BlockDir against its ExtentHeader and ExtentFooter before trusting
// it on recovery.
func validateSealedBlockDir(hdr ExtentHeader, footer ExtentFooter, blocks []BlockMeta, frameHeaderSize uint32, isState bool) error {
	if len(blocks) == 0 || uint32(len(blocks)) != footer.BlockCount {
		return fmt.Errorf("%w: block dir count %d != footer %d", ErrCorruptBlockDir, len(blocks), footer.BlockCount)
	}
	if blocks[0].BlockNum != hdr.FromBlock || blocks[len(blocks)-1].BlockNum != footer.ToBlock {
		return fmt.Errorf("%w: block dir bounds [%d,%d] mismatch header/footer [%d,%d]", ErrCorruptBlockDir, blocks[0].BlockNum, blocks[len(blocks)-1].BlockNum, hdr.FromBlock, footer.ToBlock)
	}
	if blocks[0].BeginTxNum != hdr.FromTxNum {
		return fmt.Errorf("%w: block dir BeginTxNum %d != header FromTxNum %d", ErrCorruptBlockDir, blocks[0].BeginTxNum, hdr.FromTxNum)
	}
	var (
		expectedOff uint64 = ExtentHeaderSize
		rowSum      uint64
		maxEndTx    = hdr.FromTxNum
	)
	for i, bm := range blocks {
		if bm.FrameOff < ExtentHeaderSize || bm.FrameLen < frameHeaderSize {
			return fmt.Errorf("%w: invalid frame bounds at block %d (off=%d len=%d)", ErrCorruptBlockDir, bm.BlockNum, bm.FrameOff, bm.FrameLen)
		}
		if bm.FrameOff != expectedOff {
			return fmt.Errorf("%w: non-contiguous frame offset %d (want %d) at block %d", ErrCorruptBlockDir, bm.FrameOff, expectedOff, bm.BlockNum)
		}
		if bm.FrameOff > footer.BlockDirOff || uint64(bm.FrameLen) > footer.BlockDirOff-bm.FrameOff {
			return fmt.Errorf("%w: frame [%d,+%d) exceeds BlockDirOff %d at block %d", ErrCorruptBlockDir, bm.FrameOff, bm.FrameLen, footer.BlockDirOff, bm.BlockNum)
		}
		if isState && i > 0 && bm.BeginTxNum <= blocks[i-1].EndTxNum {
			return fmt.Errorf("%w: non-monotonic state tx range at block %d (%d <= %d)", ErrCorruptBlockDir, bm.BlockNum, bm.BeginTxNum, blocks[i-1].EndTxNum)
		}
		if !isState && i > 0 {
			if blocks[i-1].RowCount > 0 && bm.BeginTxNum <= blocks[i-1].EndTxNum {
				return fmt.Errorf("%w: non-monotonic calltrace tx range at block %d (%d <= %d)", ErrCorruptBlockDir, bm.BlockNum, bm.BeginTxNum, blocks[i-1].EndTxNum)
			}
			if blocks[i-1].RowCount == 0 && bm.BeginTxNum < blocks[i-1].EndTxNum {
				return fmt.Errorf("%w: regressed calltrace tx range at block %d (%d < %d)", ErrCorruptBlockDir, bm.BlockNum, bm.BeginTxNum, blocks[i-1].EndTxNum)
			}
		}
		if bm.EndTxNum > maxEndTx {
			maxEndTx = bm.EndTxNum
		}
		expectedOff = bm.FrameOff + uint64(bm.FrameLen)
		rowSum += uint64(bm.RowCount)
	}
	if expectedOff != footer.BlockDirOff {
		return fmt.Errorf("%w: last frame end %d != BlockDirOff %d", ErrCorruptBlockDir, expectedOff, footer.BlockDirOff)
	}
	if isState {
		if blocks[len(blocks)-1].EndTxNum != footer.ToTxNum {
			return fmt.Errorf("%w: last block EndTxNum %d != footer ToTxNum %d", ErrCorruptBlockDir, blocks[len(blocks)-1].EndTxNum, footer.ToTxNum)
		}
		if rowSum != footer.RecordCount {
			return fmt.Errorf("%w: state row sum %d != footer RecordCount %d", ErrCorruptBlockDir, rowSum, footer.RecordCount)
		}
	} else {
		if maxEndTx != footer.ToTxNum {
			return fmt.Errorf("%w: calltrace max EndTxNum %d != footer ToTxNum %d", ErrCorruptBlockDir, maxEndTx, footer.ToTxNum)
		}
		if uint64(len(blocks)) != footer.RecordCount {
			return fmt.Errorf("%w: calltrace block count %d != footer RecordCount %d", ErrCorruptBlockDir, len(blocks), footer.RecordCount)
		}
	}
	return nil
}

type discoveredExtent struct {
	name string
	path string
	size int64
	hdr  ExtentHeader
}

// recoverStateStream validates existing .sjrn files, unlinks extents <= coldCovered
// or strictly > durableHeadNum, ftruncates any torn/over-head tail to durableHeadNum,
// verifies gap-free coverage in (coldCovered, durableHeadNum], and rebuilds live-tip
// active indexing.
func (s *stateStream) Recover(durableHeadNum, coldCovered uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}

	// Release any previously opened in-memory extent handles first.
	s.mu.Lock()
	prev := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	s.pendingSync = false
	s.dirSyncNeeded = false
	s.hasWritten = false
	s.lastBlock = 0
	s.lastEndTx = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	for _, e := range prev {
		e.detached = true
		e.countedInBacklog = false
	}
	s.resetBacklogLocked()
	s.mu.Unlock()
	for _, e := range prev {
		_ = e.release()
	}

	names, err := s.fs.listFiles(s.dir)
	if err != nil {
		return err
	}

	var (
		found        []discoveredExtent
		unlinkedAny  bool
		maxSeq       uint64
		partialFiles []string
	)

	for _, name := range names {
		if !isStateExtentFileName(name) {
			continue
		}
		path := filepath.Join(s.dir, name)
		f, err := s.fs.openFile(path, false)
		if err != nil {
			return err
		}
		sz, err := f.StatSize()
		if err != nil {
			_ = f.Close()
			return err
		}
		if sz < ExtentHeaderSize {
			_ = f.Close()
			if sz == 0 {
				// 0-byte stub from power loss immediately after O_CREATE: defer
				// decision until we check whether [coldCovered+1..durableHeadNum]
				// is completely covered by valid extents.
				partialFiles = append(partialFiles, path)
				continue
			}
			return fmt.Errorf("%w: %s truncated header (%d bytes)", ErrCorruptHeader, name, sz)
		}
		var hdrRaw [ExtentHeaderSize]byte
		if _, err := f.ReadAt(hdrRaw[:], 0); err != nil {
			_ = f.Close()
			return fmt.Errorf("%w: read %s header: %w", ErrCorruptHeader, name, err)
		}
		_ = f.Close()
		hdr, err := DecodeExtentHeader(hdrRaw[:])
		if err != nil || hdr.Kind != StreamState {
			if err == nil {
				err = fmt.Errorf("%w: unexpected stream kind %s in %s", ErrCorruptHeader, hdr.Kind, name)
			}
			return fmt.Errorf("%s: %w", name, err)
		}
		if hdr.Seq > maxSeq {
			maxSeq = hdr.Seq
		}
		found = append(found, discoveredExtent{name: name, path: path, size: sz, hdr: hdr})
	}

	slices.SortFunc(found, func(a, b discoveredExtent) int {
		return cmp.Compare(a.hdr.Seq, b.hdr.Seq)
	})

	var retained []*stateExtent
	releaseRetained := func() {
		for _, e := range retained {
			_ = e.release()
		}
	}

	for idx := range found {
		d := &found[idx]
		// Entire extent strictly above durableHeadNum: orphan from crash after
		// journal.Sync() before chaindata commit -> O(1) unlink.
		if d.hdr.FromBlock > durableHeadNum {
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}

		rf, err := s.fs.openFile(d.path, false)
		if err != nil {
			releaseRetained()
			return err
		}

		// Try O(1) sealed footer validation first when file is large enough.
		sealedOK := false
		var footer ExtentFooter
		if d.size >= ExtentHeaderSize+ExtentFooterSize {
			var ftrRaw [ExtentFooterSize]byte
			if _, err := rf.ReadAt(ftrRaw[:], d.size-ExtentFooterSize); err == nil {
				if bytes.Equal(ftrRaw[0:8], SealedFooterMagic[:]) {
					parsedFtr, ftrErr := DecodeExtentFooter(ftrRaw[:])
					if ftrErr != nil {
						_ = rf.Close()
						releaseRetained()
						return fmt.Errorf("%s: %w", d.name, ftrErr)
					}
					if parsedFtr.BlockCount == 0 || parsedFtr.BlockDirOff < ExtentHeaderSize ||
						parsedFtr.BlockDirOff+uint64(parsedFtr.BlockCount)*BlockDirEntrySize+ExtentFooterSize != uint64(d.size) {
						_ = rf.Close()
						releaseRetained()
						return fmt.Errorf("%s: %w: invalid blockDir bounds", d.name, ErrCorruptFooter)
					}
					footer = parsedFtr
					sealedOK = true
				}
			}
		}

		if sealedOK && footer.ToBlock <= durableHeadNum {
			// Sealed extent completely <= durableHeadNum.
			if coldCovered > 0 && footer.ToBlock <= coldCovered {
				// Already published to manifest.json -> O(1) unlink!
				_ = rf.Close()
				if err := s.fs.removeFile(d.path); err != nil {
					releaseRetained()
					return err
				}
				unlinkedAny = true
				continue
			}
			dirLen := uint64(footer.BlockCount) * BlockDirEntrySize
			dirRaw := make([]byte, dirLen)
			if _, err := rf.ReadAt(dirRaw, int64(footer.BlockDirOff)); err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%w: read block dir in %s: %w", ErrCorruptBlockDir, d.name, err)
			}
			blocks, err := DecodeBlockDir(dirRaw, footer.BlockCount, footer.BlockDirCRC32C)
			if err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%s: %w", d.name, err)
			}
			if err := validateSealedBlockDir(d.hdr, footer, blocks, StateFrameHeaderSize, true); err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%s: %w", d.name, err)
			}
			if err := rf.MarkSealed(); err != nil {
				_ = rf.Close()
				releaseRetained()
				return err
			}
			ext := &stateExtent{
				fs:                 s.fs,
				path:               d.path,
				file:               rf,
				seq:                d.hdr.Seq,
				fromBlock:          d.hdr.FromBlock,
				fromTxNum:          d.hdr.FromTxNum,
				writtenEndOff:      uint64(d.size),
				writtenDataEnd:     footer.BlockDirOff,
				writtenToBlock:     footer.ToBlock,
				writtenToTxNum:     footer.ToTxNum,
				writtenRecords:     footer.RecordCount,
				writtenPrevBytes:   footer.LogicalPrevBytes,
				writtenSealed:      true,
				writtenBlockDir:    nil,
				publishedBlocks:    len(blocks),
				publishedEndOff:    uint64(d.size),
				publishedDataEnd:   footer.BlockDirOff,
				publishedToBlock:   footer.ToBlock,
				publishedToTxNum:   footer.ToTxNum,
				publishedRecords:   footer.RecordCount,
				publishedPrevBytes: footer.LogicalPrevBytes,
				publishedSealed:    true,
				publishedFileBytes: d.size,
				blockDir:           blocks,
				maxSealedIdxB:      s.maxSealedIdxB,
			}
			ext.refCount.Store(1)
			retained = append(retained, ext)
			continue
		}
		_ = rf.Close()

		// Active/unsealed tail extent OR sealed extent straddling durableHeadNum.
		// Must be the last extent with FromBlock <= durableHeadNum!
		for j := idx + 1; j < len(found); j++ {
			if found[j].hdr.FromBlock <= durableHeadNum {
				releaseRetained()
				return fmt.Errorf("%w: unsealed/truncated state extent %s followed by extent %s <= head %d", ErrCorruptFooter, d.name, found[j].name, durableHeadNum)
			}
		}

		// Re-open writable so we can ftruncate torn/over-head trailing bytes and resume appending.
		wf, err := s.fs.openFile(d.path, true)
		if err != nil {
			releaseRetained()
			return err
		}
		scanRes, err := scanAndTruncateStateExtent(wf, d.hdr, uint64(d.size), durableHeadNum)
		if err != nil {
			_ = wf.Close()
			releaseRetained()
			return fmt.Errorf("%s: %w", d.name, err)
		}
		if len(scanRes.blocks) == 0 {
			_ = wf.Close()
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}
		// If the entire valid prefix is already covered by cold manifest, unlink.
		lastValidBlock := scanRes.blocks[len(scanRes.blocks)-1].BlockNum
		if coldCovered > 0 && lastValidBlock <= coldCovered {
			_ = wf.Close()
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}

		var aIdx *activeStateIndex
		if !s.isSyncing() && s.activeIdxMax > 0 {
			aIdx = newActiveStateIndex(s.activeIdxMax)
			if err := rebuildActiveStateIndex(wf, scanRes.blocks, aIdx); err != nil {
				_ = wf.Close()
				releaseRetained()
				return err
			}
		}
		ext := &stateExtent{
			fs:                 s.fs,
			path:               d.path,
			file:               wf,
			seq:                d.hdr.Seq,
			fromBlock:          d.hdr.FromBlock,
			fromTxNum:          d.hdr.FromTxNum,
			writtenEndOff:      scanRes.validEndOff,
			writtenDataEnd:     scanRes.validEndOff,
			writtenToBlock:     lastValidBlock,
			writtenToTxNum:     scanRes.blocks[len(scanRes.blocks)-1].EndTxNum,
			writtenRecords:     scanRes.recordCount,
			writtenPrevBytes:   scanRes.logicalPrevBytes,
			writtenSealed:      false,
			writtenBlockDir:    scanRes.blocks,
			publishedBlocks:    len(scanRes.blocks),
			publishedEndOff:    scanRes.validEndOff,
			publishedDataEnd:   scanRes.validEndOff,
			publishedToBlock:   lastValidBlock,
			publishedToTxNum:   scanRes.blocks[len(scanRes.blocks)-1].EndTxNum,
			publishedRecords:   scanRes.recordCount,
			publishedPrevBytes: scanRes.logicalPrevBytes,
			publishedSealed:    false,
			publishedFileBytes: int64(scanRes.validEndOff),
			blockDir:           append([]BlockMeta(nil), scanRes.blocks...),
			maxSealedIdxB:      s.maxSealedIdxB,
		}
		if aIdx != nil {
			ext.activeIdxPtr.Store(aIdx)
		}
		ext.refCount.Store(1)
		retained = append(retained, ext)
		s.active = ext
	}

	// Verify gap-free contiguity across (coldCovered, durableHeadNum].
	if durableHeadNum > coldCovered {
		wantStart := coldCovered + 1
		if len(retained) == 0 {
			releaseRetained()
			return fmt.Errorf("%w: state journal empty for required range [%d,%d]", ErrCoverageGap, wantStart, durableHeadNum)
		}
		// Oldest retained extent must start at or before wantStart.
		if retained[0].fromBlock > wantStart {
			releaseRetained()
			return fmt.Errorf("%w: state journal starts at block %d, want <= %d", ErrCoverageGap, retained[0].fromBlock, wantStart)
		}
		for i := 1; i < len(retained); i++ {
			prevExt, curExt := retained[i-1], retained[i]
			if curExt.fromBlock != prevExt.publishedToBlock+1 {
				releaseRetained()
				return fmt.Errorf("%w: state extent seq %d starts at %d after seq %d ending at %d", ErrCoverageGap, curExt.seq, curExt.fromBlock, prevExt.seq, prevExt.publishedToBlock)
			}
			if curExt.fromTxNum <= prevExt.publishedToTxNum {
				releaseRetained()
				return fmt.Errorf("%w: state extent seq %d fromTx %d <= prev toTx %d", ErrNonMonotonicBlock, curExt.seq, curExt.fromTxNum, prevExt.publishedToTxNum)
			}
		}
		lastExt := retained[len(retained)-1]
		if lastExt.publishedToBlock != durableHeadNum {
			releaseRetained()
			return fmt.Errorf("%w: state journal ends at block %d, want durable head %d", ErrCoverageGap, lastExt.publishedToBlock, durableHeadNum)
		}
	}

	// Safe to unlink 0-byte empty stubs once coverage is verified complete.
	for _, p := range partialFiles {
		_ = s.fs.removeFile(p)
		unlinkedAny = true
	}
	if unlinkedAny {
		if err := s.fs.syncDir(s.dir); err != nil {
			releaseRetained()
			return err
		}
	}

	s.mu.Lock()
	s.extents = retained
	s.resetBacklogLocked()
	for _, ext := range retained {
		s.addExtentToBacklogLocked(ext)
	}
	if len(retained) > 0 {
		lastExt := retained[len(retained)-1]
		s.hasWritten = true
		s.lastBlock = lastExt.publishedToBlock
		s.lastEndTx = lastExt.publishedToTxNum
		s.publishedHasWritten = true
		s.publishedLastBlock = s.lastBlock
		s.publishedLastEndTx = s.lastEndTx
		if !lastExt.publishedSealed {
			s.active = lastExt
		}
	}
	s.nextSeq = maxSeq + 1
	s.mu.Unlock()
	return nil
}

type stateExtentScanResult struct {
	blocks           []BlockMeta
	validEndOff      uint64
	recordCount      uint64
	logicalPrevBytes uint64
}

func scanAndTruncateStateExtent(f extentFile, hdr ExtentHeader, fileSize, durableHeadNum uint64) (stateExtentScanResult, error) {
	var (
		res       stateExtentScanResult
		off       = uint64(ExtentHeaderSize)
		expected  = hdr.FromBlock
		prevEndTx uint64
		hasPrev   bool
		hdrBuf    [StateFrameHeaderSize]byte
	)
	res.validEndOff = ExtentHeaderSize

	for off < fileSize {
		if fileSize-off < StateFrameHeaderSize {
			// Trailing torn header.
			break
		}
		if _, err := f.ReadAt(hdrBuf[:], int64(off)); err != nil {
			break
		}
		fh, err := DecodeStateFrameHeader(hdrBuf[:])
		if err != nil {
			// Either torn frame or sealed footer/blockdir bytes after valid frames.
			break
		}
		frameLen := uint64(StateFrameHeaderSize) + uint64(fh.PayloadLen)
		if frameLen > fileSize-off {
			// Torn frame payload.
			break
		}
		if fh.BlockNum > durableHeadNum {
			// Uncommitted frames strictly above durableHeadNum: truncate here!
			break
		}
		if fh.BlockNum != expected {
			return res, fmt.Errorf("%w: unexpected block %d (want %d) at off %d", ErrCorruptFrame, fh.BlockNum, expected, off)
		}
		if hasPrev && fh.BeginTxNum <= prevEndTx {
			return res, fmt.Errorf("%w: non-monotonic tx range at block %d", ErrCorruptFrame, fh.BlockNum)
		}
		// Single streaming pass validates HeaderCRC32C, PayloadCRC32C, exact row
		// framing (including RowCount==0 && PayloadLen>0), and LogicalPrevBytes
		// without copying multi-MB Prev values into heap.
		var prevBytes uint64
		sr := io.NewSectionReader(f, int64(off), int64(frameLen))
		if err := ScanStateExtentFrames(sr, off, off+frameLen, nil, func(_ StateFrameHeader, _, _ uint64, _ []byte, _ bool, _ uint64, prevLen uint32, _ io.Reader) error {
			prevBytes += uint64(prevLen)
			return nil
		}); err != nil {
			return res, err
		}

		res.blocks = append(res.blocks, BlockMeta{
			BlockNum:   fh.BlockNum,
			BlockHash:  fh.BlockHash,
			BeginTxNum: fh.BeginTxNum,
			EndTxNum:   fh.EndTxNum,
			FrameOff:   off,
			FrameLen:   uint32(frameLen),
			RowCount:   fh.RowCount,
		})
		res.recordCount += uint64(fh.RowCount)
		res.logicalPrevBytes += prevBytes
		off += frameLen
		res.validEndOff = off
		expected = fh.BlockNum + 1
		prevEndTx = fh.EndTxNum
		hasPrev = true
	}

	// Fail closed BEFORE truncating on disk if committed blocks up to
	// durableHeadNum were not fully verified (preserves forensic evidence on bitrot).
	if len(res.blocks) == 0 {
		return res, fmt.Errorf("%w: state extent incomplete/corrupt before durable head %d (0 valid blocks from %d)", ErrCorruptFrame, durableHeadNum, hdr.FromBlock)
	}
	if lastBlk := res.blocks[len(res.blocks)-1].BlockNum; lastBlk < durableHeadNum {
		return res, fmt.Errorf("%w: state extent incomplete/corrupt before durable head %d (reached %d)", ErrCorruptFrame, durableHeadNum, lastBlk)
	}
	if res.validEndOff < fileSize {
		if err := f.Truncate(int64(res.validEndOff)); err != nil {
			return res, fmt.Errorf("truncate state extent to %d: %w", res.validEndOff, err)
		}
		if err := f.Sync(); err != nil {
			return res, fmt.Errorf("sync truncated state extent: %w", err)
		}
	}
	return res, nil
}

func rebuildActiveStateIndex(f extentFile, blocks []BlockMeta, idx *activeStateIndex) error {
	if idx == nil {
		return nil
	}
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
		if _, err := f.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
			return err
		}
		ov, err := idx.IndexFrame(bm.FrameOff, frameBuf)
		if err != nil {
			return err
		}
		if ov {
			return nil
		}
	}
	return nil
}

// TruncateTo rewinds the State stream to height (inclusive), unlinking any
// extent > height and ftruncating any straddling extent (even if already sealed).
func (s *stateStream) TruncateTo(height uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	if s.pendingSync || len(s.dirtyExtents) > 0 {
		return ErrUnpublishedPending
	}

	s.mu.Lock()
	var (
		toRemove []*stateExtent
		kept     []*stateExtent
		target   *stateExtent
	)
	for _, ext := range s.extents {
		if ext.detached {
			continue
		}
		if ext.fromBlock > height {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			s.removeExtentFromBacklogLocked(ext)
			toRemove = append(toRemove, ext)
			continue
		}
		if ext.publishedToBlock > height {
			target = ext
		}
		kept = append(kept, ext)
	}
	s.extents = kept
	if s.active != nil && s.active.detached {
		s.active = nil
	}
	s.mu.Unlock()

	var err error
	for _, ext := range toRemove {
		err = errors.Join(err, ext.release())
	}
	if err != nil {
		return err
	}

	unlinked := len(toRemove) > 0
	if target != nil {
		cutIdx := sort.Search(target.publishedBlocks, func(i int) bool {
			return target.blockDir[i].BlockNum > height
		})
		if cutIdx == 0 {
			// Entire target is above height.
			s.mu.Lock()
			target.detached = true
			target.unlinkOnRelease.Store(true)
			s.removeExtentFromBacklogLocked(target)
			s.extents[len(s.extents)-1] = nil
			s.extents = s.extents[:len(s.extents)-1]
			s.active = nil
			s.mu.Unlock()
			if relErr := target.release(); relErr != nil {
				return relErr
			}
			unlinked = true
		} else {
			lastKept := target.blockDir[cutIdx-1]
			newEndOff := lastKept.FrameOff + uint64(lastKept.FrameLen)
			if truncErr := target.file.Truncate(int64(newEndOff)); truncErr != nil {
				return truncErr
			}
			if syncErr := target.file.Sync(); syncErr != nil {
				return syncErr
			}
			if unsealErr := target.file.MarkUnsealed(); unsealErr != nil {
				return unsealErr
			}
			target.frameCache.clear()
			// Recompute exact recordCount & logicalPrevBytes for kept blocks.
			trimmedBlocks := append([]BlockMeta(nil), target.blockDir[:cutIdx]...)
			var recCount, prevBytes uint64
			for _, bm := range trimmedBlocks {
				recCount += uint64(bm.RowCount)
				if bm.RowCount > 0 {
					sr := io.NewSectionReader(target.file, int64(bm.FrameOff), int64(bm.FrameLen))
					if scanErr := ScanStateExtentFrames(sr, bm.FrameOff, bm.FrameOff+uint64(bm.FrameLen), nil, func(_ StateFrameHeader, _, _ uint64, _ []byte, _ bool, _ uint64, prevLen uint32, _ io.Reader) error {
						prevBytes += uint64(prevLen)
						return nil
					}); scanErr != nil {
						return scanErr
					}
				}
			}
			var aIdx *activeStateIndex
			if !s.isSyncing() && s.activeIdxMax > 0 {
				aIdx = newActiveStateIndex(s.activeIdxMax)
				if rbErr := rebuildActiveStateIndex(target.file, trimmedBlocks, aIdx); rbErr != nil {
					return rbErr
				}
			}
			s.mu.Lock()
			s.removeExtentFromBacklogLocked(target)
			target.writtenBlockDir = trimmedBlocks
			target.blockDir = append([]BlockMeta(nil), trimmedBlocks...)
			target.publishedBlocks = len(trimmedBlocks)
			target.writtenEndOff = newEndOff
			target.writtenDataEnd = newEndOff
			target.publishedEndOff = newEndOff
			target.publishedDataEnd = newEndOff
			target.writtenToBlock = lastKept.BlockNum
			target.publishedToBlock = lastKept.BlockNum
			target.writtenToTxNum = lastKept.EndTxNum
			target.publishedToTxNum = lastKept.EndTxNum
			target.writtenRecords = recCount
			target.publishedRecords = recCount
			target.writtenPrevBytes = prevBytes
			target.publishedPrevBytes = prevBytes
			target.writtenSealed = false
			target.publishedSealed = false
			target.publishedFileBytes = int64(newEndOff)
			target.sealedIdxPtr.Store(nil)
			target.sealedIdxTooLg.Store(false)
			target.activeIdxPtr.Store(aIdx)
			s.active = target
			s.mu.Unlock()
		}
	}

	s.mu.Lock()
	if len(s.extents) == 0 {
		s.hasWritten = false
		s.lastBlock = 0
		s.lastEndTx = 0
		s.active = nil
	} else {
		lastExt := s.extents[len(s.extents)-1]
		s.hasWritten = true
		s.lastBlock = lastExt.publishedToBlock
		s.lastEndTx = lastExt.publishedToTxNum
		if !lastExt.publishedSealed {
			s.active = lastExt
		} else {
			s.active = nil
		}
	}
	s.publishedHasWritten = s.hasWritten
	s.publishedLastBlock = s.lastBlock
	s.publishedLastEndTx = s.lastEndTx
	s.mu.Unlock()
	if unlinked {
		if dirErr := s.fs.syncDir(s.dir); dirErr != nil {
			return dirErr
		}
	}
	return nil
}

func (s *stateStream) Reset() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	s.mu.Lock()
	all := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	s.pendingSync = false
	s.dirSyncNeeded = false
	s.hasWritten = false
	s.lastBlock = 0
	s.lastEndTx = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	for _, ext := range all {
		ext.detached = true
		ext.countedInBacklog = false
		ext.unlinkOnRelease.Store(true)
	}
	s.resetBacklogLocked()
	s.mu.Unlock()

	var err error
	for _, ext := range all {
		err = errors.Join(err, ext.release())
	}
	// Remove any stray .sjrn files on disk.
	if names, lerr := s.fs.listFiles(s.dir); lerr == nil {
		for _, name := range names {
			if isStateExtentFileName(name) {
				err = errors.Join(err, s.fs.removeFile(filepath.Join(s.dir, name)))
			}
		}
	}
	err = errors.Join(err, s.fs.syncDir(s.dir))
	return err
}

// --- CallTrace Stream Recovery, TruncateTo & Reset ---

func (s *callTraceStream) Recover(durableHeadNum, coldCovered uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}

	s.mu.Lock()
	prev := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	s.pendingSync = false
	s.dirSyncNeeded = false
	s.hasWritten = false
	s.lastBlock = 0
	s.lastEndTx = 0
	s.lastTxCount = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedLastTxCount = 0
	for _, e := range prev {
		e.detached = true
		e.countedInBacklog = false
	}
	s.resetBacklogLocked()
	s.mu.Unlock()
	for _, e := range prev {
		_ = e.release()
	}

	names, err := s.fs.listFiles(s.dir)
	if err != nil {
		return err
	}

	var (
		found        []discoveredExtent
		unlinkedAny  bool
		maxSeq       uint64
		partialFiles []string
	)

	for _, name := range names {
		if !isCallTraceExtentFileName(name) {
			continue
		}
		path := filepath.Join(s.dir, name)
		f, err := s.fs.openFile(path, false)
		if err != nil {
			return err
		}
		sz, err := f.StatSize()
		if err != nil {
			_ = f.Close()
			return err
		}
		if sz < ExtentHeaderSize {
			_ = f.Close()
			if sz == 0 {
				partialFiles = append(partialFiles, path)
				continue
			}
			return fmt.Errorf("%w: %s truncated header (%d bytes)", ErrCorruptHeader, name, sz)
		}
		var hdrRaw [ExtentHeaderSize]byte
		if _, err := f.ReadAt(hdrRaw[:], 0); err != nil {
			_ = f.Close()
			return fmt.Errorf("%w: read %s header: %w", ErrCorruptHeader, name, err)
		}
		_ = f.Close()
		hdr, err := DecodeExtentHeader(hdrRaw[:])
		if err != nil || hdr.Kind != StreamCallTrace {
			if err == nil {
				err = fmt.Errorf("%w: unexpected stream kind %s in %s", ErrCorruptHeader, hdr.Kind, name)
			}
			return fmt.Errorf("%s: %w", name, err)
		}
		if hdr.Seq > maxSeq {
			maxSeq = hdr.Seq
		}
		found = append(found, discoveredExtent{name: name, path: path, size: sz, hdr: hdr})
	}

	slices.SortFunc(found, func(a, b discoveredExtent) int {
		return cmp.Compare(a.hdr.Seq, b.hdr.Seq)
	})

	var retained []*callTraceExtent
	releaseRetained := func() {
		for _, e := range retained {
			_ = e.release()
		}
	}

	for idx := range found {
		d := &found[idx]
		if d.hdr.FromBlock > durableHeadNum {
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}

		rf, err := s.fs.openFile(d.path, false)
		if err != nil {
			releaseRetained()
			return err
		}

		sealedOK := false
		var footer ExtentFooter
		if d.size >= ExtentHeaderSize+ExtentFooterSize {
			var ftrRaw [ExtentFooterSize]byte
			if _, err := rf.ReadAt(ftrRaw[:], d.size-ExtentFooterSize); err == nil {
				if bytes.Equal(ftrRaw[0:8], SealedFooterMagic[:]) {
					parsedFtr, ftrErr := DecodeExtentFooter(ftrRaw[:])
					if ftrErr != nil {
						_ = rf.Close()
						releaseRetained()
						return fmt.Errorf("%s: %w", d.name, ftrErr)
					}
					if parsedFtr.BlockCount == 0 || parsedFtr.BlockDirOff < ExtentHeaderSize ||
						parsedFtr.BlockDirOff+uint64(parsedFtr.BlockCount)*BlockDirEntrySize+ExtentFooterSize != uint64(d.size) {
						_ = rf.Close()
						releaseRetained()
						return fmt.Errorf("%s: %w: invalid blockDir bounds", d.name, ErrCorruptFooter)
					}
					footer = parsedFtr
					sealedOK = true
				}
			}
		}

		if sealedOK && footer.ToBlock <= durableHeadNum {
			if coldCovered > 0 && footer.ToBlock <= coldCovered {
				_ = rf.Close()
				if err := s.fs.removeFile(d.path); err != nil {
					releaseRetained()
					return err
				}
				unlinkedAny = true
				continue
			}
			dirLen := uint64(footer.BlockCount) * BlockDirEntrySize
			dirRaw := make([]byte, dirLen)
			if _, err := rf.ReadAt(dirRaw, int64(footer.BlockDirOff)); err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%w: read calltrace block dir in %s: %w", ErrCorruptBlockDir, d.name, err)
			}
			blocks, err := DecodeBlockDir(dirRaw, footer.BlockCount, footer.BlockDirCRC32C)
			if err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%s: %w", d.name, err)
			}
			if err := validateSealedBlockDir(d.hdr, footer, blocks, CallTraceFrameHeaderSize, false); err != nil {
				_ = rf.Close()
				releaseRetained()
				return fmt.Errorf("%s: %w", d.name, err)
			}
			if err := rf.MarkSealed(); err != nil {
				_ = rf.Close()
				releaseRetained()
				return err
			}
			epochComplete := (footer.Flags & FooterFlagEpochComplete) != 0
			ext := &callTraceExtent{
				fs:                     s.fs,
				path:                   d.path,
				file:                   rf,
				seq:                    d.hdr.Seq,
				epochID:                d.hdr.EpochID,
				fromBlock:              d.hdr.FromBlock,
				fromTxNum:              d.hdr.FromTxNum,
				writtenEndOff:          uint64(d.size),
				writtenDataEnd:         footer.BlockDirOff,
				writtenToBlock:         footer.ToBlock,
				writtenToTxNum:         footer.ToTxNum,
				writtenRecords:         footer.RecordCount,
				writtenSealed:          true,
				writtenEpochComplete:   epochComplete,
				writtenBlockDir:        nil,
				publishedBlocks:        len(blocks),
				publishedEndOff:        uint64(d.size),
				publishedDataEnd:       footer.BlockDirOff,
				publishedToBlock:       footer.ToBlock,
				publishedToTxNum:       footer.ToTxNum,
				publishedRecords:       footer.RecordCount,
				publishedSealed:        true,
				publishedEpochComplete: epochComplete,
				publishedFileBytes:     d.size,
				blockDir:               blocks,
			}
			ext.refCount.Store(1)
			retained = append(retained, ext)
			continue
		}
		_ = rf.Close()

		for j := idx + 1; j < len(found); j++ {
			if found[j].hdr.FromBlock <= durableHeadNum {
				releaseRetained()
				return fmt.Errorf("%w: unsealed calltrace extent %s followed by %s <= head %d", ErrCorruptFooter, d.name, found[j].name, durableHeadNum)
			}
		}

		wf, err := s.fs.openFile(d.path, true)
		if err != nil {
			releaseRetained()
			return err
		}
		blocks, validEndOff, maxTx, err := scanAndTruncateCallTraceExtent(wf, d.hdr, uint64(d.size), durableHeadNum)
		if err != nil {
			_ = wf.Close()
			releaseRetained()
			return fmt.Errorf("%s: %w", d.name, err)
		}
		if len(blocks) == 0 {
			_ = wf.Close()
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}
		lastValidBlock := blocks[len(blocks)-1].BlockNum
		if coldCovered > 0 && lastValidBlock <= coldCovered {
			_ = wf.Close()
			if err := s.fs.removeFile(d.path); err != nil {
				releaseRetained()
				return err
			}
			unlinkedAny = true
			continue
		}

		ext := &callTraceExtent{
			fs:                 s.fs,
			path:               d.path,
			file:               wf,
			seq:                d.hdr.Seq,
			epochID:            d.hdr.EpochID,
			fromBlock:          d.hdr.FromBlock,
			fromTxNum:          d.hdr.FromTxNum,
			writtenEndOff:      validEndOff,
			writtenDataEnd:     validEndOff,
			writtenToBlock:     lastValidBlock,
			writtenToTxNum:     maxTx,
			writtenRecords:     uint64(len(blocks)),
			writtenSealed:      false,
			writtenBlockDir:    blocks,
			publishedBlocks:    len(blocks),
			publishedEndOff:    validEndOff,
			publishedDataEnd:   validEndOff,
			publishedToBlock:   lastValidBlock,
			publishedToTxNum:   maxTx,
			publishedRecords:   uint64(len(blocks)),
			publishedSealed:    false,
			publishedFileBytes: int64(validEndOff),
			blockDir:           append([]BlockMeta(nil), blocks...),
		}
		ext.refCount.Store(1)
		retained = append(retained, ext)
		s.active = ext
	}

	// Verify gap-free contiguity across (coldCovered, durableHeadNum].
	if durableHeadNum > coldCovered {
		wantStart := coldCovered + 1
		if len(retained) == 0 {
			releaseRetained()
			return fmt.Errorf("%w: calltrace journal empty for required range [%d,%d]", ErrCoverageGap, wantStart, durableHeadNum)
		}
		if retained[0].fromBlock > wantStart {
			releaseRetained()
			return fmt.Errorf("%w: calltrace journal starts at block %d, want <= %d", ErrCoverageGap, retained[0].fromBlock, wantStart)
		}
		for i := 1; i < len(retained); i++ {
			prevExt, curExt := retained[i-1], retained[i]
			if curExt.fromBlock != prevExt.publishedToBlock+1 {
				releaseRetained()
				return fmt.Errorf("%w: calltrace extent seq %d starts at %d after seq %d ending at %d", ErrCoverageGap, curExt.seq, curExt.fromBlock, prevExt.seq, prevExt.publishedToBlock)
			}
			if prevExt.publishedBlocks > 0 {
				prevLast := prevExt.blockDir[prevExt.publishedBlocks-1]
				if err := checkCallTraceTxMonotonic(prevLast.EndTxNum, prevLast.RowCount, curExt.fromTxNum, curExt.fromBlock); err != nil {
					releaseRetained()
					return err
				}
			}
		}
		if retained[len(retained)-1].publishedToBlock != durableHeadNum {
			releaseRetained()
			return fmt.Errorf("%w: calltrace journal ends at block %d, want durable head %d", ErrCoverageGap, retained[len(retained)-1].publishedToBlock, durableHeadNum)
		}
	}

	for _, p := range partialFiles {
		_ = s.fs.removeFile(p)
		unlinkedAny = true
	}
	if unlinkedAny {
		if err := s.fs.syncDir(s.dir); err != nil {
			releaseRetained()
			return err
		}
	}

	// Recover live-tip .ctip chunks and rebuild tail activeHits if !SyncActive.
	if s.tipIdx != nil {
		if err := s.tipIdx.RecoverTipChunks(durableHeadNum, coldCovered); err != nil {
			releaseRetained()
			return err
		}
		if !s.isSyncing() && len(retained) > 0 {
			rebuildFrom := retained[0].fromBlock
			if lastChunkTo, ok := s.tipIdx.HighestChunkToBlock(); ok && lastChunkTo+1 > rebuildFrom {
				rebuildFrom = lastChunkTo + 1
			}
			if err := s.rebuildTipIndexTail(retained, rebuildFrom); err != nil {
				releaseRetained()
				return err
			}
		}
	}

	s.mu.Lock()
	s.extents = retained
	s.resetBacklogLocked()
	for _, ext := range retained {
		s.addExtentToBacklogLocked(ext)
	}
	if len(retained) > 0 {
		lastExt := retained[len(retained)-1]
		s.hasWritten = true
		s.lastBlock = lastExt.publishedToBlock
		if lastExt.publishedBlocks > 0 {
			lastBM := lastExt.blockDir[lastExt.publishedBlocks-1]
			s.lastEndTx = lastBM.EndTxNum
			s.lastTxCount = lastBM.RowCount
		} else {
			s.lastEndTx = lastExt.publishedToTxNum
			s.lastTxCount = 0
		}
		s.publishedHasWritten = true
		s.publishedLastBlock = s.lastBlock
		s.publishedLastEndTx = s.lastEndTx
		s.publishedLastTxCount = s.lastTxCount
		if !lastExt.publishedSealed {
			s.active = lastExt
		}
	}
	s.nextSeq = maxSeq + 1
	s.mu.Unlock()
	return nil
}

func scanAndTruncateCallTraceExtent(f extentFile, hdr ExtentHeader, fileSize, durableHeadNum uint64) ([]BlockMeta, uint64, uint64, error) {
	var (
		blocks      []BlockMeta
		off         = uint64(ExtentHeaderSize)
		validEndOff = uint64(ExtentHeaderSize)
		expected    = hdr.FromBlock
		maxTx       = hdr.FromTxNum
		prevEndTx   uint64
		prevTxCount uint32
		hasPrev     bool
		hdrBuf      [CallTraceFrameHeaderSize]byte
		frameBuf    []byte
	)
	for off < fileSize {
		if fileSize-off < CallTraceFrameHeaderSize {
			break
		}
		if _, err := f.ReadAt(hdrBuf[:], int64(off)); err != nil {
			break
		}
		fh, err := DecodeCallTraceFrameHeader(hdrBuf[:])
		if err != nil {
			break
		}
		frameLen := uint64(CallTraceFrameHeaderSize) + uint64(fh.PayloadLen)
		if frameLen > fileSize-off {
			break
		}
		if fh.BlockNum > durableHeadNum {
			break
		}
		if fh.BlockNum != expected {
			return nil, 0, 0, fmt.Errorf("%w: unexpected calltrace block %d (want %d) at off %d", ErrCorruptFrame, fh.BlockNum, expected, off)
		}
		if hasPrev {
			if prevTxCount > 0 && fh.BeginTxNum <= prevEndTx {
				return nil, 0, 0, fmt.Errorf("%w: non-monotonic calltrace tx range at block %d (%d <= %d)", ErrCorruptFrame, fh.BlockNum, fh.BeginTxNum, prevEndTx)
			}
			if prevTxCount == 0 && fh.BeginTxNum < prevEndTx {
				return nil, 0, 0, fmt.Errorf("%w: regressed calltrace tx range at block %d (%d < %d)", ErrCorruptFrame, fh.BlockNum, fh.BeginTxNum, prevEndTx)
			}
		}
		if cap(frameBuf) < int(frameLen) {
			frameBuf = make([]byte, int(frameLen))
		} else {
			frameBuf = frameBuf[:int(frameLen)]
		}
		if _, err := f.ReadAt(frameBuf, int64(off)); err != nil {
			return nil, 0, 0, fmt.Errorf("%w: read calltrace frame block %d: %w", ErrCorruptFrame, fh.BlockNum, err)
		}
		if _, _, err := DecodeCallTraceBlockFrame(frameBuf, true); err != nil {
			return nil, 0, 0, err
		}
		endTx := fh.BeginTxNum
		if fh.TxCount > 0 {
			endTx = fh.BeginTxNum + uint64(fh.TxCount) - 1
		}
		if endTx > maxTx {
			maxTx = endTx
		}
		blocks = append(blocks, BlockMeta{
			BlockNum:   fh.BlockNum,
			BlockHash:  fh.BlockHash,
			BeginTxNum: fh.BeginTxNum,
			EndTxNum:   endTx,
			FrameOff:   off,
			FrameLen:   uint32(frameLen),
			RowCount:   fh.TxCount,
		})
		off += frameLen
		validEndOff = off
		expected = fh.BlockNum + 1
		prevEndTx = endTx
		prevTxCount = fh.TxCount
		hasPrev = true
	}

	if len(blocks) == 0 {
		return nil, 0, 0, fmt.Errorf("%w: calltrace extent incomplete/corrupt before durable head %d (0 valid blocks from %d)", ErrCorruptFrame, durableHeadNum, hdr.FromBlock)
	}
	if lastBlk := blocks[len(blocks)-1].BlockNum; lastBlk < durableHeadNum {
		return nil, 0, 0, fmt.Errorf("%w: calltrace extent incomplete/corrupt before durable head %d (reached %d)", ErrCorruptFrame, durableHeadNum, lastBlk)
	}
	if validEndOff < fileSize {
		if err := f.Truncate(int64(validEndOff)); err != nil {
			return nil, 0, 0, fmt.Errorf("truncate calltrace extent to %d: %w", validEndOff, err)
		}
		if err := f.Sync(); err != nil {
			return nil, 0, 0, fmt.Errorf("sync truncated calltrace extent: %w", err)
		}
	}
	return blocks, validEndOff, maxTx, nil
}

func (s *callTraceStream) rebuildTipIndexTail(extents []*callTraceExtent, fromBlock uint64) error {
	if s.tipIdx == nil {
		return nil
	}
	var frameBuf []byte
	for _, ext := range extents {
		if ext.publishedToBlock < fromBlock {
			continue
		}
		for _, bm := range ext.blockDir[:ext.publishedBlocks] {
			if bm.BlockNum < fromBlock {
				continue
			}
			if cap(frameBuf) < int(bm.FrameLen) {
				frameBuf = make([]byte, int(bm.FrameLen))
			} else {
				frameBuf = frameBuf[:int(bm.FrameLen)]
			}
			if _, err := ext.file.ReadAt(frameBuf, int64(bm.FrameOff)); err != nil {
				return err
			}
			hdr, rec, err := DecodeCallTraceBlockFrame(frameBuf, true)
			if err != nil {
				return err
			}
			if err := s.tipIdx.IndexBlock(hdr, rec); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *callTraceStream) TruncateTo(height uint64) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	if s.pendingSync || len(s.dirtyExtents) > 0 {
		return ErrUnpublishedPending
	}

	s.mu.Lock()
	var (
		toRemove []*callTraceExtent
		kept     []*callTraceExtent
		target   *callTraceExtent
	)
	for _, ext := range s.extents {
		if ext.detached {
			continue
		}
		if ext.fromBlock > height {
			ext.detached = true
			ext.unlinkOnRelease.Store(true)
			s.removeExtentFromBacklogLocked(ext)
			toRemove = append(toRemove, ext)
			continue
		}
		if ext.publishedToBlock > height {
			target = ext
		}
		kept = append(kept, ext)
	}
	s.extents = kept
	if s.active != nil && s.active.detached {
		s.active = nil
	}
	s.mu.Unlock()

	var err error
	for _, ext := range toRemove {
		err = errors.Join(err, ext.release())
	}
	if err != nil {
		return err
	}

	unlinked := len(toRemove) > 0
	if target != nil {
		cutIdx := sort.Search(target.publishedBlocks, func(i int) bool {
			return target.blockDir[i].BlockNum > height
		})
		if cutIdx == 0 {
			s.mu.Lock()
			target.detached = true
			target.unlinkOnRelease.Store(true)
			s.removeExtentFromBacklogLocked(target)
			s.extents[len(s.extents)-1] = nil
			s.extents = s.extents[:len(s.extents)-1]
			s.active = nil
			s.mu.Unlock()
			if relErr := target.release(); relErr != nil {
				return relErr
			}
			unlinked = true
		} else {
			lastKept := target.blockDir[cutIdx-1]
			newEndOff := lastKept.FrameOff + uint64(lastKept.FrameLen)
			if truncErr := target.file.Truncate(int64(newEndOff)); truncErr != nil {
				return truncErr
			}
			if syncErr := target.file.Sync(); syncErr != nil {
				return syncErr
			}
			if unsealErr := target.file.MarkUnsealed(); unsealErr != nil {
				return unsealErr
			}
			trimmedBlocks := append([]BlockMeta(nil), target.blockDir[:cutIdx]...)
			s.mu.Lock()
			s.removeExtentFromBacklogLocked(target)
			target.writtenBlockDir = trimmedBlocks
			target.blockDir = append([]BlockMeta(nil), trimmedBlocks...)
			target.publishedBlocks = len(trimmedBlocks)
			target.writtenEndOff = newEndOff
			target.writtenDataEnd = newEndOff
			target.publishedEndOff = newEndOff
			target.publishedDataEnd = newEndOff
			target.writtenToBlock = lastKept.BlockNum
			target.publishedToBlock = lastKept.BlockNum
			target.writtenToTxNum = lastKept.EndTxNum
			target.publishedToTxNum = lastKept.EndTxNum
			target.writtenRecords = uint64(len(trimmedBlocks))
			target.publishedRecords = uint64(len(trimmedBlocks))
			target.writtenSealed = false
			target.publishedSealed = false
			target.writtenEpochComplete = false
			target.publishedEpochComplete = false
			target.publishedFileBytes = int64(newEndOff)
			s.active = target
			s.mu.Unlock()
		}
	}

	if s.tipIdx != nil {
		if tErr := s.tipIdx.TruncateAbove(height); tErr != nil {
			return tErr
		}
		if !s.isSyncing() && len(s.extents) > 0 {
			rebuildFrom := s.extents[0].fromBlock
			if lastChunkTo, ok := s.tipIdx.HighestChunkToBlock(); ok && lastChunkTo+1 > rebuildFrom {
				rebuildFrom = lastChunkTo + 1
			}
			if rbErr := s.rebuildTipIndexTail(s.extents, rebuildFrom); rbErr != nil {
				return rbErr
			}
		}
	}

	s.mu.Lock()
	if len(s.extents) == 0 {
		s.hasWritten = false
		s.lastBlock = 0
		s.lastEndTx = 0
		s.lastTxCount = 0
		s.active = nil
	} else {
		lastExt := s.extents[len(s.extents)-1]
		s.hasWritten = true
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
	s.publishedHasWritten = s.hasWritten
	s.publishedLastBlock = s.lastBlock
	s.publishedLastEndTx = s.lastEndTx
	s.publishedLastTxCount = s.lastTxCount
	s.mu.Unlock()
	if unlinked {
		if dirErr := s.fs.syncDir(s.dir); dirErr != nil {
			return dirErr
		}
	}
	return nil
}

func (s *callTraceStream) Reset() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	s.mu.Lock()
	all := s.extents
	s.extents = nil
	s.active = nil
	s.dirtyExtents = nil
	s.pendingSync = false
	s.dirSyncNeeded = false
	s.hasWritten = false
	s.lastBlock = 0
	s.lastEndTx = 0
	s.lastTxCount = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedLastTxCount = 0
	for _, ext := range all {
		ext.detached = true
		ext.countedInBacklog = false
		ext.unlinkOnRelease.Store(true)
	}
	s.resetBacklogLocked()
	s.mu.Unlock()

	var err error
	for _, ext := range all {
		err = errors.Join(err, ext.release())
	}
	if s.tipIdx != nil {
		err = errors.Join(err, s.tipIdx.Reset())
	}
	if names, lerr := s.fs.listFiles(s.dir); lerr == nil {
		for _, name := range names {
			if isCallTraceExtentFileName(name) || isTipChunkFileName(name) {
				err = errors.Join(err, s.fs.removeFile(filepath.Join(s.dir, name)))
			}
		}
	}
	err = errors.Join(err, s.fs.syncDir(s.dir))
	return err
}

// ReadStateTxRangeReadOnly resolves blockNum's CRC-verified StateTxRange directly
// from on-disk .sjrn extents under <dir>/state without creating directories,
// truncating files, or unlinking extents. Used by read-only offline tools such
// as `gtron snapshot build-latest`.
func ReadStateTxRangeReadOnly(dir string, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if dir == "" {
		return nil, false, nil
	}
	stateDir := filepath.Join(dir, "state")
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, false, nil
		}
		return nil, false, err
	}

	var found []discoveredExtent
	for _, entry := range entries {
		if entry.IsDir() || !isStateExtentFileName(entry.Name()) {
			continue
		}
		path := filepath.Join(stateDir, entry.Name())
		f, err := os.Open(path)
		if err != nil {
			return nil, false, err
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, false, err
		}
		sz := st.Size()
		if sz < ExtentHeaderSize {
			_ = f.Close()
			continue
		}
		var hdrRaw [ExtentHeaderSize]byte
		if _, err := f.ReadAt(hdrRaw[:], 0); err != nil {
			_ = f.Close()
			return nil, false, fmt.Errorf("%w: read %s header: %w", ErrCorruptHeader, entry.Name(), err)
		}
		_ = f.Close()
		hdr, err := DecodeExtentHeader(hdrRaw[:])
		if err != nil || hdr.Kind != StreamState {
			if err == nil {
				err = fmt.Errorf("%w: unexpected stream kind %s in %s", ErrCorruptHeader, hdr.Kind, entry.Name())
			}
			return nil, false, fmt.Errorf("%s: %w", entry.Name(), err)
		}
		if hdr.FromBlock > blockNum {
			continue
		}
		found = append(found, discoveredExtent{name: entry.Name(), path: path, size: sz, hdr: hdr})
	}
	if len(found) == 0 {
		return nil, false, nil
	}
	// Check newest extents first (highest FromBlock / Seq).
	slices.SortFunc(found, func(a, b discoveredExtent) int {
		if c := cmp.Compare(b.hdr.FromBlock, a.hdr.FromBlock); c != 0 {
			return c
		}
		return cmp.Compare(b.hdr.Seq, a.hdr.Seq)
	})

	for idx := range found {
		d := &found[idx]
		f, err := os.Open(d.path)
		if err != nil {
			return nil, false, err
		}

		// Fast path: sealed extent with valid footer + BlockDir.
		if d.size >= ExtentHeaderSize+ExtentFooterSize {
			var ftrRaw [ExtentFooterSize]byte
			if _, err := f.ReadAt(ftrRaw[:], d.size-ExtentFooterSize); err == nil && bytes.Equal(ftrRaw[0:8], SealedFooterMagic[:]) {
				footer, ftrErr := DecodeExtentFooter(ftrRaw[:])
				if ftrErr != nil {
					_ = f.Close()
					return nil, false, fmt.Errorf("%s: %w", d.name, ftrErr)
				}
				if footer.BlockCount == 0 || footer.BlockDirOff < ExtentHeaderSize ||
					footer.BlockDirOff+uint64(footer.BlockCount)*BlockDirEntrySize+ExtentFooterSize != uint64(d.size) {
					_ = f.Close()
					return nil, false, fmt.Errorf("%s: %w: invalid blockDir bounds", d.name, ErrCorruptFooter)
				}
				if footer.ToBlock < blockNum {
					_ = f.Close()
					continue
				}
				dirRaw := make([]byte, uint64(footer.BlockCount)*BlockDirEntrySize)
				if _, err := f.ReadAt(dirRaw, int64(footer.BlockDirOff)); err != nil {
					_ = f.Close()
					return nil, false, fmt.Errorf("%w: read block dir in %s: %w", ErrCorruptBlockDir, d.name, err)
				}
				blocks, err := DecodeBlockDir(dirRaw, footer.BlockCount, footer.BlockDirCRC32C)
				if err != nil {
					_ = f.Close()
					return nil, false, fmt.Errorf("%s: %w", d.name, err)
				}
				if err := validateSealedBlockDir(d.hdr, footer, blocks, StateFrameHeaderSize, true); err != nil {
					_ = f.Close()
					return nil, false, fmt.Errorf("%s: %w", d.name, err)
				}
				pos := sort.Search(len(blocks), func(i int) bool { return blocks[i].BlockNum >= blockNum })
				if pos < len(blocks) && blocks[pos].BlockNum == blockNum {
					_, fh, err := VerifyAndReadStateFrame(f, blocks[pos])
					_ = f.Close()
					if err != nil {
						return nil, false, fmt.Errorf("%s: verify block %d: %w", d.name, blockNum, err)
					}
					return &rawdb.StateTxRange{
						BlockNum:   fh.BlockNum,
						BlockHash:  fh.BlockHash,
						BeginTxNum: fh.BeginTxNum,
						EndTxNum:   fh.EndTxNum,
					}, true, nil
				}
				_ = f.Close()
				continue
			}
		}

		// Unsealed active extent: stream frames strictly read-only until blockNum.
		off := uint64(ExtentHeaderSize)
		fileSize := uint64(d.size)
		var hdrBuf [StateFrameHeaderSize]byte
		for off+StateFrameHeaderSize <= fileSize {
			if _, err := f.ReadAt(hdrBuf[:], int64(off)); err != nil {
				break
			}
			fh, err := DecodeStateFrameHeader(hdrBuf[:])
			if err != nil {
				break
			}
			frameLen := uint64(StateFrameHeaderSize) + uint64(fh.PayloadLen)
			if frameLen > fileSize-off {
				break
			}
			if fh.BlockNum > blockNum {
				break
			}
			if fh.BlockNum == blockNum {
				bm := BlockMeta{
					BlockNum:   fh.BlockNum,
					BlockHash:  fh.BlockHash,
					BeginTxNum: fh.BeginTxNum,
					EndTxNum:   fh.EndTxNum,
					FrameOff:   off,
					FrameLen:   uint32(frameLen),
					RowCount:   fh.RowCount,
				}
				_, verifiedFH, err := VerifyAndReadStateFrame(f, bm)
				_ = f.Close()
				if err != nil {
					return nil, false, fmt.Errorf("%s: verify block %d: %w", d.name, blockNum, err)
				}
				return &rawdb.StateTxRange{
					BlockNum:   verifiedFH.BlockNum,
					BlockHash:  verifiedFH.BlockHash,
					BeginTxNum: verifiedFH.BeginTxNum,
					EndTxNum:   verifiedFH.EndTxNum,
				}, true, nil
			}
			off += frameLen
		}
		_ = f.Close()
	}
	return nil, false, nil
}
