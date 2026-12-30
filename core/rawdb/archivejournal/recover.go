package archivejournal

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/tronprotocol/go-tron/common"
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
		if !isState && bm.RowCount > 0 && uint64(bm.RowCount-1) != bm.EndTxNum-bm.BeginTxNum {
			return fmt.Errorf("%w: inconsistent transaction range at block %d", ErrCorruptBlockDir, bm.BlockNum)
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

type deferredBadExtent struct {
	name          string
	path          string
	size          int64
	seq           uint64
	fromBlock     uint64
	hasFromBlock  bool
	hasParsedName bool
	err           error
}

// inspectSealedExtentTrailer checks whether rf ends with SealedFooterMagic and,
// if so, verifies the footer CRC32C, overflow-safe BlockDir bounds, BlockDir
// CRC32C, and structural BlockDir invariants.
//
// structuralErr is true ONLY when both the 64B ExtentFooter CRC32C and the
// BlockDir CRC32C verified cleanly (proving a completed seal trailer on disk)
// yet validateSealedBlockDir found corrupted BlockMeta invariants. A non-structural
// trailer error on the active tail extent may come from user payload bytes
// ending with "gtjend01" at size-64 or an interrupted seal write, in which case
// Recover falls back to full frame-by-frame CRC scanning.
func inspectSealedExtentTrailer(
	rf io.ReaderAt,
	hdr ExtentHeader,
	fileSize int64,
	frameHeaderSize uint32,
	isState bool,
) (footer ExtentFooter, blocks []BlockMeta, hasMagic bool, structuralErr bool, err error) {
	if fileSize < ExtentHeaderSize+ExtentFooterSize {
		return ExtentFooter{}, nil, false, false, nil
	}
	var ftrRaw [ExtentFooterSize]byte
	if _, rerr := rf.ReadAt(ftrRaw[:], fileSize-ExtentFooterSize); rerr != nil {
		return ExtentFooter{}, nil, false, false, nil
	}
	if !bytes.Equal(ftrRaw[0:8], SealedFooterMagic[:]) {
		return ExtentFooter{}, nil, false, false, nil
	}
	parsedFtr, ftrErr := DecodeExtentFooter(ftrRaw[:])
	if ftrErr != nil {
		return ExtentFooter{}, nil, true, false, ftrErr
	}
	if parsedFtr.BlockCount == 0 || parsedFtr.BlockCount > MaxBlockDirCount {
		return ExtentFooter{}, nil, true, false, fmt.Errorf("%w: invalid blockCount %d", ErrCorruptFooter, parsedFtr.BlockCount)
	}
	uSize := uint64(fileSize)
	dirLen := uint64(parsedFtr.BlockCount) * BlockDirEntrySize
	if parsedFtr.BlockDirOff < ExtentHeaderSize ||
		uSize < ExtentHeaderSize+ExtentFooterSize+dirLen ||
		parsedFtr.BlockDirOff != uSize-ExtentFooterSize-dirLen {
		return ExtentFooter{}, nil, true, false, fmt.Errorf("%w: invalid blockDir bounds", ErrCorruptFooter)
	}
	dirRaw := make([]byte, dirLen)
	if _, rerr := rf.ReadAt(dirRaw, int64(parsedFtr.BlockDirOff)); rerr != nil {
		return ExtentFooter{}, nil, true, false, fmt.Errorf("%w: read block dir: %w", ErrCorruptBlockDir, rerr)
	}
	blocks, dirErr := DecodeBlockDir(dirRaw, parsedFtr.BlockCount, parsedFtr.BlockDirCRC32C)
	if dirErr != nil {
		return ExtentFooter{}, nil, true, false, dirErr
	}
	if valErr := validateSealedBlockDir(hdr, parsedFtr, blocks, frameHeaderSize, isState); valErr != nil {
		return ExtentFooter{}, nil, true, true, valErr
	}
	return parsedFtr, blocks, true, false, nil
}

func copyExtentPrefixBytes(src io.ReaderAt, dst extentFile, newHdr [ExtentHeaderSize]byte, endOff uint64) error {
	if endOff > math.MaxInt64 {
		return fmt.Errorf("%w: extent offset overflow", ErrCorruptFrame)
	}
	if n, err := dst.WriteAt(newHdr[:], 0); err != nil {
		return err
	} else if n != len(newHdr) {
		return io.ErrShortWrite
	}
	if endOff <= ExtentHeaderSize {
		return dst.Sync()
	}
	const chunkBytes = 1 << 20
	buf := make([]byte, min(endOff-ExtentHeaderSize, uint64(chunkBytes)))
	for off := uint64(ExtentHeaderSize); off < endOff; {
		take := min(uint64(len(buf)), endOff-off)
		n, err := src.ReadAt(buf[:take], int64(off))
		if uint64(n) != take {
			if err == nil {
				err = io.ErrUnexpectedEOF
			}
			return err
		}
		if written, werr := dst.WriteAt(buf[:take], int64(off)); werr != nil {
			return werr
		} else if uint64(written) != take {
			return io.ErrShortWrite
		}
		off += take
	}
	return dst.Sync()
}

// resolveCoWSupersededExtents takes discovered extents (any order), sorts them
// by monotonic Seq ascending, and partitions them into the surviving active
// branch and any older-Seq extents superseded by a TruncateTo Copy-on-Write
// rewind (where a higher-Seq extent restarts at FromBlock <= an earlier extent's
// FromBlock, superseding that extent and every older suffix extent above it).
// Callers in Recover MUST defer unlinking superseded files until surviving
// extents pass validation and gap-free coverage checks.
func resolveCoWSupersededExtents(found []discoveredExtent) (active []discoveredExtent, superseded []discoveredExtent) {
	if len(found) <= 1 {
		return found, nil
	}
	ordered := append([]discoveredExtent(nil), found...)
	slices.SortFunc(ordered, func(a, b discoveredExtent) int {
		return cmp.Compare(a.hdr.Seq, b.hdr.Seq)
	})
	surviving := make([]discoveredExtent, 0, len(ordered))
	for _, cur := range ordered {
		for len(surviving) > 0 && surviving[len(surviving)-1].hdr.FromBlock >= cur.hdr.FromBlock {
			superseded = append(superseded, surviving[len(surviving)-1])
			surviving = surviving[:len(surviving)-1]
		}
		surviving = append(surviving, cur)
	}
	return surviving, superseded
}

func resolveRecoveryExtents(found []discoveredExtent, durableHeadNum, coldCovered uint64) ([]discoveredExtent, []discoveredExtent) {
	var supersededCoW []discoveredExtent
	found, supersededCoW = resolveCoWSupersededExtents(found)
	// A legacy pinned predecessor may outlive a coldified replacement.
	// An extent starting exactly after cold coverage owns the entire hot
	// suffix, including any overlap with those earlier files.
	if coldCovered > 0 && coldCovered < durableHeadNum {
		i := sort.Search(len(found), func(i int) bool { return found[i].hdr.FromBlock > coldCovered })
		if i < len(found) && found[i].hdr.FromBlock == coldCovered+1 {
			supersededCoW = append(supersededCoW, found[:i]...)
			found = found[i:]
		}
	}
	return found, supersededCoW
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
	s.hasBlockAnchor = false
	s.anchorBlock = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedHasBlockAnchor = false
	s.publishedAnchorBlock = 0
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
		found            []discoveredExtent
		unlinkedAny      bool
		maxSeq           uint64
		maxCommittedSeq  uint64
		badHeaderExtents []deferredBadExtent
	)

	for _, name := range names {
		if strings.HasSuffix(name, ".cowtmp") || isRetiredExtent(name, isStateExtentFileName) && !protectedPath(s.fs, filepath.Join(s.dir, name)) {
			_ = s.fs.removeFile(filepath.Join(s.dir, name))
			unlinkedAny = true
			continue
		}
		if !isStateExtentFileName(name) {
			continue
		}
		path := filepath.Join(s.dir, name)
		parsedSeq, parsedFrom, parsedOK := parseStateExtentFileName(name)
		if parsedOK && parsedSeq > maxSeq {
			maxSeq = parsedSeq
		}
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
			badHeaderExtents = append(badHeaderExtents, deferredBadExtent{
				name:          name,
				path:          path,
				size:          sz,
				seq:           parsedSeq,
				fromBlock:     parsedFrom,
				hasFromBlock:  parsedOK,
				hasParsedName: parsedOK,
				err:           fmt.Errorf("%w: %s truncated header (%d bytes)", ErrCorruptHeader, name, sz),
			})
			continue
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
			} else {
				err = fmt.Errorf("%s: %w", name, err)
			}
			badHeaderExtents = append(badHeaderExtents, deferredBadExtent{
				name:          name,
				path:          path,
				size:          sz,
				seq:           parsedSeq,
				fromBlock:     parsedFrom,
				hasFromBlock:  parsedOK,
				hasParsedName: parsedOK,
				err:           err,
			})
			continue
		}
		if hdr.Seq > maxSeq {
			maxSeq = hdr.Seq
		}
		if hdr.FromBlock <= durableHeadNum && hdr.Seq > maxCommittedSeq {
			maxCommittedSeq = hdr.Seq
		}
		found = append(found, discoveredExtent{name: name, path: path, size: sz, hdr: hdr})
	}

	var discard []string
	found, supersededCoW := resolveRecoveryExtents(found, durableHeadNum, coldCovered)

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
			discard = append(discard, d.path)
			continue
		}

		isTailExtent := true
		for j := idx + 1; j < len(found); j++ {
			if found[j].hdr.FromBlock <= durableHeadNum {
				isTailExtent = false
				break
			}
		}

		rf, err := s.fs.openFile(d.path, false)
		if err != nil {
			releaseRetained()
			return err
		}

		footer, blocks, hasFooterMagic, structuralErr, ftrErr := inspectSealedExtentTrailer(rf, d.hdr, d.size, StateFrameHeaderSize, true)
		if ftrErr != nil && (!isTailExtent || structuralErr) {
			_ = rf.Close()
			releaseRetained()
			return fmt.Errorf("%s: %w", d.name, ftrErr)
		}
		sealedOK := hasFooterMagic && ftrErr == nil

		if sealedOK && footer.ToBlock <= durableHeadNum {
			// Sealed extent completely <= durableHeadNum.
			if coldCovered > 0 && footer.ToBlock <= coldCovered {
				// Already published to manifest.json -> O(1) unlink!
				_ = rf.Close()
				discard = append(discard, d.path)
				continue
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
				cacheTracker:       s.cacheTracker,
			}
			ext.refCount.Store(1)
			retained = append(retained, ext)
			continue
		}
		_ = rf.Close()

		// Active/unsealed tail extent OR sealed extent straddling durableHeadNum.
		// Must be the last extent with FromBlock <= durableHeadNum!
		if !isTailExtent {
			for j := idx + 1; j < len(found); j++ {
				if found[j].hdr.FromBlock <= durableHeadNum {
					releaseRetained()
					return fmt.Errorf("%w: unsealed/truncated state extent %s followed by extent %s <= head %d", ErrCorruptFooter, d.name, found[j].name, durableHeadNum)
				}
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
			discard = append(discard, d.path)
			continue
		}
		// If the entire valid prefix is already covered by cold manifest, unlink.
		lastValidBlock := scanRes.blocks[len(scanRes.blocks)-1].BlockNum
		if coldCovered > 0 && lastValidBlock <= coldCovered {
			_ = wf.Close()
			discard = append(discard, d.path)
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
			cacheTracker:       s.cacheTracker,
		}
		if aIdx != nil {
			ext.activeIdxPtr.Store(aIdx)
		}
		ext.refCount.Store(1)
		retained = append(retained, ext)
	}

	// If any corrupt/short header file lies at or below durableHeadNum (before
	// checking coverage gaps so true header corruption surfaces ErrCorruptHeader),
	// fail closed immediately. Post-head uncommitted header stubs (size == 0, or
	// seq > maxCommittedSeq && fromBlock > durableHeadNum) are verified after
	// gap-free coverage of (coldCovered, durableHeadNum] passes.
	for _, bf := range badHeaderExtents {
		if bf.size == 0 {
			continue
		}
		if !bf.hasParsedName || bf.seq <= maxCommittedSeq || (bf.hasFromBlock && bf.fromBlock <= durableHeadNum) {
			releaseRetained()
			return bf.err
		}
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

	// Safe to unlink superseded CoW predecessors, 0-byte stubs, and strictly
	// post-head torn header files once coverage up to durableHeadNum is verified.
	for _, sup := range supersededCoW {
		if err := s.fs.removeFile(sup.path); err != nil {
			releaseRetained()
			return err
		}
		unlinkedAny = true
	}
	if len(supersededCoW) > 0 && len(discard) > 0 {
		if err := s.fs.syncDir(s.dir); err != nil {
			releaseRetained()
			return err
		}
	}
	for _, bf := range badHeaderExtents {
		discard = append(discard, bf.path)
	}
	for _, path := range discard {
		if err := s.fs.removeFile(path); err != nil {
			releaseRetained()
			return err
		}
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
	} else if durableHeadNum > 0 {
		s.hasBlockAnchor = true
		s.anchorBlock = durableHeadNum
		s.publishedHasBlockAnchor = true
		s.publishedAnchorBlock = durableHeadNum
	}
	s.nextSeq = max(s.nextSeq, maxSeq+1)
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

// truncatePlan stages a complete replacement without changing the
// published streams. Both writers and both extent lists stay locked through
// commit, including the tip rebuild, so ReclaimUpTo cannot close its inputs.
type truncatePlan struct {
	fs               journalFS
	dir, path, final string
	file             extentFile
	commit           func() error
}

func (p *truncatePlan) publish() error {
	if p.file == nil {
		return nil
	}
	if err := renameExtent(p.fs, p.file, p.path, p.final); err != nil {
		return err
	}
	p.path = p.final
	return p.fs.syncDir(p.dir)
}

func (p *truncatePlan) abort() error {
	if p.file == nil {
		return nil
	}
	return errors.Join(p.file.Close(), p.fs.removeFile(p.path), p.fs.syncDir(p.dir))
}

func (j *Journal) truncateStreams(height uint64) error {
	st, ct := j.state, j.callTrace
	if st != nil {
		st.writeMu.Lock()
		defer st.writeMu.Unlock()
	}
	if ct != nil {
		ct.writeMu.Lock()
		defer ct.writeMu.Unlock()
	}
	if err := j.recoveryErr.Load(); err != nil {
		return *err
	}
	if st != nil {
		st.mu.Lock()
		defer st.mu.Unlock()
	}
	if ct != nil {
		ct.truncateSeq.Add(1)
		defer ct.truncateSeq.Add(1)
		ct.mu.Lock()
		defer ct.mu.Unlock()
	}
	var a, b truncatePlan
	abort := func(err error) error { return errors.Join(err, j.latchRecovery(errors.Join(a.abort(), b.abort()))) }
	if st != nil {
		if err := st.prepareTruncateLocked(height, &a); err != nil {
			return abort(err)
		}
	}
	if ct != nil {
		if err := ct.prepareTruncateLocked(height, &b); err != nil {
			return abort(err)
		}
	} else if j.fs != nil {
		if err := trimDormantCallTraces(j.fs, j.cfg.Dir, height, false); err != nil {
			return abort(err)
		}
	}
	if err := a.publish(); err != nil {
		return abort(err)
	}
	if err := b.publish(); err != nil {
		return abort(err)
	}
	// After both directory syncs we must advance both watermarks even if
	// cleanup fails. Block further writes on any uncertain disk state.
	var err error
	if a.commit != nil {
		err = a.commit()
	}
	if b.commit != nil {
		err = errors.Join(err, b.commit())
	}
	return j.latchRecovery(err)
}

func isRetiredExtent(name string, matches func(string) bool) bool {
	original, retired := strings.CutSuffix(name, ".retired")
	return retired && matches(original)
}

// Keep pinned readers' lazy reopen path valid while removing the predecessor
// from discovery permanently, even if its replacement is itself reclaimed.
func retireExtent(fs journalFS, file extentFile, path *string, refs int64) error {
	if refs <= 1 {
		return nil
	}
	retired := *path + ".retired"
	if err := renameExtent(fs, file, *path, retired); err != nil {
		return err
	}
	*path = retired
	protectDetached(file)
	return nil
}

func (s *stateStream) TruncateTo(height uint64) error {
	return (&Journal{state: s}).truncateStreams(height)
}

func (s *stateStream) prepareTruncateLocked(height uint64, p *truncatePlan) error {
	if s.closed {
		return ErrJournalClosed
	}
	if s.pendingSync || len(s.dirtyExtents) > 0 {
		return ErrUnpublishedPending
	}
	var kept, removed []*stateExtent
	var target *stateExtent
	for _, e := range s.extents {
		if e.fromBlock <= height && e.publishedToBlock <= height {
			kept = append(kept, e)
			continue
		}
		removed = append(removed, e)
		if e.fromBlock <= height {
			target = e
		}
	}
	if target != nil {
		cutIdx := sort.Search(target.publishedBlocks, func(i int) bool { return target.blockDir[i].BlockNum > height })
		if cutIdx > 0 {
			lastKept := target.blockDir[cutIdx-1]
			newEndOff := lastKept.FrameOff + uint64(lastKept.FrameLen)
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

			// Copy-on-Write into a fresh monotonic-seq extent file so concurrent
			// pinned StateViews / ExtentHandles never observe in-place ftruncate
			// or stale sealedStateIndex publication on an unsealed active extent.
			newSeq := s.nextSeq
			finalName := stateExtentFileName(newSeq, target.fromBlock)
			finalPath := filepath.Join(s.dir, finalName)
			tmpPath := finalPath + ".cowtmp"
			_ = s.fs.removeFile(tmpPath)
			nf, createErr := s.fs.createFile(tmpPath)
			if createErr != nil {
				return createErr
			}
			newHdr := EncodeExtentHeader(ExtentHeader{
				Version:   FormatVersion,
				Kind:      StreamState,
				Seq:       newSeq,
				FromBlock: target.fromBlock,
				FromTxNum: target.fromTxNum,
			})

			p.fs, p.dir, p.path, p.final, p.file = s.fs, s.dir, tmpPath, finalPath, nf
			if err := copyExtentPrefixBytes(target.file, nf, newHdr, newEndOff); err != nil {
				return err
			}
			s.nextSeq++
			wf := nf
			var aIdx *activeStateIndex
			if !s.isSyncing() && s.activeIdxMax > 0 {
				aIdx = newActiveStateIndex(s.activeIdxMax)
				if rbErr := rebuildActiveStateIndex(wf, trimmedBlocks, aIdx); rbErr != nil {

					return rbErr
				}
			}
			newExt := &stateExtent{
				fs:                 s.fs,
				path:               finalPath,
				file:               wf,
				seq:                newSeq,
				fromBlock:          target.fromBlock,
				fromTxNum:          target.fromTxNum,
				writtenEndOff:      newEndOff,
				writtenDataEnd:     newEndOff,
				writtenToBlock:     lastKept.BlockNum,
				writtenToTxNum:     lastKept.EndTxNum,
				writtenRecords:     recCount,
				writtenPrevBytes:   prevBytes,
				writtenSealed:      false,
				writtenBlockDir:    trimmedBlocks,
				publishedBlocks:    len(trimmedBlocks),
				publishedEndOff:    newEndOff,
				publishedDataEnd:   newEndOff,
				publishedToBlock:   lastKept.BlockNum,
				publishedToTxNum:   lastKept.EndTxNum,
				publishedRecords:   recCount,
				publishedPrevBytes: prevBytes,
				publishedSealed:    false,
				publishedFileBytes: int64(newEndOff),
				blockDir:           append([]BlockMeta(nil), trimmedBlocks...),
				maxSealedIdxB:      s.maxSealedIdxB,
				cacheTracker:       s.cacheTracker,
			}
			if aIdx != nil {
				newExt.activeIdxPtr.Store(aIdx)
			}

			newExt.refCount.Store(1)
			kept = append(kept, newExt)
		}
	}
	p.commit = func() error {
		s.extents = kept
		if len(s.extents) == 0 {
			s.active = nil
			if s.publishedHasWritten && height >= s.publishedLastBlock {
				s.hasWritten = true
				s.lastBlock = s.publishedLastBlock
				s.lastEndTx = s.publishedLastEndTx
				s.hasBlockAnchor = false
				s.anchorBlock = 0
			} else if s.publishedHasBlockAnchor && height >= s.publishedAnchorBlock {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.hasBlockAnchor = true
				s.anchorBlock = s.publishedAnchorBlock
			} else if height > 0 && ((s.publishedHasWritten && height < s.publishedLastBlock) || (s.publishedHasBlockAnchor && height < s.publishedAnchorBlock)) {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.hasBlockAnchor = true
				s.anchorBlock = height
			} else {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.hasBlockAnchor = false
				s.anchorBlock = 0
			}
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
		s.publishedHasWritten = s.hasWritten
		s.publishedLastBlock = s.lastBlock
		s.publishedLastEndTx = s.lastEndTx
		s.publishedHasBlockAnchor = s.hasBlockAnchor
		s.publishedAnchorBlock = s.anchorBlock

		var err error
		for _, e := range removed {
			s.removeExtentFromBacklogLocked(e)
			e.detached = true
			e.unlinkOnRelease.Store(true)
			err = errors.Join(err, retireExtent(s.fs, e.file, &e.path, e.refCount.Load()), e.release())
		}
		if len(removed) > 0 {
			err = errors.Join(err, s.fs.syncDir(s.dir))
		}
		return err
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
	s.hasBlockAnchor = false
	s.anchorBlock = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedHasBlockAnchor = false
	s.publishedAnchorBlock = 0
	for _, ext := range all {
		ext.detached = true
		ext.countedInBacklog = false
		ext.unlinkOnRelease.Store(true)
	}
	s.resetBacklogLocked()
	s.mu.Unlock()

	var (
		pinnedNames map[string]struct{}
		err         error
	)
	for _, ext := range all {
		if ext.seq >= s.nextSeq {
			s.nextSeq = ext.seq + 1
		}
		err = errors.Join(err, retireExtent(s.fs, ext.file, &ext.path, ext.refCount.Load()), ext.release())
		if ext.refCount.Load() > 0 && ext.path != "" {
			if pinnedNames == nil {
				pinnedNames = make(map[string]struct{}, len(all))
			}
			pinnedNames[filepath.Base(ext.path)] = struct{}{}
		}
	}
	// Remove any stray unpinned .sjrn files on disk while advancing nextSeq past
	// any pre-existing sequence numbers so post-Reset creations never collide.
	if names, lerr := s.fs.listFiles(s.dir); lerr != nil {
		return errors.Join(err, lerr)
	} else {
		for _, name := range names {
			if seq, _, ok := parseStateExtentFileName(name); ok && seq >= s.nextSeq {
				s.nextSeq = seq + 1
			}
			if _, keep := pinnedNames[name]; keep || protectedPath(s.fs, filepath.Join(s.dir, name)) {
				continue
			}
			if isStateExtentFileName(name) || isRetiredExtent(name, isStateExtentFileName) || strings.HasSuffix(name, ".cowtmp") {
				err = errors.Join(err, s.fs.removeFile(filepath.Join(s.dir, name)))
			}
		}
	}
	err = errors.Join(err, s.fs.syncDir(s.dir))
	return err
}

// --- CallTrace Stream Recovery, TruncateTo & Reset ---

func (s *callTraceStream) Recover(durableHeadNum, coldCovered uint64) error {
	return s.recover(durableHeadNum, coldCovered, false)
}

// TruncateDormantCallTraceDir rewinds the calltrace subdirectory of a
// journal root while its writer is disabled. Missing coverage is expected.
func TruncateDormantCallTraceDir(dir string, maxBlock uint64) error {
	if dir == "" {
		return errors.New("archivejournal: missing journal directory")
	}
	return trimDormantCallTraces(newDiskFS(0), dir, maxBlock, false)
}

func trimDormantCallTraces(fs journalFS, dir string, height uint64, wipe bool) error {
	dir = filepath.Join(dir, "calltrace")
	names, err := fs.listFiles(dir)
	if err != nil || len(names) == 0 {
		return err
	}
	if !wipe {
		s, err := newCallTraceStream(fs, dir, Config{}.withDefaults())
		if err != nil {
			return err
		}
		s.tipIdx = nil
		if err := errors.Join(s.recover(height, 0, true), s.Close()); err != nil {
			return err
		}
	}
	for _, name := range names {
		if isTipChunkFileName(name) || (wipe && (isCallTraceExtentFileName(name) || strings.HasSuffix(name, ".cowtmp") || isRetiredExtent(name, isCallTraceExtentFileName))) {
			if err := fs.removeFile(filepath.Join(dir, name)); err != nil {
				return err
			}
		}
	}
	return fs.syncDir(dir)
}

func (s *callTraceStream) recover(durableHeadNum, coldCovered uint64, dormant bool) error {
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
	s.hasBlockAnchor = false
	s.anchorBlock = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedLastTxCount = 0
	s.publishedHasBlockAnchor = false
	s.publishedAnchorBlock = 0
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
		found            []discoveredExtent
		unlinkedAny      bool
		maxSeq           uint64
		maxCommittedSeq  uint64
		badHeaderExtents []deferredBadExtent
	)

	for _, name := range names {
		if strings.HasSuffix(name, ".cowtmp") || isRetiredExtent(name, isCallTraceExtentFileName) && !protectedPath(s.fs, filepath.Join(s.dir, name)) {
			_ = s.fs.removeFile(filepath.Join(s.dir, name))
			unlinkedAny = true
			continue
		}
		if !isCallTraceExtentFileName(name) {
			continue
		}
		path := filepath.Join(s.dir, name)
		parsedEpoch, parsedSeq, parsedOK := parseCallTraceExtentFileName(name)
		if parsedOK && parsedSeq > maxSeq {
			maxSeq = parsedSeq
		}
		epochFirstBlk := parsedEpoch * s.epochBlocks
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
			badHeaderExtents = append(badHeaderExtents, deferredBadExtent{
				name:          name,
				path:          path,
				size:          sz,
				seq:           parsedSeq,
				fromBlock:     epochFirstBlk,
				hasFromBlock:  false,
				hasParsedName: parsedOK,
				err:           fmt.Errorf("%w: %s truncated header (%d bytes)", ErrCorruptHeader, name, sz),
			})
			continue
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
			} else {
				err = fmt.Errorf("%s: %w", name, err)
			}
			badHeaderExtents = append(badHeaderExtents, deferredBadExtent{
				name:          name,
				path:          path,
				size:          sz,
				seq:           parsedSeq,
				fromBlock:     epochFirstBlk,
				hasFromBlock:  false,
				hasParsedName: parsedOK,
				err:           err,
			})
			continue
		}
		if hdr.Seq > maxSeq {
			maxSeq = hdr.Seq
		}
		if hdr.FromBlock <= durableHeadNum && hdr.Seq > maxCommittedSeq {
			maxCommittedSeq = hdr.Seq
		}
		found = append(found, discoveredExtent{name: name, path: path, size: sz, hdr: hdr})
	}

	// A .cjrn name contains the epoch but not FromBlock. A nonzero
	// damaged higher-sequence header in this epoch could be a replacement.
	// Reject it before scanning or truncating any possible predecessor.
	for _, bf := range badHeaderExtents {
		if bf.size == 0 {
			continue
		}
		if !bf.hasParsedName || bf.seq <= maxCommittedSeq || bf.size > ExtentHeaderSize {
			return bf.err
		}
		if dormant || bf.fromBlock <= durableHeadNum {
			f, err := s.fs.openFile(bf.path, false)
			if err != nil {
				return err
			}
			zero, err := zeroSuffix(f, 0, uint64(bf.size))
			_ = f.Close()
			if err != nil || !zero {
				return errors.Join(bf.err, err)
			}
		}
	}
	var discard []string
	found, supersededCoW := resolveRecoveryExtents(found, durableHeadNum, coldCovered)

	var retained []*callTraceExtent
	releaseRetained := func() {
		for _, e := range retained {
			_ = e.release()
		}
	}

	for idx := range found {
		d := &found[idx]
		if d.hdr.FromBlock > durableHeadNum {
			discard = append(discard, d.path)
			continue
		}

		isTailExtent := true
		for j := idx + 1; j < len(found); j++ {
			if found[j].hdr.FromBlock <= durableHeadNum {
				isTailExtent = false
				break
			}
		}

		rf, err := s.fs.openFile(d.path, false)
		if err != nil {
			releaseRetained()
			return err
		}

		footer, blocks, hasFooterMagic, structuralErr, ftrErr := inspectSealedExtentTrailer(rf, d.hdr, d.size, CallTraceFrameHeaderSize, false)
		if ftrErr != nil && (!isTailExtent || structuralErr) {
			_ = rf.Close()
			releaseRetained()
			return fmt.Errorf("%s: %w", d.name, ftrErr)
		}
		sealedOK := hasFooterMagic && ftrErr == nil

		if sealedOK && footer.ToBlock <= durableHeadNum {
			if coldCovered > 0 && footer.ToBlock <= coldCovered {
				_ = rf.Close()
				discard = append(discard, d.path)
				continue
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

		if !isTailExtent {
			for j := idx + 1; j < len(found); j++ {
				if found[j].hdr.FromBlock <= durableHeadNum {
					releaseRetained()
					return fmt.Errorf("%w: unsealed calltrace extent %s followed by %s <= head %d", ErrCorruptFooter, d.name, found[j].name, durableHeadNum)
				}
			}
		}

		wf, err := s.fs.openFile(d.path, true)
		if err != nil {
			releaseRetained()
			return err
		}
		blocks, validEndOff, maxTx, err := scanAndTruncateCallTraceExtent(wf, d.hdr, uint64(d.size), durableHeadNum, dormant)
		if err != nil {
			_ = wf.Close()
			releaseRetained()
			return fmt.Errorf("%s: %w", d.name, err)
		}
		if len(blocks) == 0 {
			_ = wf.Close()
			discard = append(discard, d.path)
			continue
		}
		lastValidBlock := blocks[len(blocks)-1].BlockNum
		if coldCovered > 0 && lastValidBlock <= coldCovered {
			_ = wf.Close()
			discard = append(discard, d.path)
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
	}

	// Verify gap-free contiguity across (coldCovered, durableHeadNum].
	if !dormant && durableHeadNum > coldCovered {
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

	for _, sup := range supersededCoW {
		if err := s.fs.removeFile(sup.path); err != nil {
			releaseRetained()
			return err
		}
		unlinkedAny = true
	}
	if len(supersededCoW) > 0 && len(discard) > 0 {
		if err := s.fs.syncDir(s.dir); err != nil {
			releaseRetained()
			return err
		}
	}
	for _, bf := range badHeaderExtents {
		discard = append(discard, bf.path)
	}
	for _, path := range discard {
		if err := s.fs.removeFile(path); err != nil {
			releaseRetained()
			return err
		}
		unlinkedAny = true
	}
	if unlinkedAny {
		if err := s.fs.syncDir(s.dir); err != nil {
			releaseRetained()
			return err
		}
	}

	// Recover live-tip .ctip chunks (verifying block-hash binding against
	// recovered .cjrn extents) and rebuild tail activeHits if !SyncActive.
	if s.tipIdx != nil {
		lookupHash := func(blockNum uint64) (common.Hash, bool) {
			i := sort.Search(len(retained), func(i int) bool {
				return retained[i].publishedToBlock >= blockNum
			})
			if i >= len(retained) {
				return common.Hash{}, false
			}
			bm, ok := findBlockMeta(retained[i].blockDir[:retained[i].publishedBlocks], blockNum)
			if !ok {
				return common.Hash{}, false
			}
			return bm.BlockHash, true
		}
		if err := s.tipIdx.RecoverTipChunks(durableHeadNum, coldCovered, lookupHash); err != nil {
			s.tipIdx.RecordWriteError()
			s.tipIdx.DropActive()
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
	} else if durableHeadNum > 0 {
		s.hasBlockAnchor = true
		s.anchorBlock = durableHeadNum
		s.publishedHasBlockAnchor = true
		s.publishedAnchorBlock = durableHeadNum
	}
	s.nextSeq = max(s.nextSeq, maxSeq+1)
	s.mu.Unlock()
	return nil
}

func scanAndTruncateCallTraceExtent(f extentFile, hdr ExtentHeader, fileSize, durableHeadNum uint64, dormant bool) ([]BlockMeta, uint64, uint64, error) {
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
	// A disabled stream may have stopped cleanly before the rewind height.
	if lastBlk := blocks[len(blocks)-1].BlockNum; lastBlk < durableHeadNum && !(dormant && validEndOff == fileSize) {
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
				s.tipIdx.RecordWriteError()
				s.tipIdx.DropActive()
				return nil
			}
		}
	}
	return nil
}

func (s *callTraceStream) TruncateTo(height uint64) error {
	return (&Journal{callTrace: s}).truncateStreams(height)
}

func (s *callTraceStream) prepareTruncateLocked(height uint64, p *truncatePlan) error {
	if s.closed {
		return ErrJournalClosed
	}
	if s.pendingSync || len(s.dirtyExtents) > 0 {
		return ErrUnpublishedPending
	}
	var kept, removed []*callTraceExtent
	var target *callTraceExtent
	for _, e := range s.extents {
		if e.fromBlock <= height && e.publishedToBlock <= height {
			kept = append(kept, e)
			continue
		}
		removed = append(removed, e)
		if e.fromBlock <= height {
			target = e
		}
	}
	if target != nil {
		cutIdx := sort.Search(target.publishedBlocks, func(i int) bool { return target.blockDir[i].BlockNum > height })
		if cutIdx > 0 {
			lastKept := target.blockDir[cutIdx-1]
			newEndOff := lastKept.FrameOff + uint64(lastKept.FrameLen)
			trimmedBlocks := append([]BlockMeta(nil), target.blockDir[:cutIdx]...)
			maxKeptTx := target.fromTxNum
			for _, bm := range trimmedBlocks {
				if bm.EndTxNum > maxKeptTx {
					maxKeptTx = bm.EndTxNum
				}
			}

			// Copy-on-Write into a fresh monotonic-seq .cjrn file so concurrent
			// pinned CallTraceViews / ExtentHandles stay immutable.
			newSeq := s.nextSeq
			finalName := callTraceExtentFileName(target.epochID, newSeq)
			finalPath := filepath.Join(s.dir, finalName)
			tmpPath := finalPath + ".cowtmp"
			_ = s.fs.removeFile(tmpPath)
			nf, createErr := s.fs.createFile(tmpPath)
			if createErr != nil {
				return createErr
			}
			newHdr := EncodeExtentHeader(ExtentHeader{
				Version:   FormatVersion,
				Kind:      StreamCallTrace,
				Seq:       newSeq,
				FromBlock: target.fromBlock,
				FromTxNum: target.fromTxNum,
				EpochID:   target.epochID,
			})

			p.fs, p.dir, p.path, p.final, p.file = s.fs, s.dir, tmpPath, finalPath, nf
			if err := copyExtentPrefixBytes(target.file, nf, newHdr, newEndOff); err != nil {
				return err
			}
			s.nextSeq++
			wf := nf
			newExt := &callTraceExtent{
				fs:                 s.fs,
				path:               finalPath,
				file:               wf,
				seq:                newSeq,
				epochID:            target.epochID,
				fromBlock:          target.fromBlock,
				fromTxNum:          target.fromTxNum,
				writtenEndOff:      newEndOff,
				writtenDataEnd:     newEndOff,
				writtenToBlock:     lastKept.BlockNum,
				writtenToTxNum:     maxKeptTx,
				writtenRecords:     uint64(len(trimmedBlocks)),
				writtenSealed:      false,
				writtenBlockDir:    trimmedBlocks,
				publishedBlocks:    len(trimmedBlocks),
				publishedEndOff:    newEndOff,
				publishedDataEnd:   newEndOff,
				publishedToBlock:   lastKept.BlockNum,
				publishedToTxNum:   maxKeptTx,
				publishedRecords:   uint64(len(trimmedBlocks)),
				publishedSealed:    false,
				publishedFileBytes: int64(newEndOff),
				blockDir:           append([]BlockMeta(nil), trimmedBlocks...),
			}

			newExt.refCount.Store(1)
			kept = append(kept, newExt)
		}
	}
	p.commit = func() error {
		s.extents = kept
		if len(s.extents) == 0 {
			s.active = nil
			if s.publishedHasWritten && height >= s.publishedLastBlock {
				s.hasWritten = true
				s.lastBlock = s.publishedLastBlock
				s.lastEndTx = s.publishedLastEndTx
				s.lastTxCount = s.publishedLastTxCount
				s.hasBlockAnchor = false
				s.anchorBlock = 0
			} else if s.publishedHasBlockAnchor && height >= s.publishedAnchorBlock {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.lastTxCount = 0
				s.hasBlockAnchor = true
				s.anchorBlock = s.publishedAnchorBlock
			} else if height > 0 && ((s.publishedHasWritten && height < s.publishedLastBlock) || (s.publishedHasBlockAnchor && height < s.publishedAnchorBlock)) {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.lastTxCount = 0
				s.hasBlockAnchor = true
				s.anchorBlock = height
			} else {
				s.hasWritten = false
				s.lastBlock = 0
				s.lastEndTx = 0
				s.lastTxCount = 0
				s.hasBlockAnchor = false
				s.anchorBlock = 0
			}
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
		s.publishedHasWritten = s.hasWritten
		s.publishedLastBlock = s.lastBlock
		s.publishedLastEndTx = s.lastEndTx
		s.publishedLastTxCount = s.lastTxCount
		s.publishedHasBlockAnchor = s.hasBlockAnchor
		s.publishedAnchorBlock = s.anchorBlock

		var err error
		for _, e := range removed {
			s.removeExtentFromBacklogLocked(e)
			e.detached = true
			e.unlinkOnRelease.Store(true)
			err = errors.Join(err, retireExtent(s.fs, e.file, &e.path, e.refCount.Load()), e.release())
		}
		if len(removed) > 0 {
			err = errors.Join(err, s.fs.syncDir(s.dir))
		}

		if s.tipIdx != nil {
			if _, tipErr := s.tipIdx.TruncateAbove(height); tipErr != nil {
				s.tipIdx.RecordWriteError()
				s.tipIdx.DropActive()
			}
			if !s.isSyncing() && len(s.extents) > 0 {
				from := s.extents[0].fromBlock
				if last, ok := s.tipIdx.HighestChunkToBlock(); ok {
					from = max(from, last+1)
				}
				err = errors.Join(err, s.rebuildTipIndexTail(s.extents, from))
			}
		}
		return err
	}
	return nil
}

func (s *callTraceStream) Reset() error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if s.closed {
		return ErrJournalClosed
	}
	s.truncateSeq.Add(1)
	defer s.truncateSeq.Add(1)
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
	s.hasBlockAnchor = false
	s.anchorBlock = 0
	s.publishedHasWritten = false
	s.publishedLastBlock = 0
	s.publishedLastEndTx = 0
	s.publishedLastTxCount = 0
	s.publishedHasBlockAnchor = false
	s.publishedAnchorBlock = 0
	for _, ext := range all {
		ext.detached = true
		ext.countedInBacklog = false
		ext.unlinkOnRelease.Store(true)
	}
	s.resetBacklogLocked()
	s.mu.Unlock()

	var (
		pinnedNames map[string]struct{}
		err         error
	)
	for _, ext := range all {
		if ext.seq >= s.nextSeq {
			s.nextSeq = ext.seq + 1
		}
		err = errors.Join(err, retireExtent(s.fs, ext.file, &ext.path, ext.refCount.Load()), ext.release())
		if ext.refCount.Load() > 0 && ext.path != "" {
			if pinnedNames == nil {
				pinnedNames = make(map[string]struct{}, len(all))
			}
			pinnedNames[filepath.Base(ext.path)] = struct{}{}
		}
	}
	if s.tipIdx != nil {
		pinnedTips, tErr := s.tipIdx.Reset()
		err = errors.Join(err, tErr)
		for name := range pinnedTips {
			if pinnedNames == nil {
				pinnedNames = make(map[string]struct{}, len(pinnedTips))
			}
			pinnedNames[name] = struct{}{}
		}
	}
	if names, lerr := s.fs.listFiles(s.dir); lerr != nil {
		return errors.Join(err, lerr)
	} else {
		for _, name := range names {
			if _, seq, ok := parseCallTraceExtentFileName(name); ok && seq >= s.nextSeq {
				s.nextSeq = seq + 1
			}
			if s.tipIdx != nil && isTipChunkFileName(name) {
				if seq := parseTipChunkFileSeq(name); seq > 0 {
					s.tipIdx.bumpNextSeqAtLeast(seq + 1)
				}
			}
			if _, keep := pinnedNames[name]; keep || protectedPath(s.fs, filepath.Join(s.dir, name)) {
				continue
			}
			if isCallTraceExtentFileName(name) || isRetiredExtent(name, isCallTraceExtentFileName) || isTipChunkFileName(name) || strings.HasSuffix(name, ".cowtmp") {
				err = errors.Join(err, s.fs.removeFile(filepath.Join(s.dir, name)))
			}
		}
	}
	err = errors.Join(err, s.fs.syncDir(s.dir))
	return err
}

func discoverActiveReadOnlyStateExtents(dir string) ([]discoveredExtent, error) {
	if dir == "" {
		return nil, nil
	}
	stateDir := filepath.Join(dir, "state")
	entries, err := os.ReadDir(stateDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var found []discoveredExtent
	for _, entry := range entries {
		if entry.IsDir() || !isStateExtentFileName(entry.Name()) {
			continue
		}
		path := filepath.Join(stateDir, entry.Name())
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		st, err := f.Stat()
		if err != nil {
			_ = f.Close()
			return nil, err
		}
		sz := st.Size()
		if sz < ExtentHeaderSize {
			_ = f.Close()
			continue
		}
		var hdrRaw [ExtentHeaderSize]byte
		if _, err := f.ReadAt(hdrRaw[:], 0); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%w: read %s header: %w", ErrCorruptHeader, entry.Name(), err)
		}
		_ = f.Close()
		hdr, err := DecodeExtentHeader(hdrRaw[:])
		if err != nil || hdr.Kind != StreamState {
			if err == nil {
				err = fmt.Errorf("%w: unexpected stream kind %s in %s", ErrCorruptHeader, hdr.Kind, entry.Name())
			}
			return nil, fmt.Errorf("%s: %w", entry.Name(), err)
		}
		found = append(found, discoveredExtent{name: entry.Name(), path: path, size: sz, hdr: hdr})
	}
	if len(found) == 0 {
		return nil, nil
	}
	active, _ := resolveCoWSupersededExtents(found)
	slices.SortFunc(active, func(a, b discoveredExtent) int {
		if c := cmp.Compare(a.hdr.FromBlock, b.hdr.FromBlock); c != 0 {
			return c
		}
		return cmp.Compare(a.hdr.Seq, b.hdr.Seq)
	})
	return active, nil
}

func emitReadOnlyStateFrame(f *os.File, off, frameLen uint64, fn func(*rawdb.StateDomainChange) (bool, error)) (bool, error) {
	sr := io.NewSectionReader(f, int64(off), int64(frameLen))
	var rows []*rawdb.StateDomainChange
	err := ScanStateExtentFrames(sr, off, off+frameLen, nil, func(hdr StateFrameHeader, txNum, seq uint64, logicalKey []byte, prevExists bool, _ uint64, prevLen uint32, prevReader io.Reader) error {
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
		rows = append(rows, ch)
		return nil
	})
	if err != nil {
		return false, err
	}
	for _, ch := range rows {
		cont, cbErr := fn(ch)
		if cbErr != nil || !cont {
			return false, cbErr
		}
	}
	return true, nil
}

type readOnlyIndexedExtent struct {
	name      string
	path      string
	fromBlock uint64
	toBlock   uint64
	blocks    []BlockMeta
}

// ReadOnlyStateJournalIndex pre-indexes the active CoW branch of <dir>/state/*.sjrn
// once in read-only mode (verifying sealed BlockDirs and active-tail frame CRCs)
// so offline batch consumers (`db-compare --as-of-overlay-dir` and `gtron
// backfill-call-traces`) serve O(log N) block lookups, coverage checks, and
// range scans without repeated directory scans or quadratic active-tail re-scans.
type ReadOnlyStateJournalIndex struct {
	extents []readOnlyIndexedExtent
}

// OpenReadOnlyStateJournalIndex builds a reusable read-only block directory over
// all surviving active .sjrn extents in <dir>/state. Returns an empty non-nil
// index when dir is empty or <dir>/state does not exist.
func OpenReadOnlyStateJournalIndex(dir string) (*ReadOnlyStateJournalIndex, error) {
	active, err := discoverActiveReadOnlyStateExtents(dir)
	if err != nil || len(active) == 0 {
		return &ReadOnlyStateJournalIndex{}, err
	}
	return indexReadOnlyStateExtents(active, true)
}

func indexReadOnlyStateExtents(active []discoveredExtent, includesTail bool) (*ReadOnlyStateJournalIndex, error) {
	indexed := make([]readOnlyIndexedExtent, 0, len(active))
	for idx := range active {
		d := &active[idx]
		isTail := includesTail && idx == len(active)-1
		f, err := os.Open(d.path)
		if err != nil {
			return nil, err
		}
		footer, blocks, hasFooterMagic, structuralErr, ftrErr := inspectSealedExtentTrailer(f, d.hdr, d.size, StateFrameHeaderSize, true)
		if ftrErr != nil && (!isTail || structuralErr) {
			_ = f.Close()
			return nil, fmt.Errorf("%s: %w", d.name, ftrErr)
		}
		if hasFooterMagic && ftrErr == nil {
			_ = f.Close()
			if len(blocks) > 0 {
				indexed = append(indexed, readOnlyIndexedExtent{
					name:      d.name,
					path:      d.path,
					fromBlock: blocks[0].BlockNum,
					toBlock:   footer.ToBlock,
					blocks:    blocks,
				})
			}
			continue
		}

		// Unsealed active tail extent: verify every complete frame once so all
		// subsequent block lookups and coverage checks are O(log N) and fail-closed.
		off := uint64(ExtentHeaderSize)
		fileSize := uint64(d.size)
		var (
			tailBlocks []BlockMeta
			hdrBuf     [StateFrameHeaderSize]byte
		)
		for off+StateFrameHeaderSize <= fileSize {
			if _, err := f.ReadAt(hdrBuf[:], int64(off)); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					break
				}
				_ = f.Close()
				return nil, fmt.Errorf("%s: read state frame header at %d: %w", d.name, off, err)
			}
			fh, err := DecodeStateFrameHeader(hdrBuf[:])
			if err != nil {
				// Only an entirely zero preallocated suffix may hide a full bad header.
				if zero, readErr := zeroSuffix(f, off, fileSize); readErr != nil || !zero {
					_ = f.Close()
					return nil, fmt.Errorf("%s: invalid frame at %d: %w", d.name, off, errors.Join(err, readErr))
				}
				break
			}
			frameLen := uint64(StateFrameHeaderSize) + uint64(fh.PayloadLen)
			if frameLen > fileSize-off {
				break
			}
			bm := BlockMeta{
				BlockNum:   fh.BlockNum,
				BlockHash:  fh.BlockHash,
				BeginTxNum: fh.BeginTxNum,
				EndTxNum:   fh.EndTxNum,
				FrameOff:   off,
				FrameLen:   uint32(frameLen),
				RowCount:   fh.RowCount,
			}
			if _, _, _, verr := VerifyStateFrameAndExtract(f, bm, 0, 0, false, 0, 0); verr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("%s: invalid frame at %d: %w", d.name, off, verr)
			}
			if len(tailBlocks) > 0 && (bm.BlockNum == 0 || bm.BlockNum != tailBlocks[len(tailBlocks)-1].BlockNum+1) {
				_ = f.Close()
				return nil, fmt.Errorf("%s: %w: tail block %d after %d", d.name, ErrNonMonotonicBlock, bm.BlockNum, tailBlocks[len(tailBlocks)-1].BlockNum)
			}
			tailBlocks = append(tailBlocks, bm)
			off += frameLen
		}
		_ = f.Close()
		if len(tailBlocks) > 0 {
			indexed = append(indexed, readOnlyIndexedExtent{
				name:      d.name,
				path:      d.path,
				fromBlock: tailBlocks[0].BlockNum,
				toBlock:   tailBlocks[len(tailBlocks)-1].BlockNum,
				blocks:    tailBlocks,
			})
		}
	}
	return &ReadOnlyStateJournalIndex{extents: indexed}, nil
}

// HasBlock reports whether blockNum has a verified state frame in the journal.
func (idx *ReadOnlyStateJournalIndex) HasBlock(blockNum uint64) bool {
	_, ok := idx.lookupBlockMeta(blockNum)
	return ok
}

func (idx *ReadOnlyStateJournalIndex) lookupBlockMeta(blockNum uint64) (BlockMeta, bool) {
	if idx == nil || len(idx.extents) == 0 {
		return BlockMeta{}, false
	}
	ePos := sort.Search(len(idx.extents), func(i int) bool {
		return idx.extents[i].toBlock >= blockNum
	})
	for i := ePos; i < len(idx.extents); i++ {
		ext := &idx.extents[i]
		if ext.fromBlock > blockNum {
			break
		}
		bPos := sort.Search(len(ext.blocks), func(j int) bool {
			return ext.blocks[j].BlockNum >= blockNum
		})
		if bPos < len(ext.blocks) && ext.blocks[bPos].BlockNum == blockNum {
			return ext.blocks[bPos], true
		}
	}
	return BlockMeta{}, false
}

// ReadStateTxRange returns the CRC-verified StateTxRange for blockNum in O(log N).
func (idx *ReadOnlyStateJournalIndex) ReadStateTxRange(blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	if idx == nil || len(idx.extents) == 0 {
		return nil, false, nil
	}
	ePos := sort.Search(len(idx.extents), func(i int) bool {
		return idx.extents[i].toBlock >= blockNum
	})
	for i := ePos; i < len(idx.extents); i++ {
		ext := &idx.extents[i]
		if ext.fromBlock > blockNum {
			break
		}
		bPos := sort.Search(len(ext.blocks), func(j int) bool {
			return ext.blocks[j].BlockNum >= blockNum
		})
		if bPos < len(ext.blocks) && ext.blocks[bPos].BlockNum == blockNum {
			bm := ext.blocks[bPos]
			f, err := os.Open(ext.path)
			if err != nil {
				return nil, false, err
			}
			_, fh, verr := VerifyAndReadStateFrame(f, bm)
			_ = f.Close()
			if verr != nil {
				return nil, false, fmt.Errorf("%s: verify block %d: %w", ext.name, blockNum, verr)
			}
			return &rawdb.StateTxRange{
				BlockNum:   fh.BlockNum,
				BlockHash:  fh.BlockHash,
				BeginTxNum: fh.BeginTxNum,
				EndTxNum:   fh.EndTxNum,
			}, true, nil
		}
	}
	return nil, false, nil
}

// IterateStateDomainChanges streams CRC-verified StateDomainChange rows in
// [fromBlock, toBlock] in ascending (BlockNum, TxNum, Seq) order.
func (idx *ReadOnlyStateJournalIndex) IterateStateDomainChanges(
	ctx context.Context,
	fromBlock, toBlock uint64,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if idx == nil || len(idx.extents) == 0 || toBlock < fromBlock || fn == nil {
		return nil
	}
	eStart := sort.Search(len(idx.extents), func(i int) bool {
		return idx.extents[i].toBlock >= fromBlock
	})
	for i := eStart; i < len(idx.extents); i++ {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		ext := &idx.extents[i]
		if ext.fromBlock > toBlock {
			break
		}
		startPos := sort.Search(len(ext.blocks), func(j int) bool {
			return ext.blocks[j].BlockNum >= fromBlock
		})
		f, err := os.Open(ext.path)
		if err != nil {
			return err
		}
		for j := startPos; j < len(ext.blocks); j++ {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					_ = f.Close()
					return err
				}
			}
			bm := ext.blocks[j]
			if bm.BlockNum > toBlock {
				break
			}
			if bm.RowCount == 0 {
				continue
			}
			cont, emitErr := emitReadOnlyStateFrame(f, bm.FrameOff, uint64(bm.FrameLen), fn)
			if emitErr != nil {
				_ = f.Close()
				return fmt.Errorf("%s: block %d: %w", ext.name, bm.BlockNum, emitErr)
			}
			if !cont {
				_ = f.Close()
				return nil
			}
		}
		_ = f.Close()
	}
	return nil
}

// ReadStateTxRangeReadOnly resolves blockNum's CRC-verified StateTxRange directly
// from on-disk .sjrn extents under <dir>/state without creating directories,
// truncating files, or unlinking extents. Used by read-only offline tools such
// as `gtron snapshot build-latest`.
func ReadStateTxRangeReadOnly(dir string, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	active, err := discoverActiveReadOnlyStateExtents(dir)
	if err != nil {
		return nil, false, err
	}
	// Only the last extent starting at or below the requested block can
	// contain it. Avoid loading every sealed directory for a point lookup.
	end := sort.Search(len(active), func(i int) bool { return active[i].hdr.FromBlock > blockNum })
	if end == 0 {
		return nil, false, nil
	}
	idx, err := indexReadOnlyStateExtents(active[end-1:end], end == len(active))
	if err != nil {
		return nil, false, err
	}
	return idx.ReadStateTxRange(blockNum)
}

// IterateStateDomainChangesByBlockRangeReadOnly streams CRC32C-verified
// StateDomainChange rows for blocks in [fromBlock, toBlock] in ascending
// (BlockNum, TxNum, Seq) order directly from <dir>/state/*.sjrn without
// creating directories, truncating files, or unlinking extents. Used by
// read-only offline tools (db-compare --as-of-overlay-dir and backfill-call-traces).
func IterateStateDomainChangesByBlockRangeReadOnly(
	ctx context.Context,
	dir string,
	fromBlock, toBlock uint64,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if dir == "" || toBlock < fromBlock || fn == nil {
		return nil
	}
	idx, err := OpenReadOnlyStateJournalIndex(dir)
	if err != nil {
		return err
	}
	return idx.IterateStateDomainChanges(ctx, fromBlock, toBlock, fn)
}

func zeroSuffix(f io.ReaderAt, off, size uint64) (bool, error) {
	var buf [4096]byte
	for off < size {
		n := min(size-off, uint64(len(buf)))
		if _, err := f.ReadAt(buf[:n], int64(off)); err != nil {
			return false, err
		}
		for _, b := range buf[:n] {
			if b != 0 {
				return false, nil
			}
		}
		off += n
	}
	return true, nil
}
