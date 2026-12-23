package snapshots

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

func hasKeyClusteredCompactionSource(sources []stateDomainChangeBinaryCompactionSource) bool {
	for _, s := range sources {
		if s.segmentHeader.version == stateDomainChangeBinaryVersionV7 {
			return true
		}
	}
	return false
}

type v7MergeHeapItem struct {
	streamIdx int
	rec       historyKeyClusteredStreamRecord
}

type v7MergeHeap []v7MergeHeapItem

func (h v7MergeHeap) Len() int { return len(h) }
func (h v7MergeHeap) Less(i, j int) bool {
	if cmp := bytes.Compare(h[i].rec.key, h[j].rec.key); cmp != 0 {
		return cmp < 0
	}
	return h[i].streamIdx < h[j].streamIdx
}
func (h v7MergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *v7MergeHeap) Push(x any)   { *h = append(*h, x.(v7MergeHeapItem)) }
func (h *v7MergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// writeCompactedHistoryKeyClusteredFiles merges contiguous sources (pure V7+V7
// via zero-ETL k-way heap merge, or mixed V1..V6+V7 via bounded ETL) into a
// single self-indexed V7 (.seg gtkcseg1) + V13 (.kv gtsdckv1 v13) pair.
func writeCompactedHistoryKeyClusteredFiles(
	ctx context.Context,
	dir string,
	cfg DomainCfg,
	selection historyCompactionSelection,
	sources []stateDomainChangeBinaryCompactionSource,
	progress *historyCompactionProgress,
) (segRef SegmentRef, idxRef SegmentRef, accessorRef SegmentRef, err error) {
	ref := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentHistory,
		FromTxNum:        selection.fromTxNum,
		ToTxNum:          selection.toTxNum,
		AggregationSteps: selection.aggregationSteps,
		Path:             cfg.HistoryPath(selection.fromTxNum, selection.toTxNum),
	}
	totalRecords, err := stateDomainChangeBinaryCompactionRecordCount(sources)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if totalRecords > math.MaxUint32 {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: compacted V7 record count %d exceeds uint32", totalRecords)
	}
	progress.setRecordTotal(totalRecords)

	baseAbs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	allV7 := true
	for _, s := range sources {
		if s.segmentHeader.version != stateDomainChangeBinaryVersionV7 {
			allV7 = false
			break
		}
	}

	writeTxRanges := func(dst io.Writer) (uint64, error) {
		var written uint64
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		err := iterateMergedStateDomainChangeBinaryCompactionTxRanges(ctx, dir, sources, func(row *rawdb.StateTxRange) error {
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
				return err
			}
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return err
			}
			written++
			return nil
		})
		return written, err
	}

	var built historyKeyClusteredBuiltFiles
	if allV7 {
		built, err = compactPureV7SourcesToKeyClustered(ctx, dir, filepath.Dir(baseAbs), filepath.Base(baseAbs), ref, sources, progress, writeTxRanges)
	} else {
		built, err = compactMixedSourcesToKeyClustered(ctx, dir, filepath.Dir(baseAbs), filepath.Base(baseAbs), ref, selection, sources, progress, totalRecords, writeTxRanges)
	}
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	defer func() {
		if built.SegTmpPath != "" {
			_ = os.Remove(built.SegTmpPath)
		}
		if built.AccTmpPath != "" {
			_ = os.Remove(built.AccTmpPath)
		}
	}()

	var outputs []SegmentRef
	localPending := newPendingOutputScope(dir)
	endBuild := func() {}
	defer func() {
		endBuild()
		if err == nil {
			handoffPendingOutputsToContext(ctx, dir, localPending, outputs...)
			localPending.Release()
			return
		}
		created := localPending.ReleaseForCleanup()
		toReclaim := make([]builtOutputCleanupCandidate, 0, len(created))
		for _, output := range created {
			if output.ref.Path == "" {
				output.releaseResources()
				continue
			}
			activeInput := false
			for _, candidate := range selection.candidates {
				activeInput = activeInput || output.ref.Path == candidate.history.Path
				for _, companion := range candidate.companions {
					activeInput = activeInput || output.ref.Path == companion.Path
				}
			}
			if activeInput {
				output.releaseResources()
				continue
			}
			toReclaim = append(toReclaim, output)
		}
		if len(toReclaim) > 0 {
			queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, toReclaim...)
		}
	}()

	segRef = ref
	segRef.Size = built.SegSize
	segRef.Checksum = built.SegChecksum
	segRef.Rows = built.RecordCount
	segRef.Path = contentAddressedSnapshotPath(ref.Path, segRef.Checksum)
	if err = validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	accessorRef = SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
		Size:             built.AccSize,
		Checksum:         built.AccChecksum,
		Rows:             built.RecordCount,
		SelfIndexed:      true,
	}
	if err = validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	progress.setPhase(historyCompactionPhaseFinalizeHistory)
	endBuild = beginPendingSnapshotBuild(dir)
	segOutcome, installErr := installImmutableSnapshotFile(dir, segRef.Path, built.SegTmpPath, segRef.Size, segRef.Checksum, localPending)
	if segOutcome.SrcConsumed {
		built.SegTmpPath = ""
	}
	if installErr != nil {
		err = installErr
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	outputs = append(outputs, segRef)
	localPending.PinRefs(segRef)
	if hook := testAfterHistorySegmentFinalizeHook; hook != nil {
		if hookErr := hook(dir, segRef); hookErr != nil {
			err = hookErr
			return segRef, SegmentRef{}, SegmentRef{}, err
		}
	}

	accOutcome, accInstallErr := installImmutableSnapshotFile(dir, accessorRef.Path, built.AccTmpPath, accessorRef.Size, accessorRef.Checksum, localPending)
	if accOutcome.SrcConsumed {
		built.AccTmpPath = ""
	}
	if accInstallErr != nil {
		err = accInstallErr
		return segRef, SegmentRef{}, SegmentRef{}, err
	}
	outputs = append(outputs, accessorRef)
	localPending.PinRefs(accessorRef)

	progress.setPhase(historyCompactionPhaseVerifyHistory)
	if err = validateTrustedBuiltHistorySegment(dir, segRef, built.SegLogical, built.RecordCount, built.TxRangeCount); err != nil {
		return segRef, SegmentRef{}, accessorRef, fmt.Errorf("snapshots: compacted V7 history self-check failed: %w", err)
	}
	if err = checkStateDomainChangeBinaryAccessorLayoutContext(ctx, dir, accessorRef); err != nil {
		return segRef, SegmentRef{}, accessorRef, fmt.Errorf("snapshots: compacted V13 accessor self-check failed: %w", err)
	}
	endBuild()
	if err = contextError(ctx); err != nil {
		return segRef, SegmentRef{}, accessorRef, err
	}
	return segRef, SegmentRef{}, accessorRef, nil
}

func compactPureV7SourcesToKeyClustered(
	ctx context.Context,
	dir, scratchDir, baseName string,
	ref SegmentRef,
	sources []stateDomainChangeBinaryCompactionSource,
	progress *historyCompactionProgress,
	writeTxRanges func(io.Writer) (uint64, error),
) (historyKeyClusteredBuiltFiles, error) {
	progress.setPhase(historyCompactionPhaseWriteTxRanges)
	writer, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:                  scratchDir,
		BaseName:             ".compact-" + baseName,
		FromTxNum:            ref.FromTxNum,
		ToTxNum:              ref.ToTxNum,
		UseBetterCompression: true,
	}, writeTxRanges)
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	finished := false
	defer func() {
		if !finished {
			writer.Abort()
		}
	}()

	streams := make([]*historyKeyClusteredStream, 0, len(sources))
	defer func() {
		for _, s := range streams {
			if s != nil {
				_ = s.Close()
			}
		}
	}()

	h := &v7MergeHeap{}
	heap.Init(h)
	for i, src := range sources {
		if err := contextError(ctx); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		s, err := openHistoryKeyClusteredStream(ctx, dir, src)
		if err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		streams = append(streams, s)
		rec, ok, err := s.Next()
		if err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if ok {
			heap.Push(h, v7MergeHeapItem{streamIdx: i, rec: rec})
		}
	}

	progress.setPhase(historyCompactionPhaseCopyRecords)
	var curKey []byte
	inKey := false
	var processed uint64
	for h.Len() > 0 {
		if processed&1023 == 0 {
			if err := contextError(ctx); err != nil {
				return historyKeyClusteredBuiltFiles{}, err
			}
		}
		item := heap.Pop(h).(v7MergeHeapItem)
		if !inKey || !bytes.Equal(curKey, item.rec.key) {
			if inKey {
				if err := writer.EndKey(); err != nil {
					return historyKeyClusteredBuiltFiles{}, err
				}
			}
			if err := writer.BeginKey(item.rec.key); err != nil {
				return historyKeyClusteredBuiltFiles{}, err
			}
			curKey = append(curKey[:0], item.rec.key...)
			inKey = true
		}
		if err := writer.AddRecord(item.rec.txNum, item.rec.txSubSeq, item.rec.prevExists, item.rec.prev); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		processed++
		if processed&4095 == 0 {
			progress.setRecordsProcessed(processed)
		}
		nextRec, ok, err := streams[item.streamIdx].Next()
		if err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		if ok {
			heap.Push(h, v7MergeHeapItem{streamIdx: item.streamIdx, rec: nextRec})
		}
	}
	if inKey {
		if err := writer.EndKey(); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}
	progress.setRecordsProcessed(processed)
	built, err := writer.Finish()
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	finished = true
	return built, nil
}

func compactMixedSourcesToKeyClustered(
	ctx context.Context,
	dir, scratchDir, baseName string,
	ref SegmentRef,
	selection historyCompactionSelection,
	sources []stateDomainChangeBinaryCompactionSource,
	progress *historyCompactionProgress,
	totalRecords uint64,
	writeTxRanges func(io.Writer) (uint64, error),
) (historyKeyClusteredBuiltFiles, error) {
	etlOpts := etl.Options{TempDir: filepath.Join(dir, "etl")}
	if selection.etlBufferLimit > 0 {
		etlOpts.BufferLimit = selection.etlBufferLimit
	}
	v6Build, err := newStateDomainChangeV6Build(etlOpts, dir, ref.Path)
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	defer v6Build.Close()

	progress.setPhase(historyCompactionPhaseCollectKeys)
	for i := range sources {
		if err := collectStateDomainChangeBinarySegmentV6Keys(ctx, dir, v6Build, sources[i]); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		progress.setSourcesProcessed(uint64(i + 1))
	}
	progress.setPhase(historyCompactionPhaseBuildDictionary)
	if err := v6Build.FinishDictionaryContext(ctx); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}

	collector, err := etl.NewCollector(etlOpts)
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	defer collector.Close()

	progress.setPhase(historyCompactionPhaseCopyRecords)
	usedKeyBits := make([]byte, (uint64(v6Build.keyCount)+7)/8)
	var usedKeyCount uint64
	markUsedKey := func(destID uint32) {
		mask := byte(1 << (destID & 7))
		if usedKeyBits[destID>>3]&mask == 0 {
			usedKeyBits[destID>>3] |= mask
			usedKeyCount++
		}
	}
	v1Ranges := make(map[uint64]*rawdb.StateTxRange)
	hasV1Source := false
	for _, s := range sources {
		if s.segmentHeader.version == stateDomainChangeBinaryVersionV1 {
			hasV1Source = true
			break
		}
	}

	var (
		collected uint64
		srcHashLo uint64
		srcHashHi uint64
	)
	recordSourceHash := func(destID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) {
		lo, hi := mixHistoryV7RecordHash(destID, txNum, txSubSeq, prevExists, prev)
		srcHashLo += lo
		srcHashHi += hi
	}
	for i := range sources {
		if err := contextError(ctx); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		var n uint64
		if sources[i].segmentHeader.version == stateDomainChangeBinaryVersionV7 {
			n, err = collectV7SourceForKeyClusteredCompaction(ctx, dir, sources[i], v6Build, collector, markUsedKey, recordSourceHash, progress, collected)
		} else {
			n, err = collectNonV7SourceForKeyClusteredCompaction(ctx, dir, sources[i], v6Build, collector, markUsedKey, recordSourceHash, v1Ranges, progress, collected)
		}
		if err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
		collected += n
		progress.setRecordsProcessed(collected)
		progress.setSourcesProcessed(uint64(i + 1))
	}
	if collected != totalRecords {
		return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction collected %d records, want %d", collected, totalRecords)
	}

	// KC-02: Materialize and strictly validate the merged StateTxRange table
	// (including reconstructed V1 ranges) BEFORE emitting records, enforcing
	// strictly increasing BlockNum, non-zero BlockHash, and disjoint ascending
	// [BeginTxNum, EndTxNum] intervals within [ref.FromTxNum, ref.ToTxNum].
	mergedTxMap := make(map[uint64]*rawdb.StateTxRange, len(v1Ranges))
	for blk, row := range v1Ranges {
		mergedTxMap[blk] = cloneStateTxRangeForSegment(row)
	}
	if err := iterateMergedStateDomainChangeBinaryCompactionTxRanges(ctx, dir, sources, func(row *rawdb.StateTxRange) error {
		return mergeStateTxRange(mergedTxMap, cloneStateTxRangeForSegment(row))
	}); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	mergedTxRows := make([]*rawdb.StateTxRange, 0, len(mergedTxMap))
	for _, row := range mergedTxMap {
		mergedTxRows = append(mergedTxRows, row)
	}
	sort.Slice(mergedTxRows, func(i, j int) bool { return mergedTxRows[i].BlockNum < mergedTxRows[j].BlockNum })
	for i, row := range mergedTxRows {
		// KC-02: Match validateStateDomainChangeBinaryTxRange: permit split-block
		// boundary ranges that overlap [ref.FromTxNum, ref.ToTxNum] while
		// strictly enforcing non-zero BlockHash, non-inverted intervals, and
		// disjoint ascending (BlockNum, [BeginTxNum, EndTxNum]) across blocks.
		if row.BlockHash == (common.Hash{}) || row.EndTxNum < row.BeginTxNum || row.EndTxNum < ref.FromTxNum || row.BeginTxNum > ref.ToTxNum {
			return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction invalid merged StateTxRange for block %d [%d,%d]", row.BlockNum, row.BeginTxNum, row.EndTxNum)
		}
		if i > 0 {
			prev := mergedTxRows[i-1]
			if row.BlockNum <= prev.BlockNum || row.BeginTxNum <= prev.EndTxNum {
				return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction overlapping or out-of-order merged StateTxRange blocks %d [%d,%d] and %d [%d,%d]",
					prev.BlockNum, prev.BeginTxNum, prev.EndTxNum, row.BlockNum, row.BeginTxNum, row.EndTxNum)
			}
		}
	}
	_ = hasV1Source
	txHash := sha256.New()
	mergedWriteTxRanges := func(dst io.Writer) (uint64, error) {
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		for _, row := range mergedTxRows {
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
				return 0, err
			}
			_, _ = txHash.Write(entryRaw[:])
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return 0, err
			}
		}
		return uint64(len(mergedTxRows)), nil
	}

	progress.setPhase(historyCompactionPhaseWriteTxRanges)
	writerOpts := historyKeyClusteredWriterOptions{
		Dir:                  scratchDir,
		BaseName:             ".compact-" + baseName,
		FromTxNum:            ref.FromTxNum,
		ToTxNum:              ref.ToTxNum,
		UseBetterCompression: true,
	}
	// If all union dictionary keys were referenced (ordinary case), emit the V7
	// header in a single pass with streaming SHA-256. If any legal unused V6
	// dictionary key existed (KC-10), let the writer compute the exact dense
	// dictionary digest over referenced keys and patch the header on Finish.
	if usedKeyCount == uint64(v6Build.keyCount) {
		digestCopy := v6Build.dictionaryDigest
		writerOpts.KnownRecordCount = totalRecords
		writerOpts.KnownKeyCount = uint64(v6Build.keyCount)
		writerOpts.KnownDictDigest = &digestCopy
	}
	writer, err := newHistoryKeyClusteredWriter(ctx, writerOpts, mergedWriteTxRanges)
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	finished := false
	defer func() {
		if !finished {
			writer.Abort()
		}
	}()

	// Stream union dictionary keys on demand by keyID as ETL outputs records
	// sorted strictly by (destKeyID, txNum, txSubSeq).
	var activeKeyID uint32
	inKey := false
	var cachedDictBlock int = -1
	var cachedDictKeys [][]byte
	dictKeyByID := func(keyID uint32) ([]byte, error) {
		bi := int(keyID / stateDomainChangeBinaryAccessorV6BlockKeys)
		if bi != cachedDictBlock {
			ks, err := v6Build.dictionaryBlock(bi)
			if err != nil {
				return nil, err
			}
			cachedDictBlock = bi
			cachedDictKeys = ks
		}
		within := int(keyID % stateDomainChangeBinaryAccessorV6BlockKeys)
		if within >= len(cachedDictKeys) {
			return nil, errors.New("snapshots: mixed V7 compaction keyID outside dictionary block")
		}
		return cachedDictKeys[within], nil
	}

	lastRangeIdx := 0
	checkTxCovered := func(txNum uint64) error {
		if len(mergedTxRows) == 0 {
			return fmt.Errorf("snapshots: mixed V7 compaction tx %d has no covering StateTxRange", txNum)
		}
		if lastRangeIdx >= 0 && lastRangeIdx < len(mergedTxRows) {
			r := mergedTxRows[lastRangeIdx]
			if txNum >= r.BeginTxNum && txNum <= r.EndTxNum {
				return nil
			}
			if lastRangeIdx+1 < len(mergedTxRows) {
				next := mergedTxRows[lastRangeIdx+1]
				if txNum >= next.BeginTxNum && txNum <= next.EndTxNum {
					lastRangeIdx++
					return nil
				}
			}
		}
		idx := sort.Search(len(mergedTxRows), func(i int) bool {
			return mergedTxRows[i].EndTxNum >= txNum
		})
		if idx < len(mergedTxRows) && txNum >= mergedTxRows[idx].BeginTxNum && txNum <= mergedTxRows[idx].EndTxNum {
			lastRangeIdx = idx
			return nil
		}
		return fmt.Errorf("snapshots: mixed V7 compaction tx %d is not covered by merged StateTxRange", txNum)
	}

	var (
		emittedKeys     uint64
		emittedRecs     uint64
		activeDenseID   uint32
		etlSrcHashLo    uint64
		etlSrcHashHi    uint64
		wantDenseHashLo uint64
		wantDenseHashHi uint64
		keyLenBuf       [4]byte
	)
	denseDictHash := sha256.New()
	etlWriter := &funcETLWriter{
		put: func(k, v []byte) error {
			if err := contextError(ctx); err != nil {
				return err
			}
			if len(k) != 16 || len(v) < 1 {
				return errors.New("snapshots: corrupt mixed V7 compaction ETL entry")
			}
			destKeyID := binary.BigEndian.Uint32(k[0:4])
			txNum := binary.BigEndian.Uint64(k[4:12])
			txSubSeq := binary.BigEndian.Uint32(k[12:16])
			prevExists := v[0] == 1
			prev := v[1:]
			if err := checkTxCovered(txNum); err != nil {
				return err
			}
			if !inKey || destKeyID != activeKeyID {
				if inKey {
					if destKeyID <= activeKeyID {
						return fmt.Errorf("snapshots: mixed V7 compaction ETL keyID regressed (%d <= %d)", destKeyID, activeKeyID)
					}
					if err := writer.EndKey(); err != nil {
						return err
					}
				}
				if uint64(destKeyID) >= uint64(v6Build.keyCount) || usedKeyBits[destKeyID>>3]&(1<<(destKeyID&7)) == 0 {
					return fmt.Errorf("snapshots: mixed V7 compaction ETL emitted unreferenced keyID %d", destKeyID)
				}
				keyBytes, err := dictKeyByID(destKeyID)
				if err != nil {
					return err
				}
				if err := writer.BeginKey(keyBytes); err != nil {
					return err
				}
				binary.BigEndian.PutUint32(keyLenBuf[:], uint32(len(keyBytes)))
				_, _ = denseDictHash.Write(keyLenBuf[:])
				_, _ = denseDictHash.Write(keyBytes)
				activeKeyID = destKeyID
				activeDenseID = uint32(emittedKeys)
				emittedKeys++
				inKey = true
			}
			lo, hi := mixHistoryV7RecordHash(destKeyID, txNum, txSubSeq, prevExists, prev)
			etlSrcHashLo += lo
			etlSrcHashHi += hi
			dlo, dhi := mixHistoryV7RecordHash(activeDenseID, txNum, txSubSeq, prevExists, prev)
			wantDenseHashLo += dlo
			wantDenseHashHi += dhi
			emittedRecs++
			return writer.AddRecord(txNum, txSubSeq, prevExists, prev)
		},
	}
	if _, err := loadHistoryETLContext(ctx, collector, etlWriter); err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if inKey {
		if err := writer.EndKey(); err != nil {
			return historyKeyClusteredBuiltFiles{}, err
		}
	}
	// KC-10: Unconditionally verify exact output cardinality, dense dictionary
	// digest, and source-vs-ETL record commitment parity regardless of whether
	// unused V6 dictionary keys were present, and independently verify the
	// densely remapped V7+V13 output files on read-back before publication.
	if emittedKeys != usedKeyCount || emittedRecs != totalRecords || etlSrcHashLo != srcHashLo || etlSrcHashHi != srcHashHi {
		return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction ETL parity mismatch (keys=%d/%d recs=%d/%d)",
			emittedKeys, usedKeyCount, emittedRecs, totalRecords)
	}
	var wantDenseDictDigest [sha256.Size]byte
	copy(wantDenseDictDigest[:], denseDictHash.Sum(nil))
	var wantTxHash [sha256.Size]byte
	copy(wantTxHash[:], txHash.Sum(nil))
	built, err := writer.Finish()
	if err != nil {
		return historyKeyClusteredBuiltFiles{}, err
	}
	if built.RecordCount != totalRecords || built.KeyCount != usedKeyCount || built.DictDigest != wantDenseDictDigest {
		_ = os.Remove(built.SegTmpPath)
		_ = os.Remove(built.AccTmpPath)
		return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction output parity mismatch (keys=%d/%d recs=%d/%d)",
			built.KeyCount, usedKeyCount, built.RecordCount, totalRecords)
	}
	outHeader := stateDomainChangeBinaryHeader{
		version:   stateDomainChangeBinaryVersionV7,
		fromTxNum: ref.FromTxNum,
		toTxNum:   ref.ToTxNum,
		count:     totalRecords,
	}
	if err := verifyUpgradedV7TempFiles(ctx, built, outHeader, usedKeyCount, wantDenseDictDigest, uint64(len(mergedTxRows)), wantTxHash, wantDenseHashLo, wantDenseHashHi); err != nil {
		_ = os.Remove(built.SegTmpPath)
		_ = os.Remove(built.AccTmpPath)
		return historyKeyClusteredBuiltFiles{}, fmt.Errorf("snapshots: mixed V7 compaction output read-back verification failed: %w", err)
	}
	finished = true
	return built, nil
}

func collectV7SourceForKeyClusteredCompaction(
	ctx context.Context,
	dir string,
	source stateDomainChangeBinaryCompactionSource,
	build *stateDomainChangeV6Build,
	collector *etl.Collector,
	markUsedKey func(uint32),
	recordHash func(uint32, uint64, uint32, bool, []byte),
	progress *historyCompactionProgress,
	baseCollected uint64,
) (uint64, error) {
	stream, err := openHistoryKeyClusteredStream(ctx, dir, source)
	if err != nil {
		return 0, err
	}
	defer stream.Close()

	var etlKey [16]byte
	var etlVal []byte
	var lastKey []byte
	var lastDestID uint32
	haveLast := false
	var count uint64
	for {
		rec, ok, err := stream.Next()
		if err != nil {
			return 0, err
		}
		if !ok {
			break
		}
		if !haveLast || !bytes.Equal(lastKey, rec.key) {
			destID, err := build.KeyID(rec.key)
			if err != nil {
				return 0, err
			}
			lastKey = append(lastKey[:0], rec.key...)
			lastDestID = destID
			haveLast = true
			markUsedKey(destID)
		}
		binary.BigEndian.PutUint32(etlKey[0:4], lastDestID)
		binary.BigEndian.PutUint64(etlKey[4:12], rec.txNum)
		binary.BigEndian.PutUint32(etlKey[12:16], rec.txSubSeq)
		need := 1 + len(rec.prev)
		if cap(etlVal) < need {
			etlVal = make([]byte, need)
		} else {
			etlVal = etlVal[:need]
		}
		if rec.prevExists {
			etlVal[0] = 1
		} else {
			etlVal[0] = 0
		}
		copy(etlVal[1:], rec.prev)
		if err := collector.Put(etlKey[:], etlVal); err != nil {
			return 0, err
		}
		recordHash(lastDestID, rec.txNum, rec.txSubSeq, rec.prevExists, rec.prev)
		count++
		if count&4095 == 0 {
			progress.setRecordsProcessed(baseCollected + count)
			if err := contextError(ctx); err != nil {
				return 0, err
			}
		}
	}
	return count, nil
}

func collectNonV7SourceForKeyClusteredCompaction(
	ctx context.Context,
	dir string,
	source stateDomainChangeBinaryCompactionSource,
	build *stateDomainChangeV6Build,
	collector *etl.Collector,
	markUsedKey func(uint32),
	recordHash func(uint32, uint64, uint32, bool, []byte),
	v1Ranges map[uint64]*rawdb.StateTxRange,
	progress *historyCompactionProgress,
	baseCollected uint64,
) (uint64, error) {
	reader, header, logicalSize, err := openStateDomainChangeBinarySegmentSequentialReader(dir, source.history)
	if err != nil {
		return 0, err
	}
	defer reader.Close()
	if header != source.segmentHeader || logicalSize != source.segmentSize {
		return 0, fmt.Errorf("snapshots: source %q changed during mixed V7 compaction", source.history.Path)
	}
	_, offset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, source.history, header)
	if err != nil {
		return 0, err
	}

	var etlKey [16]byte
	var etlVal []byte
	var prevTx uint64
	var txSubSeq uint32

	// KC-14: For V6 sources, build one dense O(1) srcKeyID -> destKeyID remap
	// array and stream raw V6 frames directly, avoiding per-record dictionary
	// lookups and block decoding at >= 25M keys.
	if header.version == stateDomainChangeBinaryVersionV6 {
		v6KeyRemap, err := stateDomainChangeBinaryCompactionV6KeyRemap(ctx, dir, build, source, reader)
		if err != nil {
			return 0, err
		}
		var compressedRecords *compressedBlockReader
		if contextual, ok := reader.(*stateDomainChangeHistoryReader); ok {
			compressedRecords, _ = contextual.historySegmentReader.(*compressedBlockReader)
		}
		var compressedScratch []byte
		var rawFrameHdr [21]byte
		var rawPrevScratch []byte
		var v6Change rawdb.StateDomainChange
		for i := uint64(0); i < header.count; i++ {
			if i&1023 == 0 {
				if err := contextError(ctx); err != nil {
					return 0, err
				}
			}
			var (
				srcKeyID   uint32
				txNum      uint64
				prevExists bool
				prevBytes  []byte
				nextOff    uint64
			)
			if compressedRecords != nil {
				var payload []byte
				var borrowed bool
				payload, nextOff, borrowed, err = compressedRecords.ReadRecordFrameAt(offset, compressedScratch)
				if err != nil {
					return 0, err
				}
				if !borrowed {
					compressedScratch = payload
				}
				srcKeyID, err = decodeStateDomainChangeRecordV6Into(payload, &v6Change)
				if err != nil {
					return 0, err
				}
				txNum = v6Change.TxNum
				prevExists = v6Change.PrevExists
				prevBytes = v6Change.Prev
			} else {
				if offset > logicalSize || logicalSize-offset < 21 {
					return 0, io.ErrUnexpectedEOF
				}
				if _, err := reader.ReadAt(rawFrameHdr[:], int64(offset)); err != nil {
					return 0, err
				}
				payloadLen := uint64(binary.BigEndian.Uint32(rawFrameHdr[0:4]))
				srcKeyID = binary.BigEndian.Uint32(rawFrameHdr[4:8])
				txNum = binary.BigEndian.Uint64(rawFrameHdr[8:16])
				if rawFrameHdr[16] > 1 {
					return 0, errors.New("snapshots: invalid V6 prevExists byte")
				}
				prevExists = rawFrameHdr[16] == 1
				prevLen := uint64(binary.BigEndian.Uint32(rawFrameHdr[17:21]))
				if payloadLen != 17+prevLen || payloadLen > logicalSize-offset-4 {
					return 0, errors.New("snapshots: malformed V6 frame length during mixed compaction")
				}
				if prevLen > 0 {
					if uint64(cap(rawPrevScratch)) < prevLen {
						rawPrevScratch = make([]byte, prevLen)
					} else {
						rawPrevScratch = rawPrevScratch[:prevLen]
					}
					if _, err := reader.ReadAt(rawPrevScratch, int64(offset+21)); err != nil {
						return 0, err
					}
					prevBytes = rawPrevScratch
				}
				nextOff = offset + 4 + payloadLen
			}
			if uint64(srcKeyID) >= uint64(len(v6KeyRemap)) {
				return 0, errors.New("snapshots: V6 source keyID outside remap during mixed compaction")
			}
			destID := v6KeyRemap[srcKeyID]
			markUsedKey(destID)
			if i == 0 || txNum != prevTx {
				if i > 0 && txNum < prevTx {
					return 0, errStateDomainChangeHistoryRecordsNotOrdered
				}
				txSubSeq = 0
				prevTx = txNum
			} else {
				txSubSeq++
			}
			binary.BigEndian.PutUint32(etlKey[0:4], destID)
			binary.BigEndian.PutUint64(etlKey[4:12], txNum)
			binary.BigEndian.PutUint32(etlKey[12:16], txSubSeq)
			need := 1 + len(prevBytes)
			if cap(etlVal) < need {
				etlVal = make([]byte, need)
			} else {
				etlVal = etlVal[:need]
			}
			if prevExists {
				etlVal[0] = 1
			} else {
				etlVal[0] = 0
			}
			copy(etlVal[1:], prevBytes)
			if err := collector.Put(etlKey[:], etlVal); err != nil {
				return 0, err
			}
			recordHash(destID, txNum, txSubSeq, prevExists, prevBytes)
			offset = nextOff
			if (i+1)&4095 == 0 {
				progress.setRecordsProcessed(baseCollected + i + 1)
				if err := contextError(ctx); err != nil {
					return 0, err
				}
			}
		}
		if offset != logicalSize {
			return 0, fmt.Errorf("snapshots: V6 source %q has trailing bytes during mixed V7 compaction", source.history.Path)
		}
		return header.count, nil
	}

	for i := uint64(0); i < header.count; i++ {
		if i&1023 == 0 {
			if err := contextError(ctx); err != nil {
				return 0, err
			}
		}
		change, nextOff, err := readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(reader, offset, logicalSize, i, false)
		if err != nil {
			return 0, err
		}
		offset = nextOff
		if header.version == stateDomainChangeBinaryVersionV1 {
			if err := mergeStateTxRangeFromChange(v1Ranges, change); err != nil {
				return 0, err
			}
		}
		if i == 0 || change.TxNum != prevTx {
			if i > 0 && change.TxNum < prevTx {
				return 0, errStateDomainChangeHistoryRecordsNotOrdered
			}
			txSubSeq = 0
			prevTx = change.TxNum
		} else {
			txSubSeq++
		}
		logicalKey := stateDomainChangeBinaryAccessorKey(change)
		destID, err := build.KeyID(logicalKey)
		if err != nil {
			return 0, err
		}
		markUsedKey(destID)
		binary.BigEndian.PutUint32(etlKey[0:4], destID)
		binary.BigEndian.PutUint64(etlKey[4:12], change.TxNum)
		binary.BigEndian.PutUint32(etlKey[12:16], txSubSeq)
		need := 1 + len(change.Prev)
		if cap(etlVal) < need {
			etlVal = make([]byte, need)
		} else {
			etlVal = etlVal[:need]
		}
		if change.PrevExists {
			etlVal[0] = 1
		} else {
			etlVal[0] = 0
		}
		copy(etlVal[1:], change.Prev)
		if err := collector.Put(etlKey[:], etlVal); err != nil {
			return 0, err
		}
		recordHash(destID, change.TxNum, txSubSeq, change.PrevExists, change.Prev)
		if (i+1)&4095 == 0 {
			progress.setRecordsProcessed(baseCollected + i + 1)
			if err := contextError(ctx); err != nil {
				return 0, err
			}
		}
	}
	if offset != logicalSize {
		return 0, fmt.Errorf("snapshots: source %q has trailing bytes during mixed V7 compaction", source.history.Path)
	}
	return header.count, nil
}

// writeHistoryKeyClusteredFiles builds a self-indexed V7 (.seg gtkcseg1) +
// V13 (.kv gtsdckv1 v13) pair directly from in-memory StateDomainChange and
// StateTxRange slices (used by tests and standalone writers).
func writeHistoryKeyClusteredFiles(
	dir string,
	ref SegmentRef,
	changes []*rawdb.StateDomainChange,
	txRanges ...[]*rawdb.StateTxRange,
) (SegmentRef, SegmentRef, error) {
	if ref.Kind == "" {
		ref.Kind = SegmentHistory
	}
	if ref.Dataset == "" {
		ref.Dataset = SegmentDatasetStateDomainChange
	}
	if ref.AggregationSteps == 0 {
		ref.AggregationSteps = 1
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: key-clustered V7 segment %q is %s/%s", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	normalized := normalizeStateDomainChangesForBinary(changes)
	normalizedTxRanges, err := normalizeStateTxRangesForBinary(ref.FromTxNum, ref.ToTxNum, normalized, firstStateTxRangeSet(txRanges))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}

	type groupedRec struct {
		key        []byte
		txNum      uint64
		txSubSeq   uint32
		prevExists bool
		prev       []byte
	}
	recs := make([]groupedRec, len(normalized))
	var prevTx uint64
	var subSeq uint32
	for i, c := range normalized {
		if i == 0 || c.TxNum != prevTx {
			subSeq = 0
			prevTx = c.TxNum
		} else {
			subSeq++
		}
		recs[i] = groupedRec{
			key:        stateDomainChangeBinaryAccessorKey(c),
			txNum:      c.TxNum,
			txSubSeq:   subSeq,
			prevExists: c.PrevExists,
			prev:       c.Prev,
		}
	}
	sort.Slice(recs, func(i, j int) bool {
		if cmp := bytes.Compare(recs[i].key, recs[j].key); cmp != 0 {
			return cmp < 0
		}
		if recs[i].txNum != recs[j].txNum {
			return recs[i].txNum < recs[j].txNum
		}
		return recs[i].txSubSeq < recs[j].txSubSeq
	})

	baseAbs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	writer, err := newHistoryKeyClusteredWriter(context.Background(), historyKeyClusteredWriterOptions{
		Dir:                  filepath.Dir(baseAbs),
		BaseName:             ".build-" + filepath.Base(baseAbs),
		FromTxNum:            ref.FromTxNum,
		ToTxNum:              ref.ToTxNum,
		UseBetterCompression: true,
	}, func(dst io.Writer) (uint64, error) {
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		for _, row := range normalizedTxRanges {
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
				return 0, err
			}
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return 0, err
			}
		}
		return uint64(len(normalizedTxRanges)), nil
	})
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	finished := false
	defer func() {
		if !finished {
			writer.Abort()
		}
	}()

	var curKey []byte
	inKey := false
	for _, r := range recs {
		if !inKey || !bytes.Equal(curKey, r.key) {
			if inKey {
				if err := writer.EndKey(); err != nil {
					return SegmentRef{}, SegmentRef{}, err
				}
			}
			if err := writer.BeginKey(r.key); err != nil {
				return SegmentRef{}, SegmentRef{}, err
			}
			curKey = r.key
			inKey = true
		}
		if err := writer.AddRecord(r.txNum, r.txSubSeq, r.prevExists, r.prev); err != nil {
			return SegmentRef{}, SegmentRef{}, err
		}
	}
	if inKey {
		if err := writer.EndKey(); err != nil {
			return SegmentRef{}, SegmentRef{}, err
		}
	}
	built, err := writer.Finish()
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	finished = true
	defer func() {
		if built.SegTmpPath != "" {
			_ = os.Remove(built.SegTmpPath)
		}
		if built.AccTmpPath != "" {
			_ = os.Remove(built.AccTmpPath)
		}
	}()

	segRef := ref
	segRef.Size = built.SegSize
	segRef.Checksum = built.SegChecksum
	segRef.Rows = built.RecordCount
	segRef.Path = contentAddressedSnapshotPath(ref.Path, segRef.Checksum)
	if err := validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	accRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
		Size:             built.AccSize,
		Checksum:         built.AccChecksum,
		Rows:             built.RecordCount,
		SelfIndexed:      true,
	}
	if err := validateSegment(accRef, accRef.FromTxNum, accRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}

	localPending := newPendingOutputScope(dir)
	succeeded := false
	defer func() {
		if succeeded {
			localPending.Release()
			return
		}
		created := localPending.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, nil, created...)
	}()
	segOutcome, err := installImmutableSnapshotFile(dir, segRef.Path, built.SegTmpPath, segRef.Size, segRef.Checksum, localPending)
	if segOutcome.SrcConsumed {
		built.SegTmpPath = ""
	}
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	accOutcome, err := installImmutableSnapshotFile(dir, accRef.Path, built.AccTmpPath, accRef.Size, accRef.Checksum, localPending)
	if accOutcome.SrcConsumed {
		built.AccTmpPath = ""
	}
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	if err := validateHistorySegmentReadable(dir, segRef); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	succeeded = true
	return segRef, accRef, nil
}
