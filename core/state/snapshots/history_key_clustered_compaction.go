package snapshots

import (
	"bytes"
	"container/heap"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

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

// writeCompactedHistoryKeyClusteredFiles merges contiguous V7+V13 sources via
// zero-ETL k-way heap merge into a single self-indexed V7 (.seg gtkcseg1) +
// V13 (.kv gtsdckv1 v13) pair.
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

	type sourcePathFingerprint struct {
		relPath string
		fp      verifiedSnapshotFileFingerprint
	}
	sourceFingerprints := make([]sourcePathFingerprint, 0, len(sources)*2)
	captureSourceFP := func(relPath string) error {
		if relPath == "" {
			return nil
		}
		info, statErr := os.Lstat(filepath.Join(dir, relPath))
		if statErr != nil {
			return fmt.Errorf("snapshots: stat V7 compaction source %q: %w", relPath, statErr)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("snapshots: V7 compaction source %q is not a regular file", relPath)
		}
		sourceFingerprints = append(sourceFingerprints, sourcePathFingerprint{
			relPath: relPath,
			fp:      snapshotFileFingerprint(info),
		})
		return nil
	}
	verifySourceFPsUnchanged := func() error {
		for _, item := range sourceFingerprints {
			info, statErr := os.Lstat(filepath.Join(dir, item.relPath))
			if statErr != nil {
				return fmt.Errorf("snapshots: restat V7 compaction source %q: %w", item.relPath, statErr)
			}
			if !snapshotFileIdentityMatches(item.fp, snapshotFileFingerprint(info)) {
				return fmt.Errorf("snapshots: V7 compaction source %q changed during merge", item.relPath)
			}
		}
		return nil
	}

	for _, s := range sources {
		if s.segmentHeader.version != stateDomainChangeBinaryVersionV7 {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, unsupportedLegacyHistorySegmentError(fmt.Sprintf("v%d segment %q", s.segmentHeader.version, s.history.Path))
		}
		if err := captureSourceFP(s.history.Path); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
		}
		if err := captureSourceFP(s.accessor.Path); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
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

	built, err := compactPureV7SourcesToKeyClustered(ctx, dir, filepath.Dir(baseAbs), filepath.Base(baseAbs), ref, sources, progress, writeTxRanges)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := verifySourceFPsUnchanged(); err != nil {
		if built.SegTmpPath != "" {
			_ = os.Remove(built.SegTmpPath)
		}
		if built.AccTmpPath != "" {
			_ = os.Remove(built.AccTmpPath)
		}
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
	if err = verifySourceFPsUnchanged(); err != nil {
		return segRef, SegmentRef{}, accessorRef, err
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
		if processed&4095 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return historyKeyClusteredBuiltFiles{}, err
			}
		} else if processed&1023 == 0 {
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
