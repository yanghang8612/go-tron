package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	stateDomainChangeBinaryVersionV7 = uint32(7)

	stateDomainChangeBinaryHeaderSize  = 8 + 4 + 8 + 8 + 8
	stateDomainChangeBinaryTxRangeSize = 8 + common.HashLength + 8 + 8
)

var (
	stateDomainChangeBinarySegmentMagic  = [8]byte{'g', 't', 's', 'd', 'c', 's', 'e', 'g'}
	stateDomainChangeBinaryIndexMagic    = [8]byte{'g', 't', 's', 'd', 'c', 'i', 'd', 'x'}
	stateDomainChangeBinaryAccessorMagic = [8]byte{'g', 't', 's', 'd', 'c', 'k', 'v', '1'}
)

// CompressHistorySegments is retained for compatibility with existing callers;
// v1.0 always emits key-clustered V7+V13 cold history pairs.
var CompressHistorySegments = true

type stateDomainChangeBinaryHeader struct {
	version   uint32
	fromTxNum uint64
	toTxNum   uint64
	count     uint64
}

func encodeStateDomainChangeRecord(change *rawdb.StateDomainChange) ([]byte, error) {
	if change == nil {
		return nil, errors.New("snapshots: nil state-domain-change record")
	}
	var buf bytes.Buffer
	writeUint64(&buf, change.BlockNum)
	buf.Write(change.BlockHash[:])
	writeUint64(&buf, change.TxNum)
	writeUint64(&buf, change.Seq)
	buf.WriteByte(byte(change.FlatDomain))
	buf.Write(change.Owner[:])
	writeUint64(&buf, change.Generation)
	writeUint16(&buf, uint16(change.Domain))
	if err := writeLengthPrefixedBytes(&buf, change.Key); err != nil {
		return nil, err
	}
	writeBool(&buf, change.PrevExists)
	if err := writeLengthPrefixedBytes(&buf, change.Prev); err != nil {
		return nil, err
	}
	writeBool(&buf, change.NextExists)
	if err := writeLengthPrefixedBytes(&buf, change.Next); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodeStateDomainChangeRecord(data []byte) (*rawdb.StateDomainChange, error) {
	r := bytes.NewReader(data)
	change := new(rawdb.StateDomainChange)
	var err error
	if change.BlockNum, err = readUint64(r); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(r, change.BlockHash[:]); err != nil {
		return nil, err
	}
	if change.TxNum, err = readUint64(r); err != nil {
		return nil, err
	}
	if change.Seq, err = readUint64(r); err != nil {
		return nil, err
	}
	domain, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	change.FlatDomain = rawdb.StateFlatDomain(domain)
	if _, err := io.ReadFull(r, change.Owner[:]); err != nil {
		return nil, err
	}
	if change.Generation, err = readUint64(r); err != nil {
		return nil, err
	}
	rawDomain, err := readUint16(r)
	if err != nil {
		return nil, err
	}
	change.Domain = kvdomains.KVDomain(rawDomain)
	if change.Key, err = readLengthPrefixedBytes(r); err != nil {
		return nil, err
	}
	if change.PrevExists, err = readBool(r); err != nil {
		return nil, err
	}
	if change.Prev, err = readLengthPrefixedBytes(r); err != nil {
		return nil, err
	}
	if change.NextExists, err = readBool(r); err != nil {
		return nil, err
	}
	if change.Next, err = readLengthPrefixedBytes(r); err != nil {
		return nil, err
	}
	if r.Len() != 0 {
		return nil, fmt.Errorf("snapshots: state-domain-change record has %d trailing bytes", r.Len())
	}
	return change, nil
}

// writeHistorySegmentFiles writes an in-memory slice of state-domain changes
// directly into a self-indexed key-clustered V7 (.seg gtkcseg1) + V13 (.kv)
// pair. The returned index SegmentRef is always zero-valued.
func writeHistorySegmentFiles(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, SegmentRef, SegmentRef, error) {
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
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	sortedChanges := normalizeStateDomainChangesForBinary(changes)
	if err := validateStateDomainChangeBinaryRecords(ref.FromTxNum, ref.ToTxNum, sortedChanges); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	normalizedRanges, err := normalizeStateTxRangesForBinary(ref.FromTxNum, ref.ToTxNum, sortedChanges, firstStateTxRangeSet(txRanges))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	type keyedRec struct {
		txNum      uint64
		txSubSeq   uint32
		prevExists bool
		prev       []byte
	}
	byKey := make(map[string][]keyedRec)
	var prevTx uint64
	var txSubSeq uint32
	for i, change := range sortedChanges {
		if i == 0 || change.TxNum != prevTx {
			prevTx = change.TxNum
			txSubSeq = 0
		} else {
			txSubSeq++
		}
		k := string(stateDomainChangeBinaryAccessorKey(change))
		byKey[k] = append(byKey[k], keyedRec{
			txNum:      change.TxNum,
			txSubSeq:   txSubSeq,
			prevExists: change.PrevExists,
			prev:       change.Prev,
		})
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	baseAbs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	writeTxRanges := func(dst io.Writer) (uint64, error) {
		var entryRaw [stateDomainChangeBinaryTxRangeSize]byte
		for _, row := range normalizedRanges {
			if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
				return 0, err
			}
			if _, err := dst.Write(entryRaw[:]); err != nil {
				return 0, err
			}
		}
		return uint64(len(normalizedRanges)), nil
	}

	ctx := context.Background()
	writer, err := newHistoryKeyClusteredWriter(ctx, historyKeyClusteredWriterOptions{
		Dir:                  filepath.Dir(baseAbs),
		BaseName:             ".v7-mem-" + filepath.Base(baseAbs),
		FromTxNum:            ref.FromTxNum,
		ToTxNum:              ref.ToTxNum,
		UseBetterCompression: ref.AggregationSteps >= 16,
	}, writeTxRanges)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	finished := false
	defer func() {
		if !finished {
			writer.Abort()
		}
	}()
	for _, k := range keys {
		if err := writer.BeginKey([]byte(k)); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
		}
		for _, rec := range byKey[k] {
			if err := writer.AddRecord(rec.txNum, rec.txSubSeq, rec.prevExists, rec.prev); err != nil {
				return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
			}
		}
		if err := writer.EndKey(); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
		}
	}
	built, err := writer.Finish()
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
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

	localPending := newPendingOutputScope(dir)
	endBuild := beginPendingSnapshotBuild(dir)
	published := false
	defer func() {
		endBuild()
		if published {
			localPending.Release()
			return
		}
		created := localPending.ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, created...)
	}()

	segOut, segErr := installImmutableSnapshotFile(dir, segRef.Path, built.SegTmpPath, segRef.Size, segRef.Checksum, localPending)
	if segOut.SrcConsumed {
		built.SegTmpPath = ""
	}
	if segErr != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, segErr
	}
	localPending.PinRefs(segRef)
	accOut, accErr := installImmutableSnapshotFile(dir, accRef.Path, built.AccTmpPath, accRef.Size, accRef.Checksum, localPending)
	if accOut.SrcConsumed {
		built.AccTmpPath = ""
	}
	if accErr != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, accErr
	}
	localPending.PinRefs(accRef)
	endBuild()

	if err := validateTrustedBuiltHistorySegment(dir, segRef, built.SegLogical, built.RecordCount, built.TxRangeCount); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := checkStateDomainChangeBinaryAccessorLayoutContext(ctx, dir, accRef); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	published = true
	return segRef, SegmentRef{}, accRef, nil
}

func validateTrustedBuiltHistorySegment(dir string, segRef SegmentRef, expectedLogicalEnd, expectedRecords, expectedTxRanges uint64) error {
	reader, _, header, err := openHistorySegmentForSequentialRead(dir, segRef)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header.version != stateDomainChangeBinaryVersionV7 {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("v%d segment", header.version))
	}
	return validateTrustedBuiltHistoryKeyClusteredSegment(context.Background(), reader, segRef, expectedLogicalEnd, expectedRecords, expectedTxRanges)
}

type stateDomainChangeBinaryCompactionSource struct {
	history       SegmentRef
	accessor      SegmentRef
	segmentHeader stateDomainChangeBinaryHeader
	segmentSize   uint64
	txRangeCount  uint64
	recordOffset  uint64
}

func compactStateDomainChangeBinaryHistoryRun(dir string, cfg DomainCfg, selection historyCompactionSelection) (refs []SegmentRef, err error) {
	return compactStateDomainChangeBinaryHistoryRunContext(context.Background(), dir, cfg, selection)
}

func compactStateDomainChangeBinaryHistoryRunContext(ctx context.Context, dir string, cfg DomainCfg, selection historyCompactionSelection) (refs []SegmentRef, err error) {
	if err := contextError(ctx); err != nil {
		return nil, err
	}
	if cfg.Dataset != SegmentDatasetStateDomainChange {
		return nil, fmt.Errorf("snapshots: unsupported state-domain-change compaction dataset %s", cfg.Dataset)
	}
	progress := newHistoryCompactionProgress(cfg.Dataset, selection.fromTxNum, selection.toTxNum, len(selection.candidates))
	defer func() { progress.finish(err) }()
	progress.setPhase(historyCompactionPhaseValidate)
	sources, err := collectStateDomainChangeBinaryCompactionSources(ctx, dir, selection, progress)
	if err != nil {
		return nil, err
	}
	segRef, _, accessorRef, err := writeCompactedHistoryKeyClusteredFiles(ctx, dir, cfg, selection, sources, progress)
	if err != nil {
		return nil, err
	}
	return []SegmentRef{segRef, accessorRef}, nil
}

func collectStateDomainChangeBinaryCompactionSources(ctx context.Context, dir string, selection historyCompactionSelection, progress *historyCompactionProgress) ([]stateDomainChangeBinaryCompactionSource, error) {
	workers, err := resolveHistoryCompactionSourceWorkers(selection.sourceWorkers)
	if err != nil {
		return nil, err
	}
	return collectHistorySourcesOrdered(ctx, selection.candidates, workers,
		func(ctx context.Context, candidate historyCompactionCandidate) (stateDomainChangeBinaryCompactionSource, error) {
			return readHistoryCompactionSource(ctx, dir, candidate)
		}, func(count uint64) { progress.setSourcesProcessed(count) })
}

func checkStateDomainChangeBinaryCompactionSource(ctx context.Context, dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	_, err := validateAndReadStateDomainChangeBinaryCompactionSource(ctx, dir, historyRef, indexRef, accessorRef)
	return err
}

func validateAndReadStateDomainChangeBinaryCompactionSource(ctx context.Context, dir string, historyRef, indexRef, accessorRef SegmentRef) (stateDomainChangeBinaryCompactionSource, error) {
	var source stateDomainChangeBinaryCompactionSource
	if err := contextError(ctx); err != nil {
		return source, err
	}
	if indexRef.Path != "" {
		return source, unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", indexRef.Path))
	}
	if err := checkStateDomainChangeBinarySegmentChecksumContext(ctx, dir, historyRef); err != nil {
		return source, err
	}
	accessor, accessorHeader, accessorSize, err := openStateDomainChangeBinaryAccessorReaderContext(ctx, dir, accessorRef)
	if err != nil {
		return source, err
	}
	defer func() {
		if accessor != nil {
			_ = accessor.Close()
		}
	}()
	if strings.TrimSpace(accessorRef.Checksum) != "" {
		if err := checkStateDomainChangeBinaryAccessorChecksumContext(ctx, dir, accessorRef); err != nil {
			return source, err
		}
	} else {
		if err := checkStateDomainChangeBinaryAccessorLayoutReaderContext(ctx, accessorRef, accessor, accessorHeader, accessorSize); err != nil {
			return source, err
		}
	}

	segment, segmentHeader, segmentSize, err := openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx, dir, historyRef, 1)
	if err != nil {
		return source, err
	}
	defer func() {
		if segment != nil {
			_ = segment.Close()
		}
	}()

	if !accessorRef.SelfIndexed || !isHistorySelfIndexedFormat(segmentHeader.version, accessorHeader.version) {
		return source, unsupportedLegacyHistorySegmentError(fmt.Sprintf("history v%d / accessor v%d for %q", segmentHeader.version, accessorHeader.version, historyRef.Path))
	}
	if accessorHeader.fromTxNum != segmentHeader.fromTxNum || accessorHeader.toTxNum != segmentHeader.toTxNum {
		return source, fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want segment range [%d,%d]",
			accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
	}
	if accessorHeader.count != segmentHeader.count {
		return source, fmt.Errorf("snapshots: state-domain-change binary accessor %q count %d, want segment count %d",
			accessorRef.Path, accessorHeader.count, segmentHeader.count)
	}
	if err := verifyStateDomainChangeBinaryV6DictionaryPair(contextReaderAt{ctx: ctx, r: segment}, contextReaderAt{ctx: ctx, r: accessor}, accessorSize); err != nil {
		return source, err
	}
	count, offset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(contextReaderAt{ctx: ctx, r: segment}, segmentSize, historyRef, segmentHeader)
	if err != nil {
		return source, err
	}
	segCloseErr := segment.Close()
	segment = nil
	accCloseErr := accessor.Close()
	accessor = nil
	if err := errors.Join(segCloseErr, accCloseErr); err != nil {
		return source, err
	}
	return stateDomainChangeBinaryCompactionSource{
		history:       historyRef,
		accessor:      accessorRef,
		segmentHeader: segmentHeader,
		segmentSize:   segmentSize,
		txRangeCount:  count,
		recordOffset:  offset,
	}, nil
}

func historyCompactionCompanion(candidate historyCompactionCandidate, kind SegmentKind) (SegmentRef, bool) {
	for _, ref := range candidate.companions {
		if ref.Kind == kind {
			return ref, true
		}
	}
	return SegmentRef{}, false
}

func stateDomainChangeBinaryCompactionRecordCount(sources []stateDomainChangeBinaryCompactionSource) (uint64, error) {
	var total uint64
	for _, source := range sources {
		if source.segmentHeader.count > math.MaxUint64-total {
			return 0, fmt.Errorf("snapshots: compacted state-domain-change record count overflows")
		}
		total += source.segmentHeader.count
	}
	return total, nil
}

// iterateMergedStateDomainChangeBinaryCompactionTxRanges streams the source
// tables in block order and merges duplicate block rows created when a cold
// history boundary splits a block's txNum range.
func iterateMergedStateDomainChangeBinaryCompactionTxRanges(ctx context.Context, dir string, sources []stateDomainChangeBinaryCompactionSource, fn func(*rawdb.StateTxRange) error) error {
	var pending *rawdb.StateTxRange
	emitPending := func() error {
		if pending == nil {
			return nil
		}
		if err := fn(pending); err != nil {
			return err
		}
		pending = nil
		return nil
	}
	if err := iterateStateDomainChangeBinaryCompactionTxRanges(ctx, dir, sources, func(row *rawdb.StateTxRange) error {
		if pending == nil {
			pending = cloneStateTxRangeForSegment(row)
			return nil
		}
		if row.BlockNum < pending.BlockNum {
			return fmt.Errorf("snapshots: compacted state-domain-change tx ranges regress from block %d to %d", pending.BlockNum, row.BlockNum)
		}
		if row.BlockNum == pending.BlockNum {
			if row.BlockHash != pending.BlockHash {
				return fmt.Errorf("snapshots: state-domain history has multiple hashes for block %d", row.BlockNum)
			}
			if row.BeginTxNum < pending.BeginTxNum {
				pending.BeginTxNum = row.BeginTxNum
			}
			if row.EndTxNum > pending.EndTxNum {
				pending.EndTxNum = row.EndTxNum
			}
			return nil
		}
		if err := emitPending(); err != nil {
			return err
		}
		pending = cloneStateTxRangeForSegment(row)
		return nil
	}); err != nil {
		return err
	}
	return emitPending()
}

func iterateStateDomainChangeBinaryCompactionTxRanges(ctx context.Context, dir string, sources []stateDomainChangeBinaryCompactionSource, fn func(*rawdb.StateTxRange) error) error {
	for _, source := range sources {
		if err := contextError(ctx); err != nil {
			return err
		}
		reader, header, logicalSize, err := openStateDomainChangeBinarySegmentReader(dir, source.history)
		if err != nil {
			return err
		}
		if header != source.segmentHeader || logicalSize != source.segmentSize {
			_ = reader.Close()
			return fmt.Errorf("snapshots: state-domain-change binary segment %q changed during compaction", source.history.Path)
		}
		count, recordOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, source.history, header)
		if err != nil {
			_ = reader.Close()
			return err
		}
		if count != source.txRangeCount || recordOffset != source.recordOffset {
			_ = reader.Close()
			return fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table changed during compaction", source.history.Path)
		}
		if recordOffset > math.MaxInt64 {
			_ = reader.Close()
			return fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", source.history.Path)
		}
		var previousBlock, previousEnd uint64
		for i := uint64(0); i < count; i++ {
			if err := contextError(ctx); err != nil {
				_ = reader.Close()
				return err
			}
			offset := stateDomainChangeBinaryTxRangeTableStart(header.version) + 8 + i*stateDomainChangeBinaryTxRangeSize
			var raw [stateDomainChangeBinaryTxRangeSize]byte
			if _, err := reader.ReadAt(raw[:], int64(offset)); err != nil {
				_ = reader.Close()
				return err
			}
			row := decodeStateDomainChangeBinaryTxRange(raw[:])
			if row.EndTxNum < row.BeginTxNum || row.EndTxNum < source.history.FromTxNum || row.BeginTxNum > source.history.ToTxNum {
				_ = reader.Close()
				return fmt.Errorf("snapshots: invalid state-domain-change tx range for block %d in %q", row.BlockNum, source.history.Path)
			}
			if i > 0 && (row.BlockNum <= previousBlock || row.BeginTxNum <= previousEnd) {
				_ = reader.Close()
				return fmt.Errorf("snapshots: state-domain-change tx ranges in %q are not sorted", source.history.Path)
			}
			if err := fn(row); err != nil {
				_ = reader.Close()
				return err
			}
			previousBlock, previousEnd = row.BlockNum, row.EndTxNum
		}
		if err := reader.Close(); err != nil {
			return err
		}
	}
	return nil
}

func verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	return verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(context.Background(), dir, historyRef, indexRef, accessorRef)
}

func verifyStateDomainChangeBinaryCompanionChecksumsContext(ctx context.Context, dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	if indexRef.Path != "" {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", indexRef.Path))
	}
	if !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change history %q missing self-indexed V13 accessor", historyRef.Path)
	}
	for _, ref := range []SegmentRef{historyRef, accessorRef} {
		if strings.TrimSpace(ref.Checksum) == "" {
			return fmt.Errorf("snapshots: segment %q has no checksum for cached semantic verification", ref.Path)
		}
	}
	if err := checkStateDomainChangeBinarySegmentChecksumContext(ctx, dir, historyRef); err != nil {
		return err
	}
	return checkStateDomainChangeBinaryAccessorChecksumContext(ctx, dir, accessorRef)
}

// testAfterBinaryAuthBeforeReadHook is a test-only seam invoked right after
// authenticating a binary history file and before semantic consumption reads
// from the already-open authenticated descriptor.
var testAfterBinaryAuthBeforeReadHook func(physPath string)

type nonClosingHistorySegmentReader struct {
	historySegmentReader
}

func (nonClosingHistorySegmentReader) Close() error { return nil }

func openAuthenticatedHistoryBinaryFileBoundContext(ctx context.Context, binding authenticatedSnapshotRootBinding, ref SegmentRef, requireChecksum bool) (*os.File, os.FileInfo, string, string, verifiedSnapshotFileFingerprint, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	if requireChecksum && strings.TrimSpace(ref.Checksum) == "" {
		return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: segment %q has no checksum", ref.Path)
	}
	f, normRel, physPath, preStat, err := openSnapshotRegularFileStrictBound(binding, ref.Path)
	if err != nil {
		return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
	}
	if ref.Size != 0 && uint64(preStat.Size()) != ref.Size {
		_ = f.Close()
		return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, preStat.Size(), ref.Size)
	}
	preFP := snapshotFileFingerprint(preStat)
	if ref.Checksum != "" {
		h := sha256.New()
		if _, err := copyStateDomainChangeHistoryData(h, contextReader{ctx: ctx, r: f}); err != nil {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if hook := testDuringImmutableFileHashHook; hook != nil {
			hook(physPath)
		}
		if got := "sha256:" + hex.EncodeToString(h.Sum(nil)); got != ref.Checksum {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, got, ref.Checksum)
		}
		if err := verifyAuthenticatedOpenFileUnchanged(f, preStat, preFP, ref.Path); err != nil {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if err := binding.verify(ref.Path); err != nil {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(binding.canonRoot, normRel, physPath, preStat, ref.Path); err != nil {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			_ = f.Close()
			return nil, nil, "", "", verifiedSnapshotFileFingerprint{}, err
		}
	}
	if hook := testAfterBinaryAuthBeforeReadHook; hook != nil {
		hook(physPath)
	}
	return f, preStat, normRel, physPath, preFP, nil
}

func openAuthenticatedHistoryBinaryFileContext(ctx context.Context, dir string, ref SegmentRef, requireChecksum bool) (*os.File, os.FileInfo, string, string, string, verifiedSnapshotFileFingerprint, error) {
	binding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, nil, "", "", "", verifiedSnapshotFileFingerprint{}, err
	}
	f, preStat, normRel, physPath, preFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, binding, ref, requireChecksum)
	if err != nil {
		return nil, nil, "", "", "", verifiedSnapshotFileFingerprint{}, err
	}
	return f, preStat, binding.canonRoot, normRel, physPath, preFP, nil
}

func verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(ctx context.Context, dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if historyRef.Dataset != SegmentDatasetStateDomainChange || historyRef.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", historyRef.Path, historyRef.Dataset, historyRef.Kind)
	}
	if err := validateSegment(historyRef, historyRef.FromTxNum, historyRef.ToTxNum); err != nil {
		return err
	}
	if indexRef.Path != "" {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", indexRef.Path))
	}
	if !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change binary history %q requires self-indexed V13 accessor", historyRef.Path)
	}
	if accessorRef.Dataset != SegmentDatasetStateDomainChange || accessorRef.Kind != SegmentAccessor {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", accessorRef.Path, accessorRef.Dataset, accessorRef.Kind)
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return err
	}

	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return err
	}
	segRaw, segStat, segNormRel, segPhys, segFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, historyRef, false)
	if err != nil {
		return err
	}
	segment, segmentSize, segmentHeader, err := openHistorySegmentFromFileContext(ctx, rootBinding.canonRoot, historyRef, segRaw, segStat, cbCacheBlocks, false)
	if err != nil {
		return err
	}
	defer segment.Close()

	accRaw, accStat, accNormRel, accPhys, accFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accessorRef, true)
	if err != nil {
		return err
	}
	accessorFile, accessorHeader, accessorSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, accessorRef, accRaw, accStat, cbCacheBlocks)
	if err != nil {
		return err
	}
	defer accessorFile.Close()

	if !isHistorySelfIndexedFormat(segmentHeader.version, accessorHeader.version) {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("history v%d / accessor v%d for %q", segmentHeader.version, accessorHeader.version, historyRef.Path))
	}

	segmentReader := contextReaderAt{ctx: ctx, r: segment}
	if _, err := validateStateDomainChangeBinaryTxRangeTableAt(segmentReader, segmentSize, historyRef, segmentHeader); err != nil {
		return err
	}
	if segmentHeader.count > uint64(int(^uint(0)>>1)) {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q count %d exceeds verifier capacity", historyRef.Path, segmentHeader.count)
	}

	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	if accessorHeader.fromTxNum != segmentHeader.fromTxNum || accessorHeader.toTxNum != segmentHeader.toTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want segment range [%d,%d]",
			accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
	}
	if accessorHeader.count != segmentHeader.count {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q count %d, want segment count %d", accessorRef.Path, accessorHeader.count, segmentHeader.count)
	}
	if err := checkStateDomainChangeBinaryAccessorLayoutReaderContext(ctx, accessorRef, accessorFile, accessorHeader, accessorSize); err != nil {
		return err
	}

	kc := unwrapHistoryKeyClusteredSegmentReader(segment)
	if kc == nil {
		return errors.New("snapshots: missing key-clustered V7 segment reader")
	}
	if err := verifyHistoryKeyClusteredCompanionPair(ctx, kc, accessorReader, accessorSize); err != nil {
		return err
	}

	if err := rootBinding.verify(historyRef.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, historyRef.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, historyRef.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accessorRef.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accessorRef.Path)
}

func createStateDomainChangeBinaryTempFile(dir, relPath string) (*os.File, string, error) {
	abs := filepath.Join(dir, relPath)
	tempDir := filepath.Dir(abs)
	if err := os.MkdirAll(tempDir, 0o755); err != nil {
		return nil, "", err
	}
	return createStateDomainChangeBinaryTempFileInDir(tempDir, filepath.Base(abs))
}

func createStateDomainChangeBinaryTempFileInDir(dir, base string) (*os.File, string, error) {
	tmp, err := os.CreateTemp(dir, "."+base+".*.tmp")
	if err != nil {
		return nil, "", err
	}
	return tmp, tmp.Name(), nil
}

func closeAndHashStateDomainChangeBinaryTemp(file *os.File, tmpName string) (uint64, string, error) {
	return closeAndHashStateDomainChangeBinaryTempContext(context.Background(), file, tmpName)
}

func closeAndHashStateDomainChangeBinaryTempContext(ctx context.Context, file *os.File, tmpName string) (uint64, string, error) {
	if err := contextError(ctx); err != nil {
		return 0, "", err
	}
	if err := syncAndCloseStateDomainChangeBinaryTemp(file); err != nil {
		return 0, "", err
	}
	return stateDomainChangeBinaryFileMetadataContext(ctx, tmpName)
}

func syncAndCloseStateDomainChangeBinaryTemp(file *os.File) error {
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func stateDomainChangeBinaryFileMetadata(path string) (uint64, string, error) {
	return stateDomainChangeBinaryFileMetadataContext(context.Background(), path)
}

func stateDomainChangeBinaryFileMetadataContext(ctx context.Context, path string) (uint64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := copyStateDomainChangeHistoryData(hash, contextReader{ctx: ctx, r: file})
	if err != nil {
		return 0, "", err
	}
	return uint64(size), "sha256:" + hex.EncodeToString(hash.Sum(nil)), nil
}

func readStateDomainChangeBinarySegment(dir string, ref SegmentRef) ([]*rawdb.StateDomainChange, error) {
	changes, _, err := readStateDomainChangeBinarySegmentAndTxRanges(dir, ref)
	return changes, err
}

func readStateDomainChangeBinarySegmentAndTxRanges(dir string, ref SegmentRef) ([]*rawdb.StateDomainChange, []*rawdb.StateTxRange, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, nil, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, nil, err
	}
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, nil, err
	}
	ctx := context.Background()
	segRaw, segStat, segNormRel, segPhys, segFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, ref, false)
	if err != nil {
		return nil, nil, err
	}
	reader, logicalSize, header, err := openHistorySegmentFromFileContext(ctx, rootBinding.canonRoot, ref, segRaw, segStat, cbCacheBlocks, false)
	if err != nil {
		return nil, nil, err
	}
	defer reader.Close()

	accRef := SegmentRef{
		Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
		FromTxNum: ref.FromTxNum, ToTxNum: ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps, Path: stateDomainChangeBinaryAccessorPath(ref.Path),
	}
	accRaw, accStat, accNormRel, accPhys, accFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accRef, false)
	if err != nil {
		return nil, nil, err
	}
	accReader, accHeader, accSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, accRef, accRaw, accStat, cbCacheBlocks)
	if err != nil {
		return nil, nil, err
	}
	defer accReader.Close()
	if !isHistoryKeyClusteredAccessor(accHeader.version) {
		return nil, nil, unsupportedLegacyHistoryAccessorError(accHeader.version)
	}

	txRanges, _, err := readStateDomainChangeBinaryTxRangeTableAt(reader, logicalSize, ref, header)
	if err != nil {
		return nil, nil, err
	}
	kc := unwrapHistoryKeyClusteredSegmentReader(reader)
	if kc == nil {
		return nil, nil, errors.New("snapshots: missing key-clustered V7 segment reader")
	}
	histReader, _ := reader.(*stateDomainChangeHistoryReader)
	changes := make([]*rawdb.StateDomainChange, 0, header.count)
	if err := kc.IterateChronological(ctx, rootBinding.canonRoot, accReader, accSize, ref.FromTxNum, ref.ToTxNum, true, histReader, func(change *rawdb.StateDomainChange, _ uint32) (bool, error) {
		changes = append(changes, change)
		return true, nil
	}); err != nil {
		return nil, nil, err
	}
	if uint64(len(changes)) != header.count {
		return nil, nil, fmt.Errorf("snapshots: V7 segment %q yielded %d records, want %d", ref.Path, len(changes), header.count)
	}
	if err := validateStateDomainChangeBinaryRecords(ref.FromTxNum, ref.ToTxNum, changes); err != nil {
		return nil, nil, err
	}
	if err := rootBinding.verify(ref.Path); err != nil {
		return nil, nil, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, ref.Path); err != nil {
		return nil, nil, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, ref.Path); err != nil {
		return nil, nil, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accRef.Path); err != nil {
		return nil, nil, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accRef.Path); err != nil {
		return nil, nil, err
	}
	return changes, txRanges, nil
}

func readStateDomainChangeBinaryTxRanges(dir string, ref SegmentRef) ([]*rawdb.StateTxRange, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	rootBinding, err := captureAuthenticatedSnapshotRootBinding(dir)
	if err != nil {
		return nil, err
	}
	ctx := context.Background()
	segRaw, segStat, segNormRel, segPhys, segFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, ref, false)
	if err != nil {
		return nil, err
	}
	reader, logicalSize, header, err := openHistorySegmentFromFileContext(ctx, rootBinding.canonRoot, ref, segRaw, segStat, 1, false)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	txRanges, _, err := readStateDomainChangeBinaryTxRangeTableAt(reader, logicalSize, ref, header)
	if err != nil {
		return nil, err
	}
	if err := rootBinding.verify(ref.Path); err != nil {
		return nil, err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, ref.Path); err != nil {
		return nil, err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, ref.Path); err != nil {
		return nil, err
	}
	return txRanges, nil
}

// restoreStateDomainChangeBinarySegmentAuthenticated authenticates one V7+V13
// history pair ONCE on its open descriptors under rootBinding, streams both
// state-domain changes and explicit tx-range rows directly from those exact
// authenticated descriptors, and re-verifies open-file continuity and root
// binding before returning.
func restoreStateDomainChangeBinarySegmentAuthenticated(
	ctx context.Context,
	rootBinding authenticatedSnapshotRootBinding,
	ref SegmentRef,
	indexRef SegmentRef,
	hasAccessorRef bool,
	accessorRef SegmentRef,
	fromTxNum uint64,
	toTxNum uint64,
	requireChecksums bool,
	onChange func(*rawdb.StateDomainChange) (bool, error),
	onTxRange func(*rawdb.StateTxRange) (bool, error),
) error {
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	if indexRef.Path != "" {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", indexRef.Path))
	}
	if !hasAccessorRef || !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change binary history %q requires self-indexed V13 accessor", ref.Path)
	}

	segRaw, segStat, segNormRel, segPhys, segFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, ref, requireChecksums)
	if err != nil {
		return err
	}
	segment, segmentSize, segmentHeader, err := openHistorySegmentFromFileContext(ctx, rootBinding.canonRoot, ref, segRaw, segStat, cbCacheBlocks, false)
	if err != nil {
		return err
	}
	defer segment.Close()

	accRaw, accStat, accNormRel, accPhys, accFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accessorRef, requireChecksums)
	if err != nil {
		return err
	}
	accReader, accHeader, accSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, accessorRef, accRaw, accStat, cbCacheBlocks)
	if err != nil {
		return err
	}
	defer accReader.Close()
	if !isHistoryKeyClusteredAccessor(accHeader.version) {
		return unsupportedLegacyHistoryAccessorError(accHeader.version)
	}

	if onChange != nil {
		kc := unwrapHistoryKeyClusteredSegmentReader(segment)
		if kc == nil {
			return errors.New("snapshots: missing key-clustered V7 segment reader")
		}
		histReader, _ := segment.(*stateDomainChangeHistoryReader)
		if err := kc.IterateChronological(ctx, rootBinding.canonRoot, contextReaderAt{ctx: ctx, r: accReader}, accSize, fromTxNum, toTxNum, true, histReader, func(change *rawdb.StateDomainChange, _ uint32) (bool, error) {
			return onChange(cloneStateDomainChangeForSegment(change))
		}); err != nil {
			return err
		}
	}

	if onTxRange != nil {
		if _, err := iterateStateDomainChangeBinaryTxRangeTableAt(segment, segmentSize, ref, segmentHeader, onTxRange); err != nil {
			return err
		}
	}

	if err := rootBinding.verify(ref.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, ref.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, ref.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accessorRef.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accessorRef.Path)
}

func checkStateDomainChangeBinaryIndex(_ string, ref SegmentRef) error {
	return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx file %q", ref.Path))
}

func checkStateDomainChangeBinarySegment(dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	raw, stat, canonRoot, normRel, physPath, fp, err := openAuthenticatedHistoryBinaryFileContext(context.Background(), dir, ref, false)
	if err != nil {
		return err
	}
	reader, _, header, err := openHistorySegmentFromFileContext(nil, dir, ref, raw, stat, cbCacheBlocks, true)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header.version != stateDomainChangeBinaryVersionV7 {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("v%d segment %q", header.version, ref.Path))
	}
	if err := checkHistoryKeyClusteredSegment(context.Background(), reader, ref); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath, stat, ref.Path)
}

func checkStateDomainChangeBinarySegmentChecksum(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinarySegmentChecksumContext(context.Background(), dir, ref)
}

func verifyStateDomainChangeSegmentHeaderAt(ctx context.Context, r io.ReaderAt, path string) error {
	var magic [8]byte
	if _, err := (contextReaderAt{ctx: ctx, r: r}).ReadAt(magic[:], 0); err != nil {
		return fmt.Errorf("snapshots: read state-domain-change segment header %q: %w", path, err)
	}
	if magic != historyKeyClusteredSegmentMagic {
		switch string(magic[:]) {
		case string(stateDomainChangeBinarySegmentMagic[:]), "gtcblk01", "GTHREF01":
			return unsupportedLegacyHistorySegmentError(fmt.Sprintf("container magic %q in %q", string(magic[:]), path))
		default:
			return fmt.Errorf("snapshots: invalid state-domain-change segment magic %q in %q", string(magic[:]), path)
		}
	}
	return nil
}

func verifyStateDomainChangeAccessorHeaderAt(ctx context.Context, r io.ReaderAt, path string) error {
	var raw [12]byte
	if _, err := (contextReaderAt{ctx: ctx, r: r}).ReadAt(raw[:], 0); err != nil {
		return fmt.Errorf("snapshots: read state-domain-change accessor header %q: %w", path, err)
	}
	var magic [8]byte
	copy(magic[:], raw[:8])
	version := binary.BigEndian.Uint32(raw[8:12])
	if magic == stateDomainChangeBinaryAccessorMagic {
		if version == stateDomainChangeBinaryAccessorVersionV13 {
			return nil
		}
		if version >= 1 && version < stateDomainChangeBinaryAccessorVersionV13 {
			return unsupportedLegacyHistoryAccessorError(version)
		}
	}
	if string(magic[:]) == "GTHREF01" || string(magic[:]) == "gtcblk01" {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("accessor container magic %q in %q", string(magic[:]), path))
	}
	return fmt.Errorf("snapshots: invalid state-domain-change accessor magic %q version %d in %q", string(magic[:]), version, path)
}

func checkStateDomainChangePairPhysicalFormatContext(ctx context.Context, dir string, refs [3]SegmentRef) error {
	if refs[1].Path != "" {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx companion %q", refs[1].Path))
	}
	if !refs[2].SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change history %q missing self-indexed V13 accessor", refs[0].Path)
	}
	segFile, _, _, _, _, err := openSnapshotRegularFileStrict(dir, refs[0].Path)
	if err != nil {
		return err
	}
	segErr := verifyStateDomainChangeSegmentHeaderAt(ctx, segFile, refs[0].Path)
	_ = segFile.Close()
	if segErr != nil {
		return segErr
	}
	accFile, _, _, _, _, err := openSnapshotRegularFileStrict(dir, refs[2].Path)
	if err != nil {
		return err
	}
	accErr := verifyStateDomainChangeAccessorHeaderAt(ctx, accFile, refs[2].Path)
	_ = accFile.Close()
	return accErr
}

func checkStateDomainChangeBinarySegmentChecksumContext(ctx context.Context, dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	f, _, _, _, _, _, err := openAuthenticatedHistoryBinaryFileContext(ctx, dir, ref, false)
	if err != nil {
		return err
	}
	hdrErr := verifyStateDomainChangeSegmentHeaderAt(ctx, f, ref.Path)
	_ = f.Close()
	return hdrErr
}

func checkStateDomainChangeBinaryAccessor(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryAccessorContext(context.Background(), dir, ref)
}

func checkStateDomainChangeBinaryAccessorChecksumContext(ctx context.Context, dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentAccessor {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	f, _, _, _, _, _, err := openAuthenticatedHistoryBinaryFileContext(ctx, dir, ref, true)
	if err != nil {
		return err
	}
	hdrErr := verifyStateDomainChangeAccessorHeaderAt(ctx, f, ref.Path)
	_ = f.Close()
	return hdrErr
}

func checkStateDomainChangeBinaryAccessorContext(ctx context.Context, dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryAccessorValidationContext(ctx, dir, ref, true)
}

func checkStateDomainChangeBinaryAccessorLayoutContext(ctx context.Context, dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryAccessorValidationContext(ctx, dir, ref, false)
}

func checkStateDomainChangeBinaryAccessorValidationContext(ctx context.Context, dir string, ref SegmentRef, verifyChecksum bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentAccessor {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	authRef := ref
	if !verifyChecksum {
		authRef.Checksum = ""
	}
	raw, stat, canonRoot, normRel, physPath, fp, err := openAuthenticatedHistoryBinaryFileContext(ctx, dir, authRef, false)
	if err != nil {
		return err
	}
	accessorFile, header, fileSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, ref, raw, stat, cbCacheBlocks)
	if err != nil {
		return err
	}
	defer accessorFile.Close()
	if err := checkStateDomainChangeBinaryAccessorLayoutReaderContext(ctx, ref, accessorFile, header, fileSize); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath, stat, ref.Path)
}

func checkStateDomainChangeBinaryAccessorLayoutReaderContext(ctx context.Context, ref SegmentRef, accessorFile historySegmentReader, header stateDomainChangeBinaryHeader, fileSize uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !isHistoryKeyClusteredAccessor(header.version) {
		return unsupportedLegacyHistoryAccessorError(header.version)
	}
	if fileSize > math.MaxInt64 {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q logical size %d exceeds int64", ref.Path, fileSize)
	}
	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
	defer releaseStateDomainChangeAccessorValidationReader(&buffered)
	return checkStateDomainChangeBinaryAccessorV13(ctx, contextReaderAt{ctx: ctx, r: buffered}, fileSize)
}

func iterateStateDomainChangeBinarySegmentTxRangeByIndexFile(_ string, _ SegmentRef, indexRef SegmentRef, _, _ uint64, _ func(*rawdb.StateDomainChange) (bool, error)) error {
	return unsupportedLegacyHistorySegmentError(fmt.Sprintf("standalone .idx file %q", indexRef.Path))
}

func iterateStateDomainChangeBinarySegmentTxRangeByAccessorFile(dir string, ref SegmentRef, accessorRef SegmentRef, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeBinarySegmentTxRangeByAccessorFileContext(context.Background(), dir, ref, accessorRef, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeBinarySegmentTxRangeByAccessorFileContext(ctx context.Context, dir string, ref SegmentRef, accessorRef SegmentRef, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := contextError(ctx); err != nil {
		return err
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	if accessorRef.Dataset != SegmentDatasetStateDomainChange || accessorRef.Kind != SegmentAccessor {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", accessorRef.Path, accessorRef.Dataset, accessorRef.Kind)
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return err
	}
	segmentFile, _, segmentHeader, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return err
	}
	defer segmentFile.Close()
	if segmentHeader.version != stateDomainChangeBinaryVersionV7 {
		return unsupportedLegacyHistorySegmentError(fmt.Sprintf("v%d segment %q", segmentHeader.version, ref.Path))
	}

	accFile, accHeader, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, accessorRef)
	if err != nil {
		return err
	}
	defer accFile.Close()
	if !isHistoryKeyClusteredAccessor(accHeader.version) {
		return unsupportedLegacyHistoryAccessorError(accHeader.version)
	}
	if accHeader.fromTxNum != ref.FromTxNum || accHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accHeader.fromTxNum, accHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	kc := unwrapHistoryKeyClusteredSegmentReader(segmentFile)
	if kc == nil {
		return errors.New("snapshots: missing key-clustered V7 segment reader")
	}
	histReader, _ := segmentFile.(*stateDomainChangeHistoryReader)
	return kc.IterateChronological(ctx, dir, accFile, accSize, fromTxNum, toTxNum, true, histReader, func(change *rawdb.StateDomainChange, _ uint32) (bool, error) {
		return fn(change)
	})
}

func readStateDomainChangeBinaryTxRangeForBlockByIndexFile(dir string, ref SegmentRef, indexRef SegmentRef, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(context.Background(), dir, ref, indexRef, blockNum)
}

func readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(ctx context.Context, dir string, ref SegmentRef, indexRef SegmentRef, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	_, row, found, err := probeStateDomainChangeBinaryTxRangeForBlockContext(ctx, dir, ref, indexRef, blockNum)
	return row, found, err
}

// probeStateDomainChangeBinaryTxRangeForBlockContext opens one V7 history
// segment once, extracts its inclusive [firstBlock, lastBlock] bounds from its
// fixed-width tx-range table, and if blockNum lies inside those bounds resolves
// blockNum on the already-open reader without reopening the file.
func probeStateDomainChangeBinaryTxRangeForBlockContext(ctx context.Context, dir string, ref SegmentRef, _ SegmentRef, blockNum uint64) (stateTxRangeSegmentBounds, *rawdb.StateTxRange, bool, error) {
	if err := contextError(ctx); err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return stateTxRangeSegmentBounds{}, nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	segmentFile, segmentSize, segmentHeader, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, cbCacheBlocks)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	defer segmentFile.Close()

	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(segmentFile, segmentSize, ref, segmentHeader)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	if count == 0 {
		return stateTxRangeSegmentBounds{}, nil, false, nil
	}
	if payloadOffset > math.MaxInt64 {
		return stateTxRangeSegmentBounds{}, nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", ref.Path)
	}
	firstRow, err := readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	lastRow := firstRow
	if count > 1 {
		lastRow, err = readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, count-1)
		if err != nil {
			return stateTxRangeSegmentBounds{}, nil, false, err
		}
	}
	if lastRow.BlockNum < firstRow.BlockNum {
		return stateTxRangeSegmentBounds{}, nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
	}
	bounds := stateTxRangeSegmentBounds{
		firstBlock: firstRow.BlockNum,
		rowCount:   count,
		firstTx:    firstRow.BeginTxNum,
		lastTx:     lastRow.EndTxNum,
		lastBlock:  lastRow.BlockNum,
		hasBlocks:  true,
	}
	if blockNum < bounds.firstBlock || blockNum > bounds.lastBlock {
		return bounds, nil, false, nil
	}
	if blockNum == firstRow.BlockNum {
		return bounds, firstRow, true, nil
	}
	if blockNum == lastRow.BlockNum {
		return bounds, lastRow, true, nil
	}
	row, _, found, err := findStateDomainChangeBinaryTxRangeForBlock(segmentFile, segmentSize, ref, segmentHeader, blockNum)
	return bounds, row, found, err
}

// iterateStateDomainChangeBinaryTxRangesByBlockRangeContext opens one V7
// history segment once, returns its block bounds, and streams all tx-range rows
// with blockNum in [fromBlock, toBlock] in ascending block order.
func iterateStateDomainChangeBinaryTxRangesByBlockRangeContext(ctx context.Context, dir string, ref SegmentRef, _ SegmentRef, fromBlock, toBlock uint64, fn func(*rawdb.StateTxRange) (bool, error)) (stateTxRangeSegmentBounds, bool, error) {
	if err := contextError(ctx); err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return stateTxRangeSegmentBounds{}, false, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	segmentFile, segmentSize, segmentHeader, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, cbCacheBlocks)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	defer segmentFile.Close()

	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(segmentFile, segmentSize, ref, segmentHeader)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	if count == 0 {
		return stateTxRangeSegmentBounds{}, true, nil
	}
	if payloadOffset > math.MaxInt64 {
		return stateTxRangeSegmentBounds{}, false, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", ref.Path)
	}
	firstRow, err := readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	lastRow := firstRow
	if count > 1 {
		lastRow, err = readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, count-1)
		if err != nil {
			return stateTxRangeSegmentBounds{}, false, err
		}
	}
	if lastRow.BlockNum < firstRow.BlockNum {
		return stateTxRangeSegmentBounds{}, false, fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
	}
	bounds := stateTxRangeSegmentBounds{
		firstBlock: firstRow.BlockNum,
		rowCount:   count,
		firstTx:    firstRow.BeginTxNum,
		lastTx:     lastRow.EndTxNum,
		lastBlock:  lastRow.BlockNum,
		hasBlocks:  true,
	}
	if toBlock < bounds.firstBlock || fromBlock > bounds.lastBlock {
		return bounds, true, nil
	}
	low, high := uint64(0), count
	if fromBlock > firstRow.BlockNum {
		for low < high {
			mid := low + (high-low)/2
			row, err := readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, mid)
			if err != nil {
				return bounds, false, err
			}
			if row.BlockNum < fromBlock {
				low = mid + 1
			} else {
				high = mid
			}
		}
	}
	for i := low; i < count; i++ {
		if err := contextError(ctx); err != nil {
			return bounds, false, err
		}
		var row *rawdb.StateTxRange
		switch i {
		case 0:
			row = firstRow
		case count - 1:
			row = lastRow
		default:
			row, err = readStateDomainChangeBinaryTxRangeAt(segmentFile, ref, segmentHeader.version, i)
			if err != nil {
				return bounds, false, err
			}
		}
		if row.BlockNum > toBlock {
			break
		}
		if row.BlockNum < fromBlock {
			continue
		}
		cont, err := fn(cloneStateTxRangeForSegment(row))
		if err != nil || !cont {
			return bounds, cont, err
		}
	}
	return bounds, true, nil
}

// readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext resolves the
// StateTxRange covering txNum inside one V7 history segment using O(log B)
// lookup in its tx-range table.
func readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext(ctx context.Context, dir string, ref SegmentRef, _ SegmentRef, txNum uint64) (*rawdb.StateTxRange, bool, error) {
	if err := contextError(ctx); err != nil {
		return nil, false, err
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, false, err
	}
	segmentFile, segmentSize, segmentHeader, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, cbCacheBlocks)
	if err != nil {
		return nil, false, err
	}
	defer segmentFile.Close()
	count, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(segmentFile, segmentSize, ref, segmentHeader)
	if err != nil {
		return nil, false, err
	}
	if count == 0 {
		return nil, false, nil
	}
	return findStateDomainChangeBinaryTxRangeForTxNumOptional(segmentFile, segmentSize, ref, segmentHeader, txNum)
}

func readStateDomainChangeBinarySegmentByAccessorFile(dir string, ref SegmentRef, accessorRef SegmentRef, lookupKey []byte, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	var changes []*rawdb.StateDomainChange
	err := iterateStateDomainChangeBinarySegmentByAccessorFile(dir, ref, accessorRef, lookupKey, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
		changes = append(changes, change)
		return true, nil
	})
	return changes, err
}

func iterateStateDomainChangeBinarySegmentByAccessorFile(dir string, ref SegmentRef, accessorRef SegmentRef, lookupKey []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeBinarySegmentByAccessorKeysFile(context.Background(), dir, ref, accessorRef, [][]byte{lookupKey}, fromTxNum, toTxNum, func(_ []byte, change *rawdb.StateDomainChange) (bool, error) {
		return fn(change)
	})
}

func iterateStateDomainChangeBinarySegmentByAccessorKeysFile(ctx context.Context, dir string, ref SegmentRef, accessorRef SegmentRef, lookupKeys [][]byte, fromTxNum, toTxNum uint64, fn func([]byte, *rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx, dir, nil, ref, accessorRef, lookupKeys, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeBinarySegmentByAccessorKeysFileWithCache(ctx context.Context, dir string, cache *ImmutableReadCache, ref SegmentRef, accessorRef SegmentRef, lookupKeys [][]byte, fromTxNum, toTxNum uint64, fn func([]byte, *rawdb.StateDomainChange) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if len(lookupKeys) == 0 {
		return nil
	}
	for _, lookupKey := range lookupKeys {
		if len(lookupKey) == 0 {
			return errors.New("snapshots: empty state-domain-change accessor lookup key")
		}
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	var (
		accessorFile   historySegmentReader
		accessorHeader stateDomainChangeBinaryHeader
		accessorSize   uint64
		err            error
	)
	if cache != nil {
		accessorFile, accessorHeader, accessorSize, err = cache.acquireAccessorReader(ctx, dir, accessorRef)
	} else {
		accessorFile, accessorHeader, accessorSize, err = openStateDomainChangeBinaryAccessorReaderContext(ctx, dir, accessorRef)
	}
	if err != nil {
		return err
	}
	defer func() { _ = accessorFile.Close() }()
	if accessorHeader.fromTxNum != ref.FromTxNum || accessorHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if !isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return unsupportedLegacyHistoryAccessorError(accessorHeader.version)
	}

	var (
		segmentFile historySegmentReader
		segmentSize uint64
		segOpened   bool
	)
	defer func() {
		if segmentFile != nil {
			_ = segmentFile.Close()
		}
	}()
	openSegment := func() (io.ReaderAt, uint64, error) {
		if segOpened {
			return segmentFile, segmentSize, nil
		}
		var (
			sf  historySegmentReader
			ss  uint64
			err error
		)
		if cache != nil {
			sf, ss, _, err = cache.acquireHistorySegmentReader(ctx, dir, ref)
		} else {
			sf, ss, _, err = openHistorySegmentForReadContext(ctx, dir, ref, cbCacheBlocks, false)
		}
		if err != nil {
			return nil, 0, err
		}
		if err := verifyStateDomainChangeBinaryV6DictionaryPair(sf, contextReaderAt{ctx: ctx, r: accessorFile}, accessorSize); err != nil {
			_ = sf.Close()
			return nil, 0, err
		}
		segmentFile = sf
		segmentSize = ss
		segOpened = true
		return segmentFile, segmentSize, nil
	}

	return iterateHistoryKeyClusteredByAccessorKeysLazyContext(ctx, openSegment, contextReaderAt{ctx: ctx, r: accessorFile}, accessorSize, lookupKeys, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeBinarySegmentByAccessorPrefixFile(dir string, ref SegmentRef, accessorRef SegmentRef, lookupPrefix []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	return iterateStateDomainChangeBinarySegmentByAccessorPrefixFileContext(
		context.Background(), dir, nil, ref, accessorRef, lookupPrefix, nil, fromTxNum, toTxNum, false, nil, fn,
	)
}

func iterateStateDomainChangeBinarySegmentByAccessorPrefixFileContext(
	ctx context.Context,
	dir string,
	cache *ImmutableReadCache,
	ref SegmentRef,
	accessorRef SegmentRef,
	lookupPrefix []byte,
	_ func() [][]byte,
	fromTxNum, toTxNum uint64,
	firstOnlyPerKey bool,
	skipAccessorKey func([]byte) bool,
	fn func(*rawdb.StateDomainChange) (bool, error),
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if len(lookupPrefix) == 0 {
		return errors.New("snapshots: empty state-domain-change accessor lookup prefix")
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}

	var (
		accessorFile   historySegmentReader
		accessorHeader stateDomainChangeBinaryHeader
		accessorSize   uint64
		err            error
	)
	if cache != nil {
		accessorFile, accessorHeader, accessorSize, err = cache.acquireAccessorReader(ctx, dir, accessorRef)
	} else {
		accessorFile, accessorHeader, accessorSize, err = openStateDomainChangeBinaryAccessorReaderContext(ctx, dir, accessorRef)
	}
	if err != nil {
		return err
	}
	defer func() { _ = accessorFile.Close() }()
	if accessorHeader.fromTxNum != ref.FromTxNum || accessorHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if !isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return unsupportedLegacyHistoryAccessorError(accessorHeader.version)
	}

	var (
		segmentFile historySegmentReader
		segmentSize uint64
		segOpened   bool
	)
	defer func() {
		if segmentFile != nil {
			_ = segmentFile.Close()
		}
	}()
	openSegment := func() (io.ReaderAt, uint64, error) {
		if segOpened {
			return segmentFile, segmentSize, nil
		}
		var (
			sf  historySegmentReader
			ss  uint64
			err error
		)
		if cache != nil {
			sf, ss, _, err = cache.acquireHistorySegmentReader(ctx, dir, ref)
		} else {
			sf, ss, _, err = openHistorySegmentForReadContext(ctx, dir, ref, cbCacheBlocks, false)
		}
		if err != nil {
			return nil, 0, err
		}
		segmentFile = sf
		segmentSize = ss
		segOpened = true
		return segmentFile, segmentSize, nil
	}

	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	return iterateHistoryKeyClusteredByAccessorPrefixLazyContext(
		ctx, openSegment, accessorReader, accessorSize, lookupPrefix, fromTxNum, toTxNum, firstOnlyPerKey, skipAccessorKey, fn,
	)
}

func putStateDomainChangeBinaryTxRangeEntry(raw *[stateDomainChangeBinaryTxRangeSize]byte, row *rawdb.StateTxRange) error {
	if row == nil {
		return errors.New("snapshots: nil state tx range entry")
	}
	if row.EndTxNum < row.BeginTxNum {
		return fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
	}
	binary.BigEndian.PutUint64(raw[0:8], row.BlockNum)
	copy(raw[8:8+common.HashLength], row.BlockHash[:])
	binary.BigEndian.PutUint64(raw[8+common.HashLength:16+common.HashLength], row.BeginTxNum)
	binary.BigEndian.PutUint64(raw[16+common.HashLength:24+common.HashLength], row.EndTxNum)
	return nil
}

func readStateDomainChangeBinaryTxRangeTableAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader) ([]*rawdb.StateTxRange, uint64, error) {
	var txRanges []*rawdb.StateTxRange
	payloadOffset, err := iterateStateDomainChangeBinaryTxRangeTableAt(r, fileSize, ref, header, func(row *rawdb.StateTxRange) (bool, error) {
		txRanges = append(txRanges, row)
		return true, nil
	})
	if err != nil {
		return nil, 0, err
	}
	return txRanges, payloadOffset, nil
}

func stateDomainChangeBinaryTxRangeTableBoundsAt(r io.ReaderAt, fileSize uint64, _ SegmentRef, header stateDomainChangeBinaryHeader) (uint64, uint64, error) {
	if header.version != stateDomainChangeBinaryVersionV7 {
		return 0, 0, unsupportedLegacyHistorySegmentError(fmt.Sprintf("v%d segment", header.version))
	}
	tableStart := stateDomainChangeBinaryTxRangeTableStart(header.version)
	if fileSize < tableStart+8 {
		return 0, 0, io.ErrUnexpectedEOF
	}
	var countRaw [8]byte
	if _, err := r.ReadAt(countRaw[:], int64(tableStart)); err != nil {
		return 0, 0, err
	}
	count := binary.BigEndian.Uint64(countRaw[:])
	if count > (math.MaxUint64-tableStart-8)/stateDomainChangeBinaryTxRangeSize {
		return 0, 0, fmt.Errorf("snapshots: state-domain-change tx range count %d overflows size", count)
	}
	payloadOffset := tableStart + 8 + count*stateDomainChangeBinaryTxRangeSize
	if payloadOffset > fileSize {
		return 0, 0, io.ErrUnexpectedEOF
	}
	return count, payloadOffset, nil
}

func stateDomainChangeBinaryTxRangeTableStart(version uint32) uint64 {
	if version == stateDomainChangeBinaryVersionV7 {
		return historyKeyClusteredHeaderSize
	}
	return stateDomainChangeBinaryHeaderSize
}

func findStateDomainChangeBinaryTxRangeForBlock(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader, blockNum uint64) (*rawdb.StateTxRange, bool, bool, error) {
	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(r, fileSize, ref, header)
	if err != nil {
		return nil, false, false, err
	}
	if count == 0 {
		return nil, false, false, nil
	}
	if payloadOffset > math.MaxInt64 {
		return nil, false, false, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", ref.Path)
	}

	low, high := uint64(0), count
	for low < high {
		mid := low + (high-low)/2
		row, err := readStateDomainChangeBinaryTxRangeAt(r, ref, header.version, mid)
		if err != nil {
			return nil, true, false, err
		}
		if row.BlockNum < blockNum {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if low == count {
		return nil, true, false, nil
	}
	row, err := readStateDomainChangeBinaryTxRangeAt(r, ref, header.version, low)
	if err != nil {
		return nil, true, false, err
	}
	if row.BlockNum != blockNum {
		return nil, true, false, nil
	}
	return row, true, true, nil
}

func findStateDomainChangeBinaryTxRangeForTxNum(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader, txNum uint64) (*rawdb.StateTxRange, error) {
	row, found, err := findStateDomainChangeBinaryTxRangeForTxNumOptional(r, fileSize, ref, header, txNum)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, fmt.Errorf("snapshots: state-domain-change tx %d is not covered by StateTxRange", txNum)
	}
	return row, nil
}

func findStateDomainChangeBinaryTxRangeForTxNumOptional(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader, txNum uint64) (*rawdb.StateTxRange, bool, error) {
	count, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(r, fileSize, ref, header)
	if err != nil {
		return nil, false, err
	}
	low, high := uint64(0), count
	for low < high {
		mid := low + (high-low)/2
		row, err := readStateDomainChangeBinaryTxRangeAt(r, ref, header.version, mid)
		if err != nil {
			return nil, false, err
		}
		if row.EndTxNum < txNum {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if low >= count {
		return nil, false, nil
	}
	row, err := readStateDomainChangeBinaryTxRangeAt(r, ref, header.version, low)
	if err != nil {
		return nil, false, err
	}
	if txNum < row.BeginTxNum || txNum > row.EndTxNum {
		return nil, false, nil
	}
	return row, true, nil
}

func readStateDomainChangeBinaryTxRangeAt(r io.ReaderAt, ref SegmentRef, version uint32, index uint64) (*rawdb.StateTxRange, error) {
	row := new(rawdb.StateTxRange)
	if err := readStateDomainChangeBinaryTxRangeAtInto(r, ref, version, index, row); err != nil {
		return nil, err
	}
	return row, nil
}

func readStateDomainChangeBinaryTxRangeAtInto(r io.ReaderAt, ref SegmentRef, version uint32, index uint64, row *rawdb.StateTxRange) error {
	if row == nil {
		return errors.New("snapshots: nil state-domain-change tx range target")
	}
	offset := stateDomainChangeBinaryTxRangeTableStart(version) + 8 + index*stateDomainChangeBinaryTxRangeSize
	var raw [stateDomainChangeBinaryTxRangeSize]byte
	if _, err := r.ReadAt(raw[:], int64(offset)); err != nil {
		return err
	}
	decodeStateDomainChangeBinaryTxRangeInto(row, raw[:])
	return validateStateDomainChangeBinaryTxRange(ref, row, index, nil)
}

func validateStateDomainChangeBinaryTxRangeTableAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader) (uint64, error) {
	return iterateStateDomainChangeBinaryTxRangeTableAt(r, fileSize, ref, header, nil)
}

func iterateStateDomainChangeBinaryTxRangeTableAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader, fn func(*rawdb.StateTxRange) (bool, error)) (uint64, error) {
	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(r, fileSize, ref, header)
	if err != nil {
		return 0, err
	}
	if payloadOffset > math.MaxInt64 {
		return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", ref.Path)
	}
	var raw [stateDomainChangeBinaryTxRangeSize]byte
	var row rawdb.StateTxRange
	var previousBlock uint64
	var previousEndTxNum uint64
	for i := uint64(0); i < count; i++ {
		offset := stateDomainChangeBinaryTxRangeTableStart(header.version) + 8 + i*stateDomainChangeBinaryTxRangeSize
		if _, err := r.ReadAt(raw[:], int64(offset)); err != nil {
			return 0, err
		}
		decodeStateDomainChangeBinaryTxRangeInto(&row, raw[:])
		if row.EndTxNum < row.BeginTxNum {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d is inverted", ref.Path, row.BlockNum)
		}
		if row.EndTxNum < ref.FromTxNum || row.BeginTxNum > ref.ToTxNum {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d outside range [%d,%d]", ref.Path, row.BlockNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && (row.BlockNum <= previousBlock || row.BeginTxNum <= previousEndTxNum) {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
		}
		previousBlock = row.BlockNum
		previousEndTxNum = row.EndTxNum
		if fn != nil {
			owned := row
			cont, err := fn(&owned)
			if err != nil {
				return 0, err
			}
			if !cont {
				return payloadOffset, nil
			}
		}
	}
	return payloadOffset, nil
}

func iterateStateDomainChangeBinaryTxRanges(dir string, ref SegmentRef, fn func(*rawdb.StateTxRange) (bool, error)) error {
	reader, logicalSize, header, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return err
	}
	defer reader.Close()
	_, err = iterateStateDomainChangeBinaryTxRangeTableAt(reader, logicalSize, ref, header, fn)
	return err
}

func decodeStateDomainChangeBinaryTxRange(raw []byte) *rawdb.StateTxRange {
	row := new(rawdb.StateTxRange)
	decodeStateDomainChangeBinaryTxRangeInto(row, raw)
	return row
}

func decodeStateDomainChangeBinaryTxRangeInto(row *rawdb.StateTxRange, raw []byte) {
	row.BlockNum = binary.BigEndian.Uint64(raw[0:8])
	row.BeginTxNum = binary.BigEndian.Uint64(raw[8+common.HashLength : 16+common.HashLength])
	row.EndTxNum = binary.BigEndian.Uint64(raw[16+common.HashLength : 24+common.HashLength])
	copy(row.BlockHash[:], raw[8:8+common.HashLength])
}

func validateStateDomainChangeBinaryTxRange(ref SegmentRef, row *rawdb.StateTxRange, index uint64, previous []*rawdb.StateTxRange) error {
	if row == nil {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q tx range %d is nil", ref.Path, index)
	}
	if row.EndTxNum < row.BeginTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d is inverted", ref.Path, row.BlockNum)
	}
	if row.EndTxNum < ref.FromTxNum || row.BeginTxNum > ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d outside range [%d,%d]", ref.Path, row.BlockNum, ref.FromTxNum, ref.ToTxNum)
	}
	if len(previous) > 0 {
		prev := previous[len(previous)-1]
		if row.BlockNum <= prev.BlockNum || row.BeginTxNum <= prev.EndTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
		}
	}
	return nil
}

func decodeStateDomainChangeBinaryHeader(data []byte, magic [8]byte) (stateDomainChangeBinaryHeader, []byte, error) {
	if len(data) < stateDomainChangeBinaryHeaderSize {
		return stateDomainChangeBinaryHeader{}, nil, fmt.Errorf("snapshots: state-domain-change binary file is too small: %d bytes", len(data))
	}
	if !bytes.Equal(data[:8], magic[:]) {
		return stateDomainChangeBinaryHeader{}, nil, errors.New("snapshots: invalid state-domain-change binary magic")
	}
	version := binary.BigEndian.Uint32(data[8:12])
	if magic == stateDomainChangeBinaryAccessorMagic {
		if version != stateDomainChangeBinaryAccessorVersionV13 {
			if version >= 1 && version < stateDomainChangeBinaryAccessorVersionV13 {
				return stateDomainChangeBinaryHeader{}, nil, unsupportedLegacyHistoryAccessorError(version)
			}
			return stateDomainChangeBinaryHeader{}, nil, fmt.Errorf("snapshots: unsupported state-domain-change accessor version %d", version)
		}
	} else {
		return stateDomainChangeBinaryHeader{}, nil, unsupportedLegacyHistorySegmentError(fmt.Sprintf("magic %q version v%d", string(magic[:]), version))
	}
	return stateDomainChangeBinaryHeader{
		version:   version,
		fromTxNum: binary.BigEndian.Uint64(data[12:20]),
		toTxNum:   binary.BigEndian.Uint64(data[20:28]),
		count:     binary.BigEndian.Uint64(data[28:36]),
	}, data[stateDomainChangeBinaryHeaderSize:], nil
}

func readStateDomainChangeBinaryHeaderAt(r io.ReaderAt, magic [8]byte) (stateDomainChangeBinaryHeader, error) {
	var header [stateDomainChangeBinaryHeaderSize]byte
	if _, err := r.ReadAt(header[:], 0); err != nil {
		return stateDomainChangeBinaryHeader{}, err
	}
	decoded, _, err := decodeStateDomainChangeBinaryHeader(header[:], magic)
	return decoded, err
}

// historySegmentReader is the io.ReaderAt + Closer interface for cold history
// segments and accessors.
type historySegmentReader interface {
	io.ReaderAt
	io.Closer
}

// stateDomainChangeHistoryReader wraps an open V7 key-clustered segment reader
// and retains a one-row StateTxRange cache for sequential and point lookups.
type stateDomainChangeHistoryReader struct {
	historySegmentReader
	ctx         context.Context
	header      stateDomainChangeBinaryHeader
	logicalSize uint64
	ref         SegmentRef
	dir         string

	mu          sync.Mutex
	lastRange   *rawdb.StateTxRange
	lastIndex   uint64
	rangeCount  uint64
	rangesReady bool
}

func (r *stateDomainChangeHistoryReader) ReadAt(p []byte, off int64) (int, error) {
	return (contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}).ReadAt(p, off)
}

func (r *stateDomainChangeHistoryReader) Close() error {
	if r == nil {
		return nil
	}
	return r.historySegmentReader.Close()
}

// stateDomainChangeTxRangeCursor is a single-threaded counterpart of
// stateDomainChangeHistoryReader.txRangeForTxNum reusing two fixed rows.
type stateDomainChangeTxRangeCursor struct {
	reader  io.ReaderAt
	ref     SegmentRef
	version uint32
	count   uint64
	index   uint64
	current rawdb.StateTxRange
	scratch rawdb.StateTxRange
	have    bool
}

func newStateDomainChangeTxRangeCursor(reader io.ReaderAt, logicalSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader) (*stateDomainChangeTxRangeCursor, error) {
	count, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, ref, header)
	if err != nil {
		return nil, err
	}
	return &stateDomainChangeTxRangeCursor{reader: reader, ref: ref, version: header.version, count: count}, nil
}

func (c *stateDomainChangeTxRangeCursor) txRangeForTxNum(txNum uint64) (*rawdb.StateTxRange, error) {
	if c == nil || c.reader == nil {
		return nil, errors.New("snapshots: nil state-domain-change tx range cursor")
	}
	if c.have && txNum >= c.current.BeginTxNum && txNum <= c.current.EndTxNum {
		return &c.current, nil
	}
	low := uint64(0)
	if c.have && txNum > c.current.EndTxNum {
		low = c.index + 1
		if low < c.count {
			if err := readStateDomainChangeBinaryTxRangeAtInto(c.reader, c.ref, c.version, low, &c.scratch); err != nil {
				return nil, err
			}
			if txNum >= c.scratch.BeginTxNum && txNum <= c.scratch.EndTxNum {
				c.current = c.scratch
				c.index = low
				c.have = true
				return &c.current, nil
			}
		}
	}
	high := c.count
	for low < high {
		mid := low + (high-low)/2
		if err := readStateDomainChangeBinaryTxRangeAtInto(c.reader, c.ref, c.version, mid, &c.scratch); err != nil {
			return nil, err
		}
		if c.scratch.EndTxNum < txNum {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if low >= c.count {
		return nil, fmt.Errorf("snapshots: state-domain-change tx %d is not covered by StateTxRange", txNum)
	}
	if err := readStateDomainChangeBinaryTxRangeAtInto(c.reader, c.ref, c.version, low, &c.scratch); err != nil {
		return nil, err
	}
	if txNum < c.scratch.BeginTxNum || txNum > c.scratch.EndTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change tx %d is not covered by StateTxRange", txNum)
	}
	c.current = c.scratch
	c.index = low
	c.have = true
	return &c.current, nil
}

func (r *stateDomainChangeHistoryReader) txRangeForTxNum(txNum uint64) (*rawdb.StateTxRange, error) {
	if err := contextError(r.ctx); err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if row := r.lastRange; row != nil && txNum >= row.BeginTxNum && txNum <= row.EndTxNum {
		return row, nil
	}
	if !r.rangesReady {
		count, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}, r.logicalSize, r.ref, r.header)
		if err != nil {
			return nil, err
		}
		r.rangeCount = count
		r.rangesReady = true
	}
	if r.lastRange != nil && txNum > r.lastRange.EndTxNum && r.lastIndex+1 < r.rangeCount {
		next, err := readStateDomainChangeBinaryTxRangeAt(contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}, r.ref, r.header.version, r.lastIndex+1)
		if err != nil {
			return nil, err
		}
		if txNum >= next.BeginTxNum && txNum <= next.EndTxNum {
			r.lastIndex++
			r.lastRange = next
			return next, nil
		}
	}
	low, high := uint64(0), r.rangeCount
	for low < high {
		mid := low + (high-low)/2
		row, err := readStateDomainChangeBinaryTxRangeAt(contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}, r.ref, r.header.version, mid)
		if err != nil {
			return nil, err
		}
		if row.EndTxNum < txNum {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if low >= r.rangeCount {
		return nil, fmt.Errorf("snapshots: state-domain-change tx %d is not covered by StateTxRange", txNum)
	}
	row, err := readStateDomainChangeBinaryTxRangeAt(contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}, r.ref, r.header.version, low)
	if err != nil {
		return nil, err
	}
	if txNum < row.BeginTxNum || txNum > row.EndTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change tx %d is not covered by StateTxRange", txNum)
	}
	r.lastIndex = low
	r.lastRange = row
	return row, nil
}

func openHistorySegmentForRead(dir string, ref SegmentRef) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimit(dir, ref, cbCacheBlocks)
}

func openHistorySegmentForSequentialRead(dir string, ref SegmentRef) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimit(dir, ref, 1)
}

func openHistorySegmentForReadWithCacheLimit(dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimitContext(nil, dir, ref, compressedCacheLimit)
}

func openHistorySegmentForReadWithCacheLimitContext(ctx context.Context, dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadContext(ctx, dir, ref, compressedCacheLimit, true)
}

func openHistorySegmentForReadContext(ctx context.Context, dir string, ref SegmentRef, compressedCacheLimit int, prepareAccessor bool) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	file, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	return openHistorySegmentFromFileContext(ctx, dir, ref, file, stat, compressedCacheLimit, prepareAccessor)
}

// openHistorySegmentFromFileContext takes ownership of file on both success and
// error paths and opens a V7 key-clustered (.seg gtkcseg1) segment reader.
// Legacy V1-V6 / compressed-block / reference-container segments fail closed.
func openHistorySegmentFromFileContext(ctx context.Context, dir string, ref SegmentRef, file *os.File, stat os.FileInfo, compressedCacheLimit int, _ bool) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		_ = file.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary segment %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	var magic [8]byte
	if _, err := (contextReaderAt{ctx: ctx, r: file}).ReadAt(magic[:], 0); err != nil {
		_ = file.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	if magic != historyKeyClusteredSegmentMagic {
		_ = file.Close()
		switch string(magic[:]) {
		case string(stateDomainChangeBinarySegmentMagic[:]), "gtcblk01", "GTHREF01":
			return nil, 0, stateDomainChangeBinaryHeader{}, unsupportedLegacyHistorySegmentError(fmt.Sprintf("container magic %q in %q", string(magic[:]), ref.Path))
		default:
			return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: invalid state-domain-change segment magic %q in %q", string(magic[:]), ref.Path)
		}
	}
	kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, file, stat, compressedCacheLimit)
	if err != nil {
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}
	header := kc.BinaryHeader()
	logicalSize := kc.LogicalSize()
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		_ = kc.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary segment %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	result := &stateDomainChangeHistoryReader{
		historySegmentReader: kc, ctx: ctx, header: header, logicalSize: logicalSize, ref: ref, dir: dir,
	}
	return result, logicalSize, header, nil
}

func openStateDomainChangeBinarySegmentReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir, ref, cbCacheBlocks)
}

func openStateDomainChangeBinarySegmentSequentialReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir, ref, 1)
}

func openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(nil, dir, ref, compressedCacheLimit)
}

func openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx context.Context, dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	reader, logicalSize, header, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, compressedCacheLimit)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if _, _, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, ref, header); err != nil {
		_ = reader.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	return reader, header, logicalSize, nil
}

func openStateDomainChangeBinaryAccessorReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinaryAccessorReaderContext(nil, dir, ref)
}

func openStateDomainChangeBinaryAccessorReaderContext(ctx context.Context, dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinaryAccessorReaderWithCacheLimitContext(ctx, dir, ref, cbCacheBlocks)
}

func openStateDomainChangeBinaryAccessorReaderWithCacheLimitContext(ctx context.Context, dir string, ref SegmentRef, cacheBlocks int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentAccessor {
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	file, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	return openStateDomainChangeBinaryAccessorFromFileContext(ctx, ref, file, stat, cacheBlocks)
}

func openStateDomainChangeBinaryAccessorFromFileContext(ctx context.Context, ref SegmentRef, file *os.File, stat os.FileInfo, _ int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	logicalSize := uint64(stat.Size())
	physicalFile := newHistoryAccessorPages(ctx, file, logicalSize)
	var magic [8]byte
	if _, err := (contextReaderAt{ctx: ctx, r: physicalFile}).ReadAt(magic[:], 0); err != nil {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if string(magic[:]) == "gtcblk01" {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, unsupportedLegacyHistorySegmentError(fmt.Sprintf("compressed accessor %q", ref.Path))
	}
	header, err := readStateDomainChangeBinaryHeaderAt(contextReaderAt{ctx: ctx, r: physicalFile}, stateDomainChangeBinaryAccessorMagic)
	if err != nil {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if _, err := decodeStateDomainChangeBinaryAccessorV13Header(physicalFile, logicalSize); err != nil {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v13 layout: %w", ref.Path, err)
	}
	return physicalFile, header, logicalSize, nil
}

func hydrateStateDomainChangeBinaryRecordV5FromRange(row *rawdb.StateTxRange, recordIndex uint64, change *rawdb.StateDomainChange) error {
	if change == nil {
		return errors.New("snapshots: nil state-domain-change record")
	}
	if row == nil {
		return errors.New("snapshots: nil state-domain-change tx range")
	}
	change.BlockNum = row.BlockNum
	change.BlockHash = row.BlockHash
	var err error
	change.Seq, err = stateDomainChangeBinaryV5Sequence(row, change.TxNum, recordIndex)
	return err
}

func stateDomainChangeBinaryV5Sequence(row *rawdb.StateTxRange, txNum, recordIndex uint64) (uint64, error) {
	if row == nil || txNum < row.BeginTxNum || txNum > row.EndTxNum {
		return 0, fmt.Errorf("snapshots: state-domain-change tx %d is outside its block range", txNum)
	}
	txOrdinal := txNum - row.BeginTxNum
	if txOrdinal > math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: state-domain-change tx ordinal %d exceeds uint32", txOrdinal)
	}
	if recordIndex >= math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: state-domain-change record index %d exceeds sequence capacity", recordIndex)
	}
	return txOrdinal<<32 | (recordIndex + 1), nil
}

func stateDomainChangeBinaryIndexPath(segmentPath string) string {
	ext := filepath.Ext(segmentPath)
	if ext == "" {
		return segmentPath + ".idx"
	}
	return segmentPath[:len(segmentPath)-len(ext)] + ".idx"
}

func stateDomainChangeBinaryAccessorPath(segmentPath string) string {
	ext := filepath.Ext(segmentPath)
	if ext == "" {
		return segmentPath + ".kv"
	}
	return segmentPath[:len(segmentPath)-len(ext)] + ".kv"
}

func stateDomainChangeBinaryAccessorKey(change *rawdb.StateDomainChange) []byte {
	return stateDomainChangeBinaryAccessorLookupKey(change.FlatDomain, change.Owner, change.Generation, change.Domain, change.Key)
}

func stateDomainChangeBinaryAccessorLookupPrefix(owner common.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) []byte {
	return stateDomainChangeBinaryAccessorLookupKey(rawdb.StateFlatDomainKVLatest, owner, generation, domain, prefix)
}

func stateDomainChangeBinaryAccessorDomainsPrefix(owner common.Address, generation uint64, domains []kvdomains.KVDomain) []byte {
	if len(domains) == 1 {
		return stateDomainChangeBinaryAccessorLookupPrefix(owner, generation, domains[0], nil)
	}
	id := owner.AccountID()
	out := make([]byte, 0, 1+len(id)+8+1)
	out = append(out, byte(rawdb.StateFlatDomainKVLatest))
	out = append(out, id[:]...)
	var genBuf [8]byte
	binary.BigEndian.PutUint64(genBuf[:], generation)
	out = append(out, genBuf[:]...)
	if len(domains) > 1 {
		hi := byte(domains[0] >> 8)
		sameHi := true
		for _, d := range domains[1:] {
			if byte(d>>8) != hi {
				sameHi = false
				break
			}
		}
		if sameHi {
			out = append(out, hi)
		}
	}
	return out
}

func stateDomainChangeBinaryAccessorLookupKey(flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, key []byte) []byte {
	return appendStateDomainChangeBinaryAccessorLookupKey(nil, flatDomain, owner, generation, domain, key)
}

func appendStateDomainChangeBinaryAccessorLookupKey(out []byte, flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, key []byte) []byte {
	id := owner.AccountID()
	required := 1 + len(id)
	if flatDomain == rawdb.StateFlatDomainKVLatest {
		required += 8 + 2 + len(key)
	}
	if cap(out) < required {
		out = make([]byte, 0, required)
	} else {
		out = out[:0]
	}
	out = append(out, byte(flatDomain))
	out = append(out, id[:]...)
	if flatDomain == rawdb.StateFlatDomainKVLatest {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], generation)
		out = append(out, buf[:]...)
		var domainBuf [2]byte
		binary.BigEndian.PutUint16(domainBuf[:], uint16(domain))
		out = append(out, domainBuf[:]...)
		out = append(out, key...)
	}
	return out
}

func normalizeStateDomainChangesForBinary(changes []*rawdb.StateDomainChange) []*rawdb.StateDomainChange {
	out := make([]*rawdb.StateDomainChange, 0, len(changes))
	for _, change := range changes {
		if change != nil {
			out = append(out, cloneStateDomainChangeForSegment(change))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return compareStateDomainChangeForBinary(out[i], out[j]) < 0
	})
	return out
}

func normalizeStateTxRangesForBinary(fromTxNum, toTxNum uint64, changes []*rawdb.StateDomainChange, txRanges []*rawdb.StateTxRange) ([]*rawdb.StateTxRange, error) {
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	byBlock := make(map[uint64]*rawdb.StateTxRange)
	for _, row := range txRanges {
		if row == nil || row.EndTxNum < fromTxNum || row.BeginTxNum > toTxNum {
			continue
		}
		if err := mergeBinaryStateTxRange(byBlock, cloneStateTxRangeForSegment(row)); err != nil {
			return nil, err
		}
	}
	for _, change := range changes {
		if change == nil {
			continue
		}
		if change.TxNum < fromTxNum || change.TxNum > toTxNum {
			return nil, fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, fromTxNum, toTxNum)
		}
		if err := mergeBinaryStateTxRange(byBlock, &rawdb.StateTxRange{
			BlockNum:   change.BlockNum,
			BlockHash:  change.BlockHash,
			BeginTxNum: change.TxNum,
			EndTxNum:   change.TxNum,
		}); err != nil {
			return nil, err
		}
	}
	out := make([]*rawdb.StateTxRange, 0, len(byBlock))
	for _, row := range byBlock {
		out = append(out, cloneStateTxRangeForSegment(row))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].BlockNum < out[j].BlockNum })
	for i := 1; i < len(out); i++ {
		if out[i].BeginTxNum <= out[i-1].EndTxNum {
			return nil, fmt.Errorf("snapshots: overlapping tx ranges at block %d", out[i].BlockNum)
		}
	}
	return out, nil
}

func mergeBinaryStateTxRange(byBlock map[uint64]*rawdb.StateTxRange, row *rawdb.StateTxRange) error {
	if row == nil {
		return nil
	}
	if row.EndTxNum < row.BeginTxNum {
		return fmt.Errorf("snapshots: state tx range for block %d is inverted", row.BlockNum)
	}
	if existing := byBlock[row.BlockNum]; existing != nil {
		if existing.BlockHash != row.BlockHash {
			return fmt.Errorf("snapshots: state-domain history has multiple hashes for block %d", row.BlockNum)
		}
		if row.BeginTxNum < existing.BeginTxNum {
			existing.BeginTxNum = row.BeginTxNum
		}
		if row.EndTxNum > existing.EndTxNum {
			existing.EndTxNum = row.EndTxNum
		}
		return nil
	}
	byBlock[row.BlockNum] = row
	return nil
}

func validateStateDomainChangeBinaryRecords(fromTxNum, toTxNum uint64, changes []*rawdb.StateDomainChange) error {
	for i, change := range changes {
		if change == nil {
			return fmt.Errorf("snapshots: nil state-domain-change binary record %d", i)
		}
		if change.TxNum < fromTxNum || change.TxNum > toTxNum {
			return fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, fromTxNum, toTxNum)
		}
		if i > 0 && compareStateDomainChangeForBinary(changes[i-1], change) > 0 {
			return errors.New("snapshots: state-domain-change binary records are not sorted")
		}
	}
	return nil
}

func compareStateDomainChangeForBinary(a, b *rawdb.StateDomainChange) int {
	if a.TxNum != b.TxNum {
		return compareUint64(a.TxNum, b.TxNum)
	}
	if a.Seq != b.Seq {
		return compareUint64(a.Seq, b.Seq)
	}
	if a.BlockNum != b.BlockNum {
		return compareUint64(a.BlockNum, b.BlockNum)
	}
	if cmp := bytes.Compare(a.BlockHash[:], b.BlockHash[:]); cmp != 0 {
		return cmp
	}
	if a.FlatDomain != b.FlatDomain {
		return compareUint8(uint8(a.FlatDomain), uint8(b.FlatDomain))
	}
	if cmp := bytes.Compare(a.Owner[:], b.Owner[:]); cmp != 0 {
		return cmp
	}
	if a.Generation != b.Generation {
		return compareUint64(a.Generation, b.Generation)
	}
	if a.Domain != b.Domain {
		return compareUint16(uint16(a.Domain), uint16(b.Domain))
	}
	if cmp := bytes.Compare(a.Key, b.Key); cmp != 0 {
		return cmp
	}
	if a.PrevExists != b.PrevExists {
		return compareBool(a.PrevExists, b.PrevExists)
	}
	if cmp := bytes.Compare(a.Prev, b.Prev); cmp != 0 {
		return cmp
	}
	if a.NextExists != b.NextExists {
		return compareBool(a.NextExists, b.NextExists)
	}
	return bytes.Compare(a.Next, b.Next)
}

func compareUint64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func compareUint16(a, b uint16) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func compareUint8(a, b uint8) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	default:
		return 0
	}
}

func compareBool(a, b bool) int {
	switch {
	case !a && b:
		return -1
	case a && !b:
		return 1
	default:
		return 0
	}
}

func writeLengthPrefixedBytes(buf *bytes.Buffer, data []byte) error {
	if uint64(len(data)) > math.MaxUint32 {
		return fmt.Errorf("snapshots: byte field is too large: %d bytes", len(data))
	}
	writeUint32(buf, uint32(len(data)))
	buf.Write(data)
	return nil
}

func readLengthPrefixedBytes(r *bytes.Reader) ([]byte, error) {
	length, err := readUint32(r)
	if err != nil {
		return nil, err
	}
	if uint64(r.Len()) < uint64(length) {
		return nil, io.ErrUnexpectedEOF
	}
	if length == 0 {
		return nil, nil
	}
	out := make([]byte, length)
	if _, err := io.ReadFull(r, out); err != nil {
		return nil, err
	}
	return out, nil
}

func writeBool(buf *bytes.Buffer, value bool) {
	if value {
		buf.WriteByte(1)
		return
	}
	buf.WriteByte(0)
}

func readBool(r *bytes.Reader) (bool, error) {
	raw, err := r.ReadByte()
	if err != nil {
		return false, err
	}
	switch raw {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, fmt.Errorf("snapshots: invalid boolean byte %d", raw)
	}
}

func writeUint16(buf *bytes.Buffer, value uint16) {
	var tmp [2]byte
	binary.BigEndian.PutUint16(tmp[:], value)
	buf.Write(tmp[:])
}

func readUint16(r *bytes.Reader) (uint16, error) {
	var tmp [2]byte
	if _, err := io.ReadFull(r, tmp[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(tmp[:]), nil
}

func writeUint32(buf *bytes.Buffer, value uint32) {
	var tmp [4]byte
	binary.BigEndian.PutUint32(tmp[:], value)
	buf.Write(tmp[:])
}

func readUint32(r *bytes.Reader) (uint32, error) {
	var tmp [4]byte
	if _, err := io.ReadFull(r, tmp[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(tmp[:]), nil
}

func writeUint64(buf *bytes.Buffer, value uint64) {
	var tmp [8]byte
	binary.BigEndian.PutUint64(tmp[:], value)
	buf.Write(tmp[:])
}

func readUint64(r *bytes.Reader) (uint64, error) {
	var tmp [8]byte
	if _, err := io.ReadFull(r, tmp[:]); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(tmp[:]), nil
}
