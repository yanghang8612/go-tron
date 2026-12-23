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
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/maintenance"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	stateDomainChangeBinaryVersionV1 = uint32(1)
	stateDomainChangeBinaryVersionV2 = uint32(2)
	stateDomainChangeBinaryVersionV3 = uint32(3)
	stateDomainChangeBinaryVersionV4 = uint32(4)
	stateDomainChangeBinaryVersionV5 = uint32(5)
	stateDomainChangeBinaryVersionV6 = uint32(6)
	stateDomainChangeBinaryVersionV7 = uint32(7)

	// Segment v5 follows Erigon's history/value split: immutable history rows
	// contain the transaction ordinal, logical key and previous value only.
	// Block identity is stored once in the StateTxRange table, record order is
	// carried by the index/accessor record ordinal, and the current value remains
	// in the flat latest domain. Index v2 is an independent file format. Fresh
	// builds use accessor v5; older accessor versions remain readable.
	stateDomainChangeBinarySegmentVersion = stateDomainChangeBinaryVersionV5
	// The streaming builder first emits this fixed-width staging layout. The
	// published companion is rewritten to the framed V7 layout before publish.
	stateDomainChangeBinaryIndexVersion        = stateDomainChangeBinaryVersionV2
	stateDomainChangeBinaryIndexCurrentVersion = uint32(8)

	stateDomainChangeBinaryHeaderSize     = 8 + 4 + 8 + 8 + 8
	stateDomainChangeBinaryIndexEntrySize = 8 + 8 + 8 + 8
	stateDomainChangeBinaryAccessorInts   = 8 + 8 + 8 + 8
	stateDomainChangeBinaryTxRangeSize    = 8 + common.HashLength + 8 + 8
)

var (
	stateDomainChangeBinarySegmentMagic  = [8]byte{'g', 't', 's', 'd', 'c', 's', 'e', 'g'}
	stateDomainChangeBinaryIndexMagic    = [8]byte{'g', 't', 's', 'd', 'c', 'i', 'd', 'x'}
	stateDomainChangeBinaryAccessorMagic = [8]byte{'g', 't', 's', 'd', 'c', 'k', 'v', '1'}
	stateDomainChangeBinaryZeroes        [32 * 1024]byte
)

type stateDomainChangeBinaryHeader struct {
	version   uint32
	fromTxNum uint64
	toTxNum   uint64
	count     uint64
}

type stateDomainChangeBinaryTxOffset struct {
	txNum       uint64
	offset      uint64
	recordIndex uint64
	count       uint64
}

type stateDomainChangeBinaryAccessorEntry struct {
	key         []byte
	txNum       uint64
	seq         uint64
	offset      uint64
	recordIndex uint64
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

// encodeStateDomainChangeRecordV5 emits the previous-value-only cold record.
// BlockNum, BlockHash and Seq are reconstructed from segment metadata and the
// immutable record ordinal by readStateDomainChangeBinaryRecordAtBoundedIndex.
func encodeStateDomainChangeRecordV5(change *rawdb.StateDomainChange) ([]byte, error) {
	size, err := stateDomainChangeRecordV5Size(change)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, size)
	putStateDomainChangeRecordV5(payload, change)
	return payload, nil
}

func stateDomainChangeRecordV5Size(change *rawdb.StateDomainChange) (int, error) {
	if change == nil {
		return 0, errors.New("snapshots: nil state-domain-change record")
	}
	if uint64(len(change.Key)) > math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: byte field is too large: %d bytes", len(change.Key))
	}
	if uint64(len(change.Prev)) > math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: byte field is too large: %d bytes", len(change.Prev))
	}
	const scalarBytes = 8 + 1 + 8 + 2 + 4 + 1 + 4
	size := uint64(scalarBytes+len(change.Owner)) + uint64(len(change.Key)) + uint64(len(change.Prev))
	if size > math.MaxUint32 || size > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("snapshots: state-domain-change record is too large: %d bytes", size)
	}
	return int(size), nil
}

// putStateDomainChangeRecordV5 writes the fixed v5 layout into an exactly-sized
// destination. Callers that stream many records can retain and grow one frame
// buffer instead of allocating a payload and then copying it into a frame.
func putStateDomainChangeRecordV5(dst []byte, change *rawdb.StateDomainChange) {
	offset := 0
	binary.BigEndian.PutUint64(dst[offset:offset+8], change.TxNum)
	offset += 8
	dst[offset] = byte(change.FlatDomain)
	offset++
	copy(dst[offset:offset+len(change.Owner)], change.Owner[:])
	offset += len(change.Owner)
	binary.BigEndian.PutUint64(dst[offset:offset+8], change.Generation)
	offset += 8
	binary.BigEndian.PutUint16(dst[offset:offset+2], uint16(change.Domain))
	offset += 2
	binary.BigEndian.PutUint32(dst[offset:offset+4], uint32(len(change.Key)))
	offset += 4
	copy(dst[offset:offset+len(change.Key)], change.Key)
	offset += len(change.Key)
	dst[offset] = 0
	if change.PrevExists {
		dst[offset] = 1
	}
	offset++
	binary.BigEndian.PutUint32(dst[offset:offset+4], uint32(len(change.Prev)))
	offset += 4
	copy(dst[offset:], change.Prev)
}

func decodeStateDomainChangeRecordV5(data []byte) (*rawdb.StateDomainChange, error) {
	change := new(rawdb.StateDomainChange)
	if err := decodeStateDomainChangeRecordV5Into(change, data); err != nil {
		return nil, err
	}
	return change, nil
}

func decodeStateDomainChangeRecordV5Into(change *rawdb.StateDomainChange, data []byte) error {
	if change == nil {
		return errors.New("snapshots: nil state-domain-change v5 decode destination")
	}
	*change = rawdb.StateDomainChange{}
	// Callers retain data for the lifetime of the decoded change, so Key and Prev
	// can safely view that immutable payload.
	// Parsing the compact v5 layout directly removes a bytes.Reader plus two
	// field copies per record from sequential cold build/merge scans.
	const scalarBytes = 8 + 1 + 8 + 2
	minimum := scalarBytes + len(change.Owner) + 4 + 1 + 4
	if len(data) < minimum {
		return io.ErrUnexpectedEOF
	}
	offset := 0
	change.TxNum = binary.BigEndian.Uint64(data[offset : offset+8])
	offset += 8
	change.FlatDomain = rawdb.StateFlatDomain(data[offset])
	offset++
	copy(change.Owner[:], data[offset:offset+len(change.Owner)])
	offset += len(change.Owner)
	change.Generation = binary.BigEndian.Uint64(data[offset : offset+8])
	offset += 8
	change.Domain = kvdomains.KVDomain(binary.BigEndian.Uint16(data[offset : offset+2]))
	offset += 2

	keyLen := uint64(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if keyLen > uint64(len(data)-offset) {
		return io.ErrUnexpectedEOF
	}
	if keyLen > 0 {
		change.Key = data[offset : offset+int(keyLen)]
	}
	offset += int(keyLen)
	if offset >= len(data) {
		return io.ErrUnexpectedEOF
	}
	switch data[offset] {
	case 0:
		change.PrevExists = false
	case 1:
		change.PrevExists = true
	default:
		return fmt.Errorf("snapshots: invalid boolean byte %d", data[offset])
	}
	offset++
	if len(data)-offset < 4 {
		return io.ErrUnexpectedEOF
	}
	prevLen := uint64(binary.BigEndian.Uint32(data[offset : offset+4]))
	offset += 4
	if prevLen > uint64(len(data)-offset) {
		return io.ErrUnexpectedEOF
	}
	if prevLen > 0 {
		change.Prev = data[offset : offset+int(prevLen)]
	}
	offset += int(prevLen)
	if offset != len(data) {
		return fmt.Errorf("snapshots: state-domain-change v5 record has %d trailing bytes", len(data)-offset)
	}
	return nil
}

func writeStateDomainChangeBinaryFiles(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, SegmentRef, error) {
	segRef, idxRef, _, err := writeStateDomainChangeBinaryFilesWithAccessor(dir, ref, changes, txRanges...)
	return segRef, idxRef, err
}

func writeStateDomainChangeBinaryFilesWithAccessor(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, SegmentRef, SegmentRef, error) {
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

	normalized := normalizeStateDomainChangesForBinary(changes)
	normalizedTxRanges, err := normalizeStateTxRangesForBinary(ref.FromTxNum, ref.ToTxNum, normalized, firstStateTxRangeSet(txRanges))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	segmentData, index, accessor, err := encodeStateDomainChangeBinarySegment(ref.FromTxNum, ref.ToTxNum, normalized, normalizedTxRanges)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	indexData, err := encodeStateDomainChangeBinaryIndex(ref.FromTxNum, ref.ToTxNum, index)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	accessorData, err := encodeStateDomainChangeBinaryAccessor(ref.FromTxNum, ref.ToTxNum, accessor)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	segRef := ref
	setStateDomainChangeBinaryRefMetadata(&segRef, segmentData)
	segRef.Path = contentAddressedSnapshotPath(segRef.Path, segRef.Checksum)
	if err := validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	idxRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentInverted,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryIndexPath(segRef.Path),
	}
	if err := validateSegment(idxRef, idxRef.FromTxNum, idxRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	setStateDomainChangeBinaryRefMetadata(&idxRef, indexData)
	accessorRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	setStateDomainChangeBinaryRefMetadata(&accessorRef, accessorData)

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
	if err := writeStateDomainChangeBinaryFileInDir(dir, segRef.Path, segmentData, localPending); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := writeStateDomainChangeBinaryFileInDir(dir, idxRef.Path, indexData, localPending); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := writeStateDomainChangeBinaryFileInDir(dir, accessorRef.Path, accessorData, localPending); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	succeeded = true
	return segRef, idxRef, accessorRef, nil
}

// CompressHistorySegments gates whether new cold history payload segments are
// block-compressed. v3/v4 accessors deliberately remain raw: their fixed-width
// exact table is a random-read index, so zstd would trade away its point-lookup
// latency and allocation benefit. Legacy v1/v2 compressed accessors remain
// readable through the same magic-dispatch path.
var CompressHistorySegments = true

// writeHistorySegmentFiles is the cold-build emission entry point; it chooses the
// compressed or legacy writer per CompressHistorySegments.
func writeHistorySegmentFiles(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, SegmentRef, SegmentRef, error) {
	if CompressHistorySegments {
		return writeStateDomainChangeBinaryCompressedSegmentFiles(dir, ref, changes, txRanges...)
	}
	return writeStateDomainChangeBinaryFilesWithAccessor(dir, ref, changes, txRanges...)
}

// historyCompressChunkSize is the aligned body chunk size in a cold history
// .seg. V1/V2 split the first chunk into a 128-byte header and its remainder.
// Production V7 sampling found that 128 KiB materially
// reduces the dominant history payload beyond 64 KiB while keeping a point read
// bounded to one small page. Record frames span chunks freely and the physical
// table records every span, so readers never infer this value from the version.
const historyCompressChunkSize = 128 << 10

// writeStateDomainChangeBinaryCompressedSegmentFiles writes a cold history
// segment whose .seg payload is block-compressed (magic gtcblk01). Its .idx and
// v3/v4 .kv accessors retain uncompressed record offsets, which the codec's ReadAt
// resolves. A reader opened via openHistorySegmentForRead serves either segment
// format transparently.
func writeStateDomainChangeBinaryCompressedSegmentFiles(dir string, ref SegmentRef, changes []*rawdb.StateDomainChange, txRanges ...[]*rawdb.StateTxRange) (SegmentRef, SegmentRef, SegmentRef, error) {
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

	normalized := normalizeStateDomainChangesForBinary(changes)
	normalizedTxRanges, err := normalizeStateTxRangesForBinary(ref.FromTxNum, ref.ToTxNum, normalized, firstStateTxRangeSet(txRanges))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	segmentData, index, accessor, err := encodeStateDomainChangeBinarySegment(ref.FromTxNum, ref.ToTxNum, normalized, normalizedTxRanges)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	indexData, err := encodeStateDomainChangeBinaryIndex(ref.FromTxNum, ref.ToTxNum, index)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	accessorData, err := encodeStateDomainChangeBinaryAccessor(ref.FromTxNum, ref.ToTxNum, accessor)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	// Compress the seg payload to an exclusively owned temporary file in a
	// unique sibling directory, then content-address by the compressed file's
	// checksum so concurrent writers for the same range never clobber scratch files.
	segRef := ref
	baseAbs := filepath.Join(dir, ref.Path)
	if err := os.MkdirAll(filepath.Dir(baseAbs), 0o755); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	tmpDir, err := os.MkdirTemp(filepath.Dir(baseAbs), ".history-cbtmp-*")
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	defer os.RemoveAll(tmpDir)
	tmpAbs := filepath.Join(tmpDir, filepath.Base(baseAbs)+".cbtmp")
	if err := compressHistoryBlobToFile(tmpAbs, segmentData); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	size, checksum, srcFP, srcFPStable, err := hashImmutableSnapshotFileWithFingerprint(tmpAbs)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	var srcAuth *verifiedSnapshotFileFingerprint
	if srcFPStable {
		srcAuth = &srcFP
	}
	segRef.Size = size
	segRef.Checksum = checksum
	segRef.Path = contentAddressedSnapshotPath(ref.Path, checksum)
	if err := validateSegment(segRef, segRef.FromTxNum, segRef.ToTxNum); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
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
	if _, err := installImmutableSnapshotFileWithAuth(dir, segRef.Path, tmpAbs, segRef.Size, segRef.Checksum, localPending, "", srcAuth); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}

	idxRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentInverted,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryIndexPath(segRef.Path),
	}
	setStateDomainChangeBinaryRefMetadata(&idxRef, indexData)
	accessorRef := SegmentRef{
		Dataset:          SegmentDatasetStateDomainChange,
		Kind:             SegmentAccessor,
		FromTxNum:        ref.FromTxNum,
		ToTxNum:          ref.ToTxNum,
		AggregationSteps: ref.AggregationSteps,
		Path:             stateDomainChangeBinaryAccessorPath(segRef.Path),
	}

	// .idx and the v3/v4 exact/group accessor stay uncompressed. The accessor is a
	// random-read index rather than bulk payload; raw fixed-width hash probes
	// avoid repeated zstd block expansion during archive point lookups.
	if err := writeStateDomainChangeBinaryFileInDir(dir, idxRef.Path, indexData, localPending); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := writeStateDomainChangeBinaryFileInDir(dir, accessorRef.Path, accessorData, localPending); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	accessorAbs := filepath.Join(dir, accessorRef.Path)
	accSize, accChecksum, err := stateDomainChangeBinaryFileMetadata(accessorAbs)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	accessorRef.Size = accSize
	accessorRef.Checksum = accChecksum

	// Self-validate: walk the just-written compressed segment back through the
	// production ReadAt path before returning. Snap-mode hot-history pruning
	// deletes hot rows on manifest coverage ALONE (no decode-walk), so an
	// unreadable compressed segment reaching the manifest would let pruning
	// delete hot rows whose only cold copy can't be read back — data loss. This
	// catches any writer/codec edge case at build time (bounded memory: ReadAt
	// decompresses one block at a time), so a bad segment never gets published.
	if err := validateHistorySegmentReadable(dir, segRef); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: compressed history segment self-check failed: %w", err)
	}
	succeeded = true
	return segRef, idxRef, accessorRef, nil
}

func compressHistoryBlobToFile(path string, data []byte) error {
	w, err := newHistoryCompressedStream(context.Background(), filepath.Dir(path), historyCompressChunkSize, 1)
	if err != nil {
		return err
	}
	defer w.Abort()
	if _, err := w.Write(data); err != nil {
		return err
	}
	return w.Finish(path)
}

// validateHistorySegmentReadable walks every record of a written history
// segment through the production ReadAt decode path (block-by-block for a
// compressed file, bounded memory), confirming the segment is fully readable
// and its record frames chain to exactly the logical end.
func validateHistorySegmentReadable(dir string, segRef SegmentRef) error {
	reader, logicalSize, header, err := openHistorySegmentForSequentialRead(dir, segRef)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header.version == stateDomainChangeBinaryVersionV7 {
		return checkHistoryKeyClusteredSegment(context.Background(), reader, segRef)
	}
	offset, err := validateStateDomainChangeBinaryTxRangeTableAt(reader, logicalSize, segRef, header)
	if err != nil {
		return err
	}
	for i := uint64(0); i < header.count; i++ {
		_, next, err := readStateDomainChangeBinaryRecordAtBoundedIndex(reader, offset, logicalSize, i)
		if err != nil {
			return fmt.Errorf("record %d: %w", i, err)
		}
		offset = next
	}
	if offset != logicalSize {
		return fmt.Errorf("record frames end at %d, want logical size %d", offset, logicalSize)
	}
	return nil
}

// validateTrustedBuiltHistorySegment reopens a segment emitted by the current
// build transaction without replaying invariants already enforced by its tx-
// range and record writers. The compressed opener validates the complete block
// table and physical coverage; this layer binds it to the exact logical end and
// row counts observed while writing, then decodes representative first/middle/
// last payload blocks. External/imported files continue through the exhaustive
// validateHistorySegmentReadable and manifest companion checks.
func validateTrustedBuiltHistorySegment(dir string, segRef SegmentRef, expectedLogicalEnd, expectedRecords, expectedTxRanges uint64) error {
	reader, logicalSize, header, err := openHistorySegmentForSequentialRead(dir, segRef)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header.version == stateDomainChangeBinaryVersionV7 {
		return validateTrustedBuiltHistoryKeyClusteredSegment(context.Background(), reader, segRef, expectedLogicalEnd, expectedRecords, expectedTxRanges)
	}
	if header.version != stateDomainChangeBinaryVersionV5 && header.version != stateDomainChangeBinaryVersionV6 {
		return fmt.Errorf("snapshots: trusted history version %d is not a current cold format", header.version)
	}
	if header.count != expectedRecords {
		return fmt.Errorf("snapshots: trusted history record count %d, want %d", header.count, expectedRecords)
	}
	if logicalSize != expectedLogicalEnd {
		return fmt.Errorf("snapshots: trusted history logical size %d, want writer end %d", logicalSize, expectedLogicalEnd)
	}
	txRangeCount, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, segRef, header)
	if err != nil {
		return err
	}
	if txRangeCount != expectedTxRanges {
		return fmt.Errorf("snapshots: trusted history tx-range count %d, want %d", txRangeCount, expectedTxRanges)
	}
	if header.count > (math.MaxUint64-payloadOffset)/4 {
		return fmt.Errorf("snapshots: trusted history record count %d overflows logical size", header.count)
	}
	if minEnd := payloadOffset + header.count*4; minEnd > logicalSize {
		return fmt.Errorf("snapshots: trusted history minimum record end %d exceeds logical size %d", minEnd, logicalSize)
	}
	if logicalSize > math.MaxInt64 {
		return fmt.Errorf("snapshots: trusted history logical size %d exceeds int64", logicalSize)
	}

	positions := []uint64{logicalSize / 2}
	if header.count != 0 {
		positions = append(positions, payloadOffset)
	}
	if logicalSize != 0 {
		positions = append(positions, logicalSize-1)
	}
	seen := make(map[uint64]struct{}, len(positions))
	var one [1]byte
	for _, pos := range positions {
		if pos >= logicalSize {
			continue
		}
		if _, ok := seen[pos]; ok {
			continue
		}
		seen[pos] = struct{}{}
		if _, err := reader.ReadAt(one[:], int64(pos)); err != nil {
			return fmt.Errorf("snapshots: trusted history sample at %d: %w", pos, err)
		}
	}
	return nil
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
	if selection.outputMode == historyCompactionOutputReference && !hasKeyClusteredCompactionSource(sources) {
		for _, source := range sources {
			file, err := os.Open(filepath.Join(dir, source.history.Path))
			if err != nil {
				return nil, err
			}
			var magic [8]byte
			_, readErr := file.ReadAt(magic[:], 0)
			err = errors.Join(readErr, file.Close(), contextError(ctx))
			if err != nil {
				return nil, err
			}
			if string(magic[:]) == historyReferenceMagic {
				return compactStateDomainChangeReferenceHistoryRunContext(ctx, dir, cfg, selection, sources, progress)
			}
		}
	}
	segRef, idxRef, accessorRef, err := writeCompactedStateDomainChangeBinaryFiles(ctx, dir, cfg, selection, sources, progress)
	if err != nil {
		return nil, err
	}
	if idxRef.Path == "" {
		return []SegmentRef{segRef, accessorRef}, nil
	}
	return []SegmentRef{segRef, accessorRef, idxRef}, nil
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
	// History is the only canonical merge input, so protect it with a complete
	// physical checksum. The index is not read by the merge and only needs the
	// range header gate below. For V6..V12 key-oriented accessors with a
	// manifest checksum, authenticate the .kv via physical SHA-256 + header/
	// range/count validation + dictionary-commitment pairing instead of walking
	// every posting/offset/txRun (which compaction never reads and rebuilds).
	// V1..V5 accessors and checksum-less fixtures retain full layout validation.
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
	fastKeyAccessor := isStateDomainChangeKeyAccessor(accessorHeader.version) && strings.TrimSpace(accessorRef.Checksum) != ""
	if fastKeyAccessor {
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

	if indexRef.Path != "" {
		index, indexHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, indexRef)
		if err != nil {
			return source, err
		}
		if err := index.Close(); err != nil {
			return source, err
		}
		if indexHeader.fromTxNum != segmentHeader.fromTxNum || indexHeader.toTxNum != segmentHeader.toTxNum {
			return source, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want segment range [%d,%d]",
				indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
		}
	} else {
		if !accessorRef.SelfIndexed || !isHistorySelfIndexedFormat(segmentHeader.version, accessorHeader.version) {
			return source, fmt.Errorf("snapshots: state-domain-change history %q missing required index companion for history v%d / accessor v%d", historyRef.Path, segmentHeader.version, accessorHeader.version)
		}
	}
	if accessorHeader.fromTxNum != segmentHeader.fromTxNum || accessorHeader.toTxNum != segmentHeader.toTxNum {
		return source, fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want segment range [%d,%d]",
			accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
	}
	if accessorHeader.count != segmentHeader.count {
		return source, fmt.Errorf("snapshots: state-domain-change binary accessor %q count %d, want segment count %d",
			accessorRef.Path, accessorHeader.count, segmentHeader.count)
	}
	if fastKeyAccessor {
		if err := verifyStateDomainChangeBinaryV6DictionaryPair(contextReaderAt{ctx: ctx, r: segment}, contextReaderAt{ctx: ctx, r: accessor}, accessorSize); err != nil {
			return source, err
		}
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

// stateDomainChangeHistoryTemp writes a history payload either directly to a
// raw temp (the compatibility gate) or into the seekable streaming compressor.
// Both variants expose WriteAt because the record and tx-range counts live in
// the retained fixed header. Finalize publishes only a fully synced, checksummed
// artifact, preserving the previous failure-atomic rename boundary.
type stateDomainChangeHistoryTemp struct {
	dir        string
	tmpName    string
	raw        *os.File
	compressed historyCompressedStream
	finalized  bool
}

func createStateDomainChangeHistoryTemp(dir, relPath string, compress bool) (*stateDomainChangeHistoryTemp, error) {
	return createStateDomainChangeHistoryTempContext(context.Background(), dir, relPath, compress)
}

func createStateDomainChangeHistoryTempContext(ctx context.Context, dir, relPath string, compress bool) (*stateDomainChangeHistoryTemp, error) {
	return createStateDomainChangeHistoryTempFormat(ctx, dir, relPath, compress, os.Getenv("GTRON_HISTORY_COMPRESSION_FORMAT"))
}

func createStateDomainChangeHistoryTempFormat(ctx context.Context, dir, relPath string, compress bool, format string) (*stateDomainChangeHistoryTemp, error) {
	return createStateDomainChangeHistoryTempFormatWorkers(ctx, dir, relPath, compress, format, 0)
}

func createStateDomainChangeHistoryTempForCompaction(ctx context.Context, dir, relPath string, compress bool, format string, compressionWorkers int) (*stateDomainChangeHistoryTemp, error) {
	if compressionWorkers < 0 || compressionWorkers > maxIdleHistoryCompressionWorkers {
		return nil, fmt.Errorf("snapshots: unsupported compaction compression worker count %d", compressionWorkers)
	}
	if compressionWorkers == 0 || compressionWorkers == 1 {
		return createStateDomainChangeHistoryTempFormatWorkers(ctx, dir, relPath, compress, format, compressionWorkers)
	}
	tmp, err := createStateDomainChangeHistoryTempFormat(ctx, dir, relPath, compress, format)
	if err != nil {
		return nil, err
	}
	if cw, ok := tmp.compressed.(*compressedBlockStreamWriter); ok {
		cw.setIdleCompressionWorkers(compressionWorkers)
	}
	return tmp, nil
}

func createStateDomainChangeHistoryTempFormatWorkers(ctx context.Context, dir, relPath string, compress bool, format string, workers int) (*stateDomainChangeHistoryTemp, error) {
	if workers != 0 && workers != 1 {
		return nil, errors.New("snapshots: history compression workers must be 0 or 1")
	}
	if !compress {
		raw, tmpName, err := createStateDomainChangeBinaryTempFile(dir, relPath)
		if err != nil {
			return nil, err
		}
		return &stateDomainChangeHistoryTemp{dir: dir, tmpName: tmpName, raw: raw}, nil
	}
	abs := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return nil, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.cb.tmp")
	if err != nil {
		return nil, err
	}
	tmpName := tmp.Name()
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	if workers == 0 {
		workers = historyCompressionConcurrency(runtime.GOMAXPROCS(0))
	}
	stream, err := newHistoryCompressedStreamFormat(ctx, filepath.Dir(abs), historyCompressChunkSize, workers, format)
	if err != nil {
		_ = os.Remove(tmpName)
		return nil, err
	}
	return &stateDomainChangeHistoryTemp{dir: dir, tmpName: tmpName, compressed: stream}, nil
}

func (w *stateDomainChangeHistoryTemp) Write(p []byte) (int, error) {
	if w == nil {
		return 0, errors.New("snapshots: nil state-domain-change history temp")
	}
	if w.raw != nil {
		return w.raw.Write(p)
	}
	if w.compressed != nil {
		return w.compressed.Write(p)
	}
	return 0, errors.New("snapshots: state-domain-change history temp is closed")
}

func (w *stateDomainChangeHistoryTemp) WriteAt(p []byte, off int64) (int, error) {
	if w == nil {
		return 0, errors.New("snapshots: nil state-domain-change history temp")
	}
	if w.raw != nil {
		return w.raw.WriteAt(p, off)
	}
	if w.compressed != nil {
		return w.compressed.WriteAt(p, off)
	}
	return 0, errors.New("snapshots: state-domain-change history temp is closed")
}

func (w *stateDomainChangeHistoryTemp) Reset() error {
	if w == nil {
		return errors.New("snapshots: nil state-domain-change history temp")
	}
	if w.raw != nil {
		return resetStateDomainChangeHistoryTempFile(w.raw)
	}
	if w.compressed != nil {
		return w.compressed.Reset()
	}
	return errors.New("snapshots: state-domain-change history temp is closed")
}

func (w *stateDomainChangeHistoryTemp) Finalize(ref SegmentRef, contentAddress bool) (SegmentRef, error) {
	return w.FinalizeContext(context.Background(), ref, contentAddress)
}

func (w *stateDomainChangeHistoryTemp) FinalizeContext(ctx context.Context, ref SegmentRef, contentAddress bool) (SegmentRef, error) {
	if err := contextError(ctx); err != nil {
		return SegmentRef{}, err
	}
	if w == nil || w.finalized {
		return SegmentRef{}, errors.New("snapshots: state-domain-change history temp is already finalized")
	}
	if w.raw != nil {
		size, checksum, err := closeAndHashStateDomainChangeBinaryTempContext(ctx, w.raw, w.tmpName)
		if err != nil {
			return SegmentRef{}, err
		}
		w.raw = nil
		result, outcome, err := publishStateDomainChangeBinaryFinalWithOutcome(ctx, w.dir, ref, w.tmpName, size, checksum, contentAddress)
		if outcome.SrcConsumed {
			w.finalized = true
		}
		return result, err
	}
	if w.compressed == nil {
		return SegmentRef{}, errors.New("snapshots: state-domain-change history temp is closed")
	}
	metadata, err := w.compressed.FinishWithMetadataContext(ctx, w.tmpName)
	if err != nil {
		w.compressed = nil
		return SegmentRef{}, err
	}
	w.compressed = nil
	if err := contextError(ctx); err != nil {
		return SegmentRef{}, err
	}
	checksum := "sha256:" + hex.EncodeToString(metadata.checksum[:])
	result, outcome, err := publishStateDomainChangeBinaryFinalWithOutcome(ctx, w.dir, ref, w.tmpName, metadata.size, checksum, contentAddress)
	if outcome.SrcConsumed {
		w.finalized = true
	}
	return result, err
}

func (w *stateDomainChangeHistoryTemp) Close() {
	if w == nil || w.finalized {
		return
	}
	if w.compressed != nil {
		w.compressed.Abort()
		w.compressed = nil
	}
	if w.raw != nil {
		_ = w.raw.Close()
		w.raw = nil
	}
	_ = os.Remove(w.tmpName)
}

// finalizeStateDomainChangeHistoryFile publishes raw index/accessor temps. The
// compressed history payload uses stateDomainChangeHistoryTemp directly so it
// never materializes an uncompressed intermediate file.
func finalizeStateDomainChangeHistoryFile(dir string, ref SegmentRef, tmp *os.File, tmpName string, contentAddress bool) (SegmentRef, error) {
	return finalizeStateDomainChangeHistoryFileContext(context.Background(), dir, ref, tmp, tmpName, contentAddress)
}

func finalizeStateDomainChangeHistoryFileContext(ctx context.Context, dir string, ref SegmentRef, tmp *os.File, tmpName string, contentAddress bool) (SegmentRef, error) {
	size, checksum, err := closeAndHashStateDomainChangeBinaryTempContext(ctx, tmp, tmpName)
	if err != nil {
		return SegmentRef{}, err
	}
	return publishStateDomainChangeBinaryFinalContext(ctx, dir, ref, tmpName, size, checksum, contentAddress)
}

func finalizeStateDomainChangeHistoryFileWithMetadata(dir string, ref SegmentRef, tmp *os.File, tmpName string, metadata snapshotFileMetadata, contentAddress bool) (SegmentRef, error) {
	return finalizeStateDomainChangeHistoryFileWithMetadataContext(context.Background(), dir, ref, tmp, tmpName, metadata, contentAddress)
}

func finalizeStateDomainChangeHistoryFileWithMetadataContext(ctx context.Context, dir string, ref SegmentRef, tmp *os.File, tmpName string, metadata snapshotFileMetadata, contentAddress bool) (SegmentRef, error) {
	if err := syncAndCloseStateDomainChangeBinaryTemp(tmp); err != nil {
		return SegmentRef{}, err
	}
	checksum := "sha256:" + hex.EncodeToString(metadata.checksum[:])
	return publishStateDomainChangeBinaryFinalContext(ctx, dir, ref, tmpName, metadata.size, checksum, contentAddress)
}

// publishStateDomainChangeBinaryFinal atomically installs src into its final
// (optionally content-addressed) path under manifestPublicationMu without ever
// overwriting a protected live, retired, published, or peer-pending file.
func publishStateDomainChangeBinaryFinal(dir string, ref SegmentRef, src string, size uint64, checksum string, contentAddress bool) (SegmentRef, error) {
	return publishStateDomainChangeBinaryFinalContext(context.Background(), dir, ref, src, size, checksum, contentAddress)
}

func publishStateDomainChangeBinaryFinalContext(ctx context.Context, dir string, ref SegmentRef, src string, size uint64, checksum string, contentAddress bool) (SegmentRef, error) {
	result, _, err := publishStateDomainChangeBinaryFinalWithOutcome(ctx, dir, ref, src, size, checksum, contentAddress)
	return result, err
}

func publishStateDomainChangeBinaryFinalWithOutcome(ctx context.Context, dir string, ref SegmentRef, src string, size uint64, checksum string, contentAddress bool) (SegmentRef, immutableInstallOutcome, error) {
	finalRel := ref.Path
	if contentAddress {
		finalAbs := contentAddressedSnapshotPath(filepath.Join(dir, ref.Path), checksum)
		rel, err := filepath.Rel(dir, finalAbs)
		if err != nil {
			return SegmentRef{}, immutableInstallOutcome{}, err
		}
		finalRel = filepath.ToSlash(rel)
	}
	outcome, err := installImmutableSnapshotFile(dir, finalRel, src, size, checksum, pendingOutputScopeFromContext(ctx))
	if outcome.Installed() {
		ref.Path = finalRel
		ref.Size = size
		ref.Checksum = checksum
		return ref, outcome, err
	}
	return SegmentRef{}, outcome, err
}

func writeCompactedStateDomainChangeBinaryFiles(ctx context.Context, dir string, cfg DomainCfg, selection historyCompactionSelection, sources []stateDomainChangeBinaryCompactionSource, progress *historyCompactionProgress) (segRef SegmentRef, idxRef SegmentRef, accessorRef SegmentRef, err error) {
	if hasKeyClusteredCompactionSource(sources) || historyShouldBuildV7Direct(os.Getenv("GTRON_HISTORY_COMPRESSION_FORMAT")) {
		return writeCompactedHistoryKeyClusteredFiles(ctx, dir, cfg, selection, sources, progress)
	}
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
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: compacted state-domain-change accessor count %d exceeds uint32 record index", totalRecords)
	}
	progress.setRecordTotal(totalRecords)
	etlOpts := etl.Options{TempDir: filepath.Join(dir, "etl")}
	if selection.etlBufferLimit > 0 {
		etlOpts.BufferLimit = selection.etlBufferLimit
	}
	v6Build, err := newStateDomainChangeV6Build(etlOpts, dir, ref.Path)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	defer v6Build.Close()
	progress.setPhase(historyCompactionPhaseCollectKeys)
	for i := range sources {
		if err := collectStateDomainChangeBinarySegmentV6Keys(ctx, dir, v6Build, sources[i]); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
		}
		progress.setSourcesProcessed(uint64(i + 1))
	}
	progress.setPhase(historyCompactionPhaseBuildDictionary)
	if err := v6Build.FinishDictionaryContext(ctx); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	format, err := historyMergeCompressionFormatForSteps(dir, sources, selection.aggregationSteps)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	tmp, err := createStateDomainChangeHistoryTempForCompaction(ctx, dir, ref.Path, CompressHistorySegments, format, selection.compressionWorkers)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	defer tmp.Close()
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
		// Release only this build's pin before coordinated ownership-aware cleanup
		// and reclaim ONLY newly created outputs (never pre-existing reused files,
		// active inputs, published catalogs, or concurrent peer pending outputs).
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
	if err := writeStateDomainChangeBinaryHeaderToVersion(tmp, stateDomainChangeBinarySegmentMagic, ref.FromTxNum, ref.ToTxNum, totalRecords, stateDomainChangeBinaryVersionV6); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := writeStateDomainChangeBinaryV6DictionaryCommitment(tmp, v6Build.dictionaryDigest); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	progress.setPhase(historyCompactionPhaseWriteTxRanges)
	txRangeCount, err := writeStateDomainChangeBinaryCompactionTxRanges(ctx, dir, tmp, sources)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if txRangeCount > (math.MaxUint64-uint64(stateDomainChangeBinaryHeaderSize)-8)/stateDomainChangeBinaryTxRangeSize {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: compacted state-domain-change tx range count %d overflows segment size", txRangeCount)
	}
	recordOffset := stateDomainChangeBinaryTxRangeTableStart(stateDomainChangeBinaryVersionV6) + 8 + txRangeCount*stateDomainChangeBinaryTxRangeSize

	indexTmp, indexTmpName, err := createStateDomainChangeBinaryTempFile(dir, stateDomainChangeBinaryIndexPath(ref.Path))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	defer func() {
		_ = os.Remove(indexTmpName)
		_ = indexTmp.Close()
	}()
	if err := writeStateDomainChangeBinaryHeaderTo(indexTmp, stateDomainChangeBinaryIndexMagic, ref.FromTxNum, ref.ToTxNum, 0); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	recordWriter := newStateDomainChangeHistoryRecordWriterV6(tmp, indexTmp, v6Build, ref, totalRecords, recordOffset)
	defer recordWriter.Release()
	progress.setPhase(historyCompactionPhaseCopyRecords)
	var copiedRecords uint64
	for i := range sources {
		if err := copyStateDomainChangeBinarySegmentPayload(ctx, dir, recordWriter, v6Build, sources[i], progress, copiedRecords); err != nil {
			return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
		}
		copiedRecords += sources[i].segmentHeader.count
		progress.setRecordsProcessed(copiedRecords)
		progress.setSourcesProcessed(uint64(i + 1))
	}
	if err := recordWriter.Finish(); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	if err := writeStateDomainChangeBinaryHeaderCount(indexTmp, recordWriter.indexWritten); err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	// Keep ownership of the original staging file if the rewrite is canceled.
	rewritten, rewrittenName, err := rewriteStateDomainChangeBinaryIndexV7Context(ctx, indexTmp, indexTmpName)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	indexTmp, indexTmpName = rewritten, rewrittenName
	progress.setPhase(historyCompactionPhaseFinalizeHistory)
	localCtx := withExistingPendingOutputScope(ctx, localPending)
	endBuild = beginPendingSnapshotBuild(dir)
	segRef, err = tmp.FinalizeContext(localCtx, ref, true)
	outputs = append(outputs, segRef)
	localPending.PinRefs(segRef)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, SegmentRef{}, err
	}
	progress.setPhase(historyCompactionPhaseVerifyHistory)
	if err := validateTrustedBuiltHistorySegment(dir, segRef, recordWriter.segmentOff, totalRecords, txRangeCount); err != nil {
		return segRef, SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: compacted history self-check failed: %w", err)
	}
	progress.setPhase(historyCompactionPhaseBuildAccessor)
	idxRef, accessorRef, _, err = finalizeStateDomainChangeBinaryCompanionsV6Context(localCtx, dir, segRef, indexTmp, indexTmpName, v6Build, totalRecords)
	if idxRef.Path != "" {
		outputs = append(outputs, idxRef, accessorRef)
		localPending.PinRefs(idxRef, accessorRef)
	} else {
		outputs = append(outputs, accessorRef)
		localPending.PinRefs(accessorRef)
	}
	endBuild()
	if err != nil {
		return segRef, idxRef, accessorRef, err
	}
	if err := contextError(ctx); err != nil {
		return segRef, idxRef, accessorRef, err
	}
	return segRef, idxRef, accessorRef, nil
}

func collectStateDomainChangeBinarySegmentV6Keys(ctx context.Context, dir string, build *stateDomainChangeV6Build, source stateDomainChangeBinaryCompactionSource) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	reader, header, logicalSize, err := openStateDomainChangeBinarySegmentSequentialReader(dir, source.history)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header != source.segmentHeader || logicalSize != source.segmentSize {
		return fmt.Errorf("snapshots: state-domain-change source %q changed while collecting V6 keys", source.history.Path)
	}
	if header.version == stateDomainChangeBinaryVersionV6 || header.version == stateDomainChangeBinaryVersionV7 {
		accessor, accessorHeader, accessorSize, err := openStateDomainChangeBinaryAccessorReader(dir, source.accessor)
		if err != nil {
			return err
		}
		defer accessor.Close()
		if (!isStateDomainChangeKeyAccessor(accessorHeader.version)) || accessorHeader.fromTxNum != header.fromTxNum || accessorHeader.toTxNum != header.toTxNum || accessorHeader.count != header.count {
			return fmt.Errorf("snapshots: V6 accessor %q changed while collecting dictionary keys", source.accessor.Path)
		}
		if err := verifyStateDomainChangeBinaryV6DictionaryPair(reader, accessor, accessorSize); err != nil {
			return err
		}
		_, err = iterateStateDomainChangeBinaryAccessorV6Keys(contextReaderAt{ctx: ctx, r: accessor}, accessorSize, func(_ uint32, key []byte) error {
			if err := contextError(ctx); err != nil {
				return err
			}
			return build.CollectLogicalKey(key)
		})
		return err
	}
	_, offset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, source.history, header)
	if err != nil {
		return err
	}
	for i := uint64(0); i < header.count; i++ {
		if err := contextError(ctx); err != nil {
			return err
		}
		change, next, err := readStateDomainChangeBinaryRecordAtBoundedIndex(reader, offset, logicalSize, i)
		if err != nil {
			return err
		}
		if err := build.CollectKey(change); err != nil {
			return err
		}
		offset = next
	}
	if offset != logicalSize {
		return fmt.Errorf("snapshots: state-domain-change source %q has trailing bytes", source.history.Path)
	}
	return nil
}

func stateDomainChangeBinaryCompactionV6KeyRemap(ctx context.Context, dir string, build *stateDomainChangeV6Build, source stateDomainChangeBinaryCompactionSource, segment io.ReaderAt) ([]uint32, error) {
	if build == nil || segment == nil || source.segmentHeader.version != stateDomainChangeBinaryVersionV6 {
		return nil, errors.New("snapshots: invalid V6 compaction key remap source")
	}
	accessor, accessorHeader, accessorSize, err := openStateDomainChangeBinaryAccessorReader(dir, source.accessor)
	if err != nil {
		return nil, err
	}
	defer accessor.Close()
	if (!isStateDomainChangeKeyAccessor(accessorHeader.version)) || accessorHeader.fromTxNum != source.segmentHeader.fromTxNum || accessorHeader.toTxNum != source.segmentHeader.toTxNum || accessorHeader.count != source.segmentHeader.count {
		return nil, fmt.Errorf("snapshots: V6 accessor %q changed while building key remap", source.accessor.Path)
	}
	if err := verifyStateDomainChangeBinaryV6DictionaryPair(segment, accessor, accessorSize); err != nil {
		return nil, err
	}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(accessor, accessorSize)
	if err != nil {
		return nil, err
	}
	if h.keyCount > uint64(^uint(0)>>1) {
		return nil, errors.New("snapshots: V6 source dictionary exceeds addressable memory")
	}
	remap := make([]uint32, int(h.keyCount))
	_, err = iterateStateDomainChangeBinaryAccessorV6Keys(contextReaderAt{ctx: ctx, r: accessor}, accessorSize, func(sourceKeyID uint32, key []byte) error {
		if err := contextError(ctx); err != nil {
			return err
		}
		targetKeyID, err := build.KeyID(key)
		if err != nil {
			return err
		}
		remap[sourceKeyID] = targetKeyID
		return nil
	})
	if err != nil {
		return nil, err
	}
	return remap, nil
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

func writeStateDomainChangeBinaryCompactionTxRanges(ctx context.Context, dir string, dst stateDomainChangeBinaryWriteAtWriter, sources []stateDomainChangeBinaryCompactionSource) (uint64, error) {
	if err := writeStateDomainChangeBinaryTxRangeCount(dst, 0); err != nil {
		return 0, err
	}
	var (
		written  uint64
		entryRaw [stateDomainChangeBinaryTxRangeSize]byte
	)
	if err := iterateMergedStateDomainChangeBinaryCompactionTxRanges(ctx, dir, sources, func(row *rawdb.StateTxRange) error {
		if written == math.MaxUint64 {
			return errors.New("snapshots: compacted state-domain-change tx range count overflows")
		}
		if err := putStateDomainChangeBinaryTxRangeEntry(&entryRaw, row); err != nil {
			return err
		}
		if _, err := dst.Write(entryRaw[:]); err != nil {
			return err
		}
		written++
		return nil
	}); err != nil {
		return 0, err
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], written)
	if _, err := dst.WriteAt(raw[:], int64(stateDomainChangeBinaryTxRangeTableStart(stateDomainChangeBinaryVersionV6))); err != nil {
		return 0, err
	}
	return written, nil
}

// iterateMergedStateDomainChangeBinaryCompactionTxRanges streams the source
// tables in block order and merges duplicate block rows created when a cold
// history boundary splits a block's txNum range. It preserves the old
// normalizeStateTxRangesForBinary semantics without retaining all rows.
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
		var previousBlock uint64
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
			if i > 0 && row.BlockNum <= previousBlock {
				_ = reader.Close()
				return fmt.Errorf("snapshots: state-domain-change tx ranges in %q are not sorted", source.history.Path)
			}
			if err := fn(row); err != nil {
				_ = reader.Close()
				return err
			}
			previousBlock = row.BlockNum
		}
		if err := reader.Close(); err != nil {
			return err
		}
	}
	return nil
}

func copyStateDomainChangeBinarySegmentPayload(ctx context.Context, dir string, dst *stateDomainChangeHistoryRecordWriter, build *stateDomainChangeV6Build, source stateDomainChangeBinaryCompactionSource, progress *historyCompactionProgress, recordBase uint64) error {
	if err := contextError(ctx); err != nil {
		return err
	}
	if dst == nil || build == nil {
		return errors.New("snapshots: nil compacted state-domain-change record writer")
	}
	if source.segmentSize < source.recordOffset {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q size %d below record offset %d", source.history.Path, source.segmentSize, source.recordOffset)
	}
	reader, header, logicalSize, err := openStateDomainChangeBinaryCompactionRecordReader(ctx, dir, source.history)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header != source.segmentHeader {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q changed during compaction", source.history.Path)
	}
	if logicalSize != source.segmentSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q logical size %d, want %d", source.history.Path, logicalSize, source.segmentSize)
	}
	_, recordOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, source.history, header)
	if err != nil {
		return err
	}
	if recordOffset != source.recordOffset {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q record offset %d, want %d", source.history.Path, recordOffset, source.recordOffset)
	}
	var v6KeyRemap []uint32
	if header.version == stateDomainChangeBinaryVersionV6 {
		v6KeyRemap, err = stateDomainChangeBinaryCompactionV6KeyRemap(ctx, dir, build, source, reader)
		if err != nil {
			return err
		}
		progress.addRemapRows(uint64(len(v6KeyRemap)))
	}
	var (
		compressedRecords *compressedBlockReader
		referenceRecords  *historyReferenceReader
		rangeReader       historySegmentReader
		rangeCursor       *stateDomainChangeTxRangeCursor
	)
	if header.version == stateDomainChangeBinaryVersionV5 || header.version == stateDomainChangeBinaryVersionV6 {
		if contextual, ok := reader.(*stateDomainChangeHistoryReader); ok {
			compressedRecords, _ = contextual.historySegmentReader.(*compressedBlockReader)
			referenceRecords, _ = contextual.historySegmentReader.(*historyReferenceReader)
		}
		if compressedRecords != nil || referenceRecords != nil {
			var rangeHeader stateDomainChangeBinaryHeader
			var rangeSize uint64
			rangeReader, rangeHeader, rangeSize, err = openStateDomainChangeBinarySegmentSequentialReader(dir, source.history)
			if err != nil {
				return err
			}
			defer rangeReader.Close()
			if rangeHeader != header || rangeSize != logicalSize {
				return fmt.Errorf("snapshots: state-domain-change binary segment %q changed while opening compaction range reader", source.history.Path)
			}
			rangeSource := io.ReaderAt(rangeReader)
			if contextual, ok := rangeReader.(*stateDomainChangeHistoryReader); ok {
				rangeSource = contextual.historySegmentReader
			}
			rangeCursor, err = newStateDomainChangeTxRangeCursor(rangeSource, rangeSize, source.history, rangeHeader)
			if err != nil {
				return err
			}
		}
	}
	// Stream-decode every source version and emit v5 frames plus txNum index
	// entries. This keeps
	// compaction O(one record) in memory while ensuring legacy v1/v2 segments do
	// not leak duplicated block/hash/seq/next fields into merged cold history,
	// without rescanning the newly compressed output to build its index.
	offset := recordOffset
	var v5Payloads [2][]byte
	var v5Changes [2]rawdb.StateDomainChange
	var compressedScratch []byte
	var compressedChange rawdb.StateDomainChange
	var v6Borrowed, v6Copied int64
	defer func() {
		historyCompactionV6BorrowedRecords.Inc(v6Borrowed)
		historyCompactionV6CopiedRecords.Inc(v6Copied)
	}()
	var v6Payload []byte
	var v6Change rawdb.StateDomainChange
	streamScratch := make([]byte, stateDomainChangeHistoryWriteBufferSize)
	for recordIndex := uint64(0); recordIndex < header.count; recordIndex++ {
		if recordIndex&1023 == 0 {
			if err := contextError(ctx); err != nil {
				return err
			}
		}
		var (
			change *rawdb.StateDomainChange
			next   uint64
		)
		borrowedV5 := false
		if compressedRecords != nil {
			var payload []byte
			var borrowed bool
			var sourceKeyID uint32
			payload, next, borrowed, err = compressedRecords.ReadRecordFrameAt(offset, compressedScratch)
			if err == nil {
				if !borrowed {
					compressedScratch = payload
				}
				if header.version == stateDomainChangeBinaryVersionV6 {
					sourceKeyID, err = decodeStateDomainChangeRecordV6Into(payload, &compressedChange)
					if err == nil && uint64(sourceKeyID) >= uint64(len(v6KeyRemap)) {
						err = errors.New("snapshots: V6 history key id outside source remap")
					}
				} else {
					err = decodeStateDomainChangeRecordV5Into(&compressedChange, payload)
				}
			}
			if err == nil {
				var row *rawdb.StateTxRange
				// The independent range reader must not evict the record block:
				// compressedChange.Prev may still borrow that block's bytes.
				row, err = rangeCursor.txRangeForTxNum(compressedChange.TxNum)
				if err == nil {
					err = hydrateStateDomainChangeBinaryRecordV5FromRange(row, recordIndex, &compressedChange)
				}
			}
			change = &compressedChange
			if header.version == stateDomainChangeBinaryVersionV6 {
				if err == nil {
					// Consume before the next read reuses the decoded block. The
					// writer retains scalar order state, never the borrowed row.
					err = dst.WriteBorrowedV6Change(change, v6KeyRemap[sourceKeyID])
					if err == nil {
						if borrowed {
							v6Borrowed++
						} else {
							v6Copied++
						}
					}
				}
			} else {
				borrowedV5 = true
			}
		} else if header.version == stateDomainChangeBinaryVersionV6 && referenceRecords != nil {
			if offset > logicalSize || logicalSize-offset < 21 {
				return io.ErrUnexpectedEOF
			}
			var frame [21]byte
			if err = historyReferenceReadAt(ctx, referenceRecords, frame[:], offset); err != nil {
				return err
			}
			payloadLen := uint64(binary.BigEndian.Uint32(frame[:4]))
			sourceKeyID := binary.BigEndian.Uint32(frame[4:8])
			prevLen := uint64(binary.BigEndian.Uint32(frame[17:21]))
			if payloadLen != 17+prevLen || payloadLen > logicalSize-offset-4 || frame[16] > 1 || uint64(sourceKeyID) >= uint64(len(v6KeyRemap)) {
				return errors.New("snapshots: malformed reference V6 compaction record")
			}
			v6Change = rawdb.StateDomainChange{TxNum: binary.BigEndian.Uint64(frame[8:16]), PrevExists: frame[16] == 1}
			row, rangeErr := rangeCursor.txRangeForTxNum(v6Change.TxNum)
			if rangeErr != nil {
				return rangeErr
			}
			if err = hydrateStateDomainChangeBinaryRecordV5FromRange(row, recordIndex, &v6Change); err != nil {
				return err
			}
			if err = dst.WriteStreamedV6Change(ctx, &v6Change, v6KeyRemap[sourceKeyID], referenceRecords, offset+21, prevLen, streamScratch); err != nil {
				return err
			}
			next = offset + 4 + payloadLen
			change = &v6Change
		} else if header.version == stateDomainChangeBinaryVersionV6 {
			var sourceKeyID uint32
			v6Payload, sourceKeyID, next, err = readStateDomainChangeBinaryRecordV6FrameInto(reader, offset, logicalSize, recordIndex, v6Payload, &v6Change)
			if err == nil && uint64(sourceKeyID) >= uint64(len(v6KeyRemap)) {
				err = errors.New("snapshots: V6 history key id outside source remap")
			}
			change = &v6Change
			if err == nil {
				err = dst.WriteBorrowedV6Change(change, v6KeyRemap[sourceKeyID])
			}
		} else if header.version == stateDomainChangeBinaryVersionV5 {
			// The writer retains only the immediately previous row for its order
			// check. Ping-pong two payload/change slots so Key and Prev remain
			// immutable across that comparison without allocating per record.
			slot := int(recordIndex & 1)
			v5Payloads[slot], next, err = readStateDomainChangeBinaryRecordV5FrameInto(reader, offset, logicalSize, recordIndex, v5Payloads[slot], &v5Changes[slot])
			change = &v5Changes[slot]
		} else {
			change, next, err = readStateDomainChangeBinaryRecordAtBoundedIndex(reader, offset, logicalSize, recordIndex)
		}
		if err != nil {
			return err
		}
		if header.version == stateDomainChangeBinaryVersionV6 {
			// The direct-remap branch already emitted the row without materializing
			// its logical key.
		} else if borrowedV5 {
			if err := dst.WriteBorrowedV5Change(change); err != nil {
				return err
			}
		} else {
			if err := dst.WriteChange(change); err != nil {
				return err
			}
		}
		offset = next
		if recordIndex&4095 == 4095 {
			progress.setRecordsProcessed(recordBase + recordIndex + 1)
		}
	}
	if offset != logicalSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q has %d trailing bytes", source.history.Path, logicalSize-offset)
	}
	return nil
}

func validateStateDomainChangeBinaryAccessorEntryAgainstSegment(source stateDomainChangeBinaryCompactionSource, segment io.ReaderAt, segmentSize uint64, entry stateDomainChangeBinaryAccessorEntry) error {
	if err := validateStateDomainChangeBinaryAccessorEntry(source.accessor, entry, entry.recordIndex); err != nil {
		return err
	}
	if entry.offset < source.recordOffset || entry.offset >= segmentSize {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry offset %d outside segment %q", source.accessor.Path, entry.offset, source.history.Path)
	}
	change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, entry.offset, segmentSize, entry.recordIndex)
	if err != nil {
		return err
	}
	if change.TxNum != entry.txNum || change.Seq != entry.seq {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry tx/seq [%d,%d] read record [%d,%d]", source.accessor.Path, entry.txNum, entry.seq, change.TxNum, change.Seq)
	}
	if !bytes.Equal(stateDomainChangeBinaryAccessorKey(change), entry.key) {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q key mismatch at offset %d", source.accessor.Path, entry.offset)
	}
	return nil
}

func verifyStateDomainChangeBinaryCompanionsAgainstSegment(dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	return verifyStateDomainChangeBinaryCompanionsAgainstSegmentContext(context.Background(), dir, historyRef, indexRef, accessorRef)
}

func verifyStateDomainChangeBinaryCompanionChecksumsContext(ctx context.Context, dir string, historyRef, indexRef, accessorRef SegmentRef) error {
	refs := []SegmentRef{historyRef, accessorRef}
	if indexRef.Path != "" {
		refs = append(refs, indexRef)
	} else if !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change history %q missing required index companion", historyRef.Path)
	}
	for _, ref := range refs {
		if strings.TrimSpace(ref.Checksum) == "" {
			return fmt.Errorf("snapshots: segment %q has no checksum for cached semantic verification", ref.Path)
		}
	}
	if err := checkStateDomainChangeBinarySegmentChecksumContext(ctx, dir, historyRef); err != nil {
		return err
	}
	if indexRef.Path != "" {
		if err := checkStateDomainChangeBinaryIndexChecksumContext(ctx, dir, indexRef); err != nil {
			return err
		}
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
	hasIndexRef := indexRef.Path != ""
	if hasIndexRef {
		if indexRef.Dataset != SegmentDatasetStateDomainChange || indexRef.Kind != SegmentInverted {
			return fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", indexRef.Path, indexRef.Dataset, indexRef.Kind)
		}
		if err := validateSegment(indexRef, indexRef.FromTxNum, indexRef.ToTxNum); err != nil {
			return err
		}
	} else if !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change binary history %q missing required index companion", historyRef.Path)
	}
	if accessorRef.Dataset != SegmentDatasetStateDomainChange || accessorRef.Kind != SegmentAccessor {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", accessorRef.Path, accessorRef.Dataset, accessorRef.Kind)
	}
	if err := validateSegment(accessorRef, accessorRef.FromTxNum, accessorRef.ToTxNum); err != nil {
		return err
	}

	// Pin ONE operation-wide supplied-dir -> canonical-root binding and open
	// each file ONCE, rejecting leaf symlinks and intra-root aliases, then
	// attach the already-authenticated V6/V7 accessor directly to the segment
	// reader so no companion path is ever reopened from disk.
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

	var (
		idxRaw      *os.File
		idxStat     os.FileInfo
		idxNormRel  string
		idxPhys     string
		idxFP       verifiedSnapshotFileFingerprint
		indexFile   historySegmentReader
		indexHeader stateDomainChangeBinaryHeader
	)
	if hasIndexRef {
		idxRaw, idxStat, idxNormRel, idxPhys, idxFP, err = openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, indexRef, false)
		if err != nil {
			return err
		}
		indexFile, indexHeader, err = openStateDomainChangeBinaryIndexFromFileContext(ctx, indexRef, idxRaw, idxStat)
		if err != nil {
			return err
		}
		defer indexFile.Close()
	}

	accRaw, accStat, accNormRel, accPhys, accFP, err := openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accessorRef, true)
	if err != nil {
		return err
	}
	accessorFile, accessorHeader, accessorSize, err := openStateDomainChangeBinaryAccessorFromFileContext(ctx, accessorRef, accRaw, accStat, cbCacheBlocks)
	if err != nil {
		return err
	}
	defer accessorFile.Close()

	if !hasIndexRef {
		if !isHistorySelfIndexedFormat(segmentHeader.version, accessorHeader.version) {
			return fmt.Errorf("snapshots: self-indexed state-domain-change history %q requires V6+V11/V12 or V7+V13 (got history v%d, accessor v%d)", historyRef.Path, segmentHeader.version, accessorHeader.version)
		}
	}
	if (segmentHeader.version == stateDomainChangeBinaryVersionV7) != isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return fmt.Errorf("snapshots: state-domain-change history %q v%d incompatible with accessor v%d", historyRef.Path, segmentHeader.version, accessorHeader.version)
	}

	if segmentHeader.version == stateDomainChangeBinaryVersionV6 {
		if !isStateDomainChangeKeyAccessor(accessorHeader.version) {
			return fmt.Errorf("snapshots: key-oriented history accessor has version %d", accessorHeader.version)
		}
		if histReader, ok := segment.(*stateDomainChangeHistoryReader); ok {
			if err := histReader.attachV6Accessor(nonClosingHistorySegmentReader{accessorFile}, accessorSize); err != nil {
				return err
			}
		}
	}

	segmentReader := contextReaderAt{ctx: ctx, r: segment}
	recordOffset, err := validateStateDomainChangeBinaryTxRangeTableAt(segmentReader, segmentSize, historyRef, segmentHeader)
	if err != nil {
		return err
	}
	if segmentHeader.count > uint64(int(^uint(0)>>1)) {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q count %d exceeds verifier capacity", historyRef.Path, segmentHeader.count)
	}

	var indexReader io.ReaderAt
	if hasIndexRef {
		indexReader = contextReaderAt{ctx: ctx, r: indexFile}
		if indexHeader.fromTxNum != segmentHeader.fromTxNum || indexHeader.toTxNum != segmentHeader.toTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want segment range [%d,%d]",
				indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
		}
	}

	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	if accessorHeader.fromTxNum != segmentHeader.fromTxNum || accessorHeader.toTxNum != segmentHeader.toTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want segment range [%d,%d]",
			accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, segmentHeader.fromTxNum, segmentHeader.toTxNum)
	}
	if accessorHeader.count != segmentHeader.count {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q count %d, want segment count %d", accessorRef.Path, accessorHeader.count, segmentHeader.count)
	}
	if accessorHeader.version != stateDomainChangeBinaryVersionV4 && accessorHeader.version != stateDomainChangeBinaryVersionV5 {
		// Validate the accessor's layout directly over the already-authenticated
		// descriptor rather than reopening the path from disk.
		if err := checkStateDomainChangeBinaryAccessorLayoutReaderContext(ctx, accessorRef, accessorFile, accessorHeader, accessorSize); err != nil {
			return err
		}
	}

	verifyCompanions := func() error {
		if segmentHeader.version == stateDomainChangeBinaryVersionV7 {
			kc := unwrapHistoryKeyClusteredSegmentReader(segment)
			if kc == nil {
				return errors.New("snapshots: missing key-clustered V7 segment reader")
			}
			return verifyHistoryKeyClusteredCompanionPair(ctx, kc, accessorReader, accessorSize)
		}
		if accessorHeader.version == stateDomainChangeBinaryVersionV4 || accessorHeader.version == stateDomainChangeBinaryVersionV5 {
			var collectors *stateDomainChangeBinaryAccessorV4Collectors
			var scratch string
			if accessorHeader.version == stateDomainChangeBinaryVersionV5 {
				collectors, scratch, err = newStateDomainChangeAccessorVerificationCollectorsVersionContext(ctx, dir, stateDomainChangeBinaryVersionV5)
			} else {
				collectors, scratch, err = newStateDomainChangeAccessorVerificationCollectorsVersionContext(ctx, dir, stateDomainChangeBinaryVersionV4)
			}
			if err != nil {
				return err
			}
			defer func() {
				collectors.Close()
				_ = os.RemoveAll(scratch)
			}()
			if err := verifyStateDomainChangeBinaryIndexCoverageWithVisitor(historyRef, indexRef, segmentReader, segmentSize, recordOffset, segmentHeader, indexReader, indexHeader.count, collectors.Collect); err != nil {
				return err
			}
			return verifyStateDomainChangeBinaryAccessorV4CollectedContext(ctx, scratch, accessorRef, segmentHeader.count, accessorReader, accessorSize, accessorHeader, collectors)
		}
		if isStateDomainChangeFramedAccessor(accessorHeader.version) {
			v7Header, err := decodeStateDomainChangeBinaryAccessorV7Header(accessorReader, accessorSize)
			if err != nil {
				return err
			}
			segmentDigest, err := readStateDomainChangeBinaryV6DictionaryCommitment(segmentReader)
			if err != nil {
				return err
			}
			if segmentDigest != v7Header.dictionaryDigest {
				return errors.New("snapshots: V7 history/accessor dictionary commitment mismatch")
			}
			// The streaming verifier below visits every dictionary block, posting
			// frame and posting while comparing its exact history tuple. Its readers
			// enforce the same block/frame checksums and bounds as the standalone
			// structural scan, so running checkStateDomainChangeBinaryAccessorV7 here
			// would decode the entire (often billion-row) accessor twice.
			return verifyStateDomainChangeBinaryV7CoverageSequential(ctx, dir, historyRef, indexRef, segmentReader, segmentSize, recordOffset, segmentHeader, indexReader, indexHeader.count, accessorReader, accessorSize)
		}
		if err := verifyStateDomainChangeBinaryIndexCoverage(historyRef, indexRef, segmentReader, segmentSize, recordOffset, segmentHeader, indexReader, indexHeader.count); err != nil {
			return err
		}
		if accessorHeader.version == stateDomainChangeBinaryVersionV3 {
			return verifyStateDomainChangeBinaryAccessorV3Coverage(historyRef, accessorRef, segmentReader, segmentSize, segmentHeader.count, indexReader, indexHeader.count, accessorReader, accessorSize, accessorHeader)
		}
		if accessorHeader.version == stateDomainChangeBinaryVersionV6 {
			v6Header, err := decodeStateDomainChangeBinaryAccessorV6Header(accessorReader, accessorSize)
			if err != nil {
				return err
			}
			segmentDigest, err := readStateDomainChangeBinaryV6DictionaryCommitment(segmentReader)
			if err != nil {
				return err
			}
			if segmentDigest != v6Header.dictionaryDigest {
				return errors.New("snapshots: V6 history/accessor dictionary commitment mismatch")
			}
			if err := checkStateDomainChangeBinaryAccessorV6(accessorReader, accessorSize); err != nil {
				return err
			}
			return verifyStateDomainChangeBinaryAccessorV6Coverage(segmentReader, segmentSize, accessorReader, accessorSize)
		}
		return verifyStateDomainChangeBinaryAccessorCoverage(historyRef, accessorRef, segmentReader, segmentSize, recordOffset, segmentHeader.count, accessorReader, accessorSize, accessorHeader.count)
	}
	if err := verifyCompanions(); err != nil {
		return err
	}
	// Confirm the operation-wide root binding and all three open descriptors
	// remained unchanged throughout semantic verification.
	if err := rootBinding.verify(historyRef.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedOpenFileUnchanged(segRaw, segStat, segFP, historyRef.Path); err != nil {
		return err
	}
	if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, segNormRel, segPhys, segStat, historyRef.Path); err != nil {
		return err
	}
	if idxRaw != nil {
		if err := verifyAuthenticatedOpenFileUnchanged(idxRaw, idxStat, idxFP, indexRef.Path); err != nil {
			return err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, idxNormRel, idxPhys, idxStat, indexRef.Path); err != nil {
			return err
		}
	}
	if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accessorRef.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accessorRef.Path)
}

const stateDomainChangeV7VerificationBufferLimit = 32 << 20

// verifyStateDomainChangeBinaryV7CoverageSequential proves the V7 index and
// accessor against the history stream without following key-oriented postings
// back into history in random order. The bounded ETL sort changes only the
// verification access pattern: every posting tuple is still compared exactly.
func verifyStateDomainChangeBinaryV7CoverageSequential(ctx context.Context, dir string, historyRef, indexRef SegmentRef, segment io.ReaderAt, segmentSize, recordOffset uint64, segmentHeader stateDomainChangeBinaryHeader, index io.ReaderAt, indexCount uint64, accessor io.ReaderAt, accessorSize uint64) error {
	return verifyStateDomainChangeBinaryV7CoverageSequentialWithBuffer(ctx, dir, historyRef, indexRef, segment, segmentSize, recordOffset, segmentHeader, index, indexCount, accessor, accessorSize, stateDomainChangeV7VerificationBufferLimit)
}

func verifyStateDomainChangeBinaryV7CoverageSequentialWithBuffer(ctx context.Context, dir string, historyRef, indexRef SegmentRef, segment io.ReaderAt, segmentSize, recordOffset uint64, segmentHeader stateDomainChangeBinaryHeader, index io.ReaderAt, indexCount uint64, accessor io.ReaderAt, accessorSize uint64, bufferLimit int) error {
	if segmentHeader.version != stateDomainChangeBinaryVersionV6 {
		return fmt.Errorf("snapshots: V7 accessor requires V6 history, got version %d", segmentHeader.version)
	}
	options := etl.Options{TempDir: filepath.Join(dir, "etl"), BufferLimit: bufferLimit}
	if maintenance.HasWorkCheckpoint(ctx) {
		options.Checkpoint = func(n uint64) error { return maintenance.WorkCheckpoint(ctx, n) }
	}
	collector, err := etl.NewCollector(options)
	if err != nil {
		return fmt.Errorf("snapshots: create V7 verification ETL: %w", err)
	}
	defer collector.Close()
	txRanges, err := newStateDomainChangeTxRangeCursor(segment, segmentSize, historyRef, segmentHeader)
	if err != nil {
		return err
	}

	accessorHeader, err := decodeStateDomainChangeBinaryAccessorV7Header(accessor, accessorSize)
	if err != nil {
		return err
	}
	if err := checkHistoryOwnerDictionary(accessor, accessorHeader); err != nil {
		return err
	}
	if accessorHeader.txRuns != nil {
		if err := accessorHeader.txRuns.Check(); err != nil {
			return err
		}
	}
	txCursor := historyTxSequentialCursor{table: accessorHeader.txRuns}
	var locator *historyAccessorOffsetResolver
	if isHistoryOffsetAccessor(accessorHeader.version) {
		if err := checkHistoryAccessorOffsets(accessor, accessorHeader); err != nil {
			return err
		}
		locator = newHistoryAccessorOffsetResolver(accessor, accessorHeader)
	}
	started, lastProgress := time.Now(), time.Now()
	expectedRecordIndex, expectedOffset := uint64(0), recordOffset
	var previousTxNum uint64
	var hasPrevTx bool
	var payload []byte
	var change rawdb.StateDomainChange
	verifyRun := func(entryTx, entryOffset, entryRecordIndex, entryCount uint64, label string) error {
		if entryTx < historyRef.FromTxNum || entryTx > historyRef.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary %s tx %d outside range [%d,%d]", label, entryTx, historyRef.FromTxNum, historyRef.ToTxNum)
		}
		if hasPrevTx && entryTx <= previousTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary %s entries are not sorted", label)
		}
		previousTxNum, hasPrevTx = entryTx, true
		if entryRecordIndex != expectedRecordIndex || entryOffset != expectedOffset {
			return fmt.Errorf("snapshots: state-domain-change binary %s entry for tx %d is not contiguous", label, entryTx)
		}
		if entryOffset < recordOffset || entryOffset >= segmentSize || entryCount == 0 || entryRecordIndex >= segmentHeader.count || entryCount > segmentHeader.count-entryRecordIndex {
			return fmt.Errorf("snapshots: state-domain-change binary %s entry for tx %d is outside segment %q", label, entryTx, historyRef.Path)
		}
		offset := entryOffset
		var previousSeq uint64
		for j := uint64(0); j < entryCount; j++ {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return err
			}
			recordIndex := entryRecordIndex + j
			var keyID uint32
			var next uint64
			payload, keyID, next, err = readStateDomainChangeBinaryRecordV6FrameRawInto(segment, offset, segmentSize, payload, &change)
			if err != nil {
				return err
			}
			if accessorHeader.txRuns != nil {
				got, err := txCursor.Next(recordIndex)
				if err != nil {
					return err
				}
				if got != change.TxNum {
					return errors.New("snapshots: V11 shared transaction/history mismatch")
				}
			}
			if change.TxNum != entryTx {
				return fmt.Errorf("snapshots: state-domain-change binary %s tx %d read segment tx %d", label, entryTx, change.TxNum)
			}
			row, err := txRanges.txRangeForTxNum(change.TxNum)
			if err != nil {
				return err
			}
			if err := hydrateStateDomainChangeBinaryRecordV5FromRange(row, recordIndex, &change); err != nil {
				return err
			}
			if j > 0 && change.Seq < previousSeq {
				return errors.New("snapshots: state-domain-change entries are not sorted")
			}
			previousSeq = change.Seq
			if recordIndex > math.MaxUint32 || offset > stateDomainChangeBinaryAccessorV5MaxOffset {
				return errors.New("snapshots: V7 verification posting exceeds encoded bounds")
			}
			if locator != nil {
				got, err := locator.Offset(uint32(recordIndex))
				if err != nil {
					return err
				}
				if got != offset {
					return errors.New("snapshots: V9 locator/history offset mismatch")
				}
			}
			if err := collector.PutEncoded(8, stateDomainChangeBinaryAccessorV6PostingSize, func(key, value []byte) {
				binary.BigEndian.PutUint32(key[:4], keyID)
				binary.BigEndian.PutUint32(key[4:], uint32(recordIndex))
				binary.BigEndian.PutUint64(value[:8], change.TxNum)
				_ = putStateDomainChangeBinaryAccessorV5Offset(value[8:14], offset)
				binary.BigEndian.PutUint32(value[14:18], uint32(recordIndex))
			}); err != nil {
				return err
			}
			offset = next
			if time.Since(lastProgress) >= 30*time.Second {
				coldSnapshotLog.Info("History verification progress", "dataset", historyRef.Dataset, "phase", "collect-postings", "path", historyRef.Path, "records", recordIndex+1, "totalRecords", segmentHeader.count, "elapsed", time.Since(started))
				lastProgress = time.Now()
			}
		}
		expectedRecordIndex += entryCount
		expectedOffset = offset
		return nil
	}
	if index != nil {
		for i := uint64(0); i < indexCount; i++ {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return err
			}
			entry, err := readStateDomainChangeBinaryIndexEntryAt(index, i)
			if err != nil {
				return err
			}
			if err := verifyRun(entry.txNum, entry.offset, entry.recordIndex, entry.count, fmt.Sprintf("index %q", indexRef.Path)); err != nil {
				return err
			}
		}
	} else {
		if accessorHeader.txRuns == nil || locator == nil {
			return fmt.Errorf("snapshots: self-indexed verification for %q requires GTTRUN11 + GTOFFS09", historyRef.Path)
		}
		if err := accessorHeader.txRuns.IterateRange(historyRef.FromTxNum, historyRef.ToTxNum, func(run historyTxRun) (bool, error) {
			if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
				return false, err
			}
			off, err := locator.Offset(run.first)
			if err != nil {
				return false, err
			}
			if err := verifyRun(run.tx, off, uint64(run.first), uint64(run.count), fmt.Sprintf("txRuns(%q)", historyRef.Path)); err != nil {
				return false, err
			}
			return true, nil
		}); err != nil {
			return err
		}
	}
	if expectedRecordIndex != segmentHeader.count {
		return fmt.Errorf("snapshots: state-domain-change binary history %q missing record %d", historyRef.Path, expectedRecordIndex)
	}
	if expectedOffset != segmentSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q has %d trailing bytes", historyRef.Path, segmentSize-expectedOffset)
	}

	cursor, err := newStateDomainChangeBinaryAccessorV7PostingCursor(accessor, accessorSize)
	if err != nil {
		return err
	}
	cursor.deferOffsets = isHistoryOffsetAccessor(accessorHeader.version)
	var compared uint64
	_, err = collector.Iterate(func(key, value []byte) error {
		if err := maintenance.WorkCheckpoint(ctx, 0); err != nil {
			return err
		}
		if len(key) != 8 || len(value) != stateDomainChangeBinaryAccessorV6PostingSize {
			return errors.New("snapshots: invalid V7 verification ETL row")
		}
		keyID, posting, ok, err := cursor.Next()
		if err != nil {
			return err
		}
		if !ok {
			return errors.New("snapshots: V7 accessor is missing postings")
		}
		expectedKeyID := binary.BigEndian.Uint32(key[:4])
		expected := stateDomainChangeBinaryAccessorV6Posting{
			txNum: binary.BigEndian.Uint64(value[:8]), recordIndex: binary.BigEndian.Uint32(value[14:18]),
		}
		expected.offset, err = stateDomainChangeBinaryAccessorV5Offset(value[8:14])
		if err != nil {
			return err
		}
		if cursor.deferOffsets && (!cursor.records[cursor.record-1].inline || isHistoryCompactSingletonAccessor(accessorHeader.version)) {
			expected.offset = 0
		}
		if keyID != expectedKeyID || posting != expected {
			return errors.New("snapshots: V7 accessor posting/history mismatch")
		}
		compared++
		if time.Since(lastProgress) >= 30*time.Second {
			coldSnapshotLog.Info("History verification progress", "dataset", historyRef.Dataset, "phase", "compare-accessor", "path", historyRef.Path, "records", compared, "totalRecords", segmentHeader.count, "elapsed", time.Since(started))
			lastProgress = time.Now()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if _, _, ok, err := cursor.Next(); err != nil {
		return err
	} else if ok {
		return errors.New("snapshots: V7 accessor has extra postings")
	}
	if compared != segmentHeader.count {
		return fmt.Errorf("snapshots: V7 accessor covers %d records, want %d", compared, segmentHeader.count)
	}
	return nil
}

func verifyStateDomainChangeBinaryIndexCoverage(historyRef, indexRef SegmentRef, segment io.ReaderAt, segmentSize, recordOffset uint64, header stateDomainChangeBinaryHeader, index io.ReaderAt, indexCount uint64) error {
	return verifyStateDomainChangeBinaryIndexCoverageWithVisitor(historyRef, indexRef, segment, segmentSize, recordOffset, header, index, indexCount, nil)
}

func verifyStateDomainChangeBinaryIndexCoverageWithVisitor(historyRef, indexRef SegmentRef, segment io.ReaderAt, segmentSize, recordOffset uint64, header stateDomainChangeBinaryHeader, index io.ReaderAt, indexCount uint64, visit func(*rawdb.StateDomainChange, uint64, uint64) error) error {
	recordCount := header.count
	// The caller has already authenticated the file and validated this header's
	// range table. The cancellation wrapper hides the concrete history reader's
	// header/range cache, so hydrate V5/V6 records using one forward cursor.
	var ranges *stateDomainChangeTxRangeCursor
	if header.version == stateDomainChangeBinaryVersionV5 || header.version == stateDomainChangeBinaryVersionV6 {
		var err error
		ranges, err = newStateDomainChangeTxRangeCursor(segment, segmentSize, historyRef, header)
		if err != nil {
			return err
		}
	}
	expectedRecordIndex := uint64(0)
	expectedOffset := recordOffset
	var previousTxNum uint64
	for i := uint64(0); i < indexCount; i++ {
		entry, err := readStateDomainChangeBinaryIndexEntryAt(index, i)
		if err != nil {
			return err
		}
		if entry.txNum < indexRef.FromTxNum || entry.txNum > indexRef.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q tx %d outside range [%d,%d]", indexRef.Path, entry.txNum, indexRef.FromTxNum, indexRef.ToTxNum)
		}
		if i > 0 && entry.txNum <= previousTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entries are not sorted", indexRef.Path)
		}
		previousTxNum = entry.txNum
		if entry.recordIndex != expectedRecordIndex {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entry %d record index %d, want %d", indexRef.Path, i, entry.recordIndex, expectedRecordIndex)
		}
		if entry.offset != expectedOffset {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entry %d offset %d, want %d", indexRef.Path, i, entry.offset, expectedOffset)
		}
		if entry.offset < recordOffset || entry.offset >= segmentSize {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entry offset %d outside segment %q", indexRef.Path, entry.offset, historyRef.Path)
		}
		if entry.recordIndex >= recordCount {
			return fmt.Errorf("snapshots: state-domain-change binary index %q record index %d outside segment count %d", indexRef.Path, entry.recordIndex, recordCount)
		}
		if entry.count == 0 || entry.count > recordCount-entry.recordIndex {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entry count %d at record index %d outside segment count %d",
				indexRef.Path, entry.count, entry.recordIndex, recordCount)
		}
		offset := entry.offset
		var previousSeq uint64
		for j := uint64(0); j < entry.count; j++ {
			recordIndex := entry.recordIndex + j
			change, next, err := readStateDomainChangeBinaryRecordFrame(segment, offset, segmentSize, header.version, recordIndex, false)
			if err != nil {
				return err
			}
			if ranges != nil {
				row, err := ranges.txRangeForTxNum(change.TxNum)
				if err != nil {
					return err
				}
				if err := hydrateStateDomainChangeBinaryRecordV5FromRange(row, recordIndex, change); err != nil {
					return err
				}
			}
			if change.TxNum != entry.txNum {
				return fmt.Errorf("snapshots: state-domain-change binary index %q tx %d read segment tx %d", indexRef.Path, entry.txNum, change.TxNum)
			}
			if j > 0 && change.Seq < previousSeq {
				return errors.New("snapshots: state-domain-change entries are not sorted")
			}
			previousSeq = change.Seq
			if visit != nil {
				if err := visit(change, offset, recordIndex); err != nil {
					return err
				}
			}
			offset = next
		}
		expectedRecordIndex += entry.count
		expectedOffset = offset
	}
	if expectedRecordIndex != recordCount {
		return fmt.Errorf("snapshots: state-domain-change binary index %q missing segment record %d", indexRef.Path, expectedRecordIndex)
	}
	if expectedOffset != segmentSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q has %d trailing bytes", historyRef.Path, segmentSize-expectedOffset)
	}
	return nil
}

func verifyStateDomainChangeBinaryAccessorCoverage(historyRef, accessorRef SegmentRef, segment io.ReaderAt, segmentSize, recordOffset, recordCount uint64, accessor io.ReaderAt, accessorSize, accessorCount uint64) error {
	if accessorCount != recordCount {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q count %d, want segment count %d", accessorRef.Path, accessorCount, recordCount)
	}
	seenWords := recordCount / 64
	if recordCount%64 != 0 {
		seenWords++
	}
	seen := make([]uint64, seenWords)
	source := stateDomainChangeBinaryCompactionSource{
		history:       historyRef,
		accessor:      accessorRef,
		segmentSize:   segmentSize,
		recordOffset:  recordOffset,
		segmentHeader: stateDomainChangeBinaryHeader{count: recordCount},
	}
	for i := uint64(0); i < accessorCount; i++ {
		entry, err := readStateDomainChangeBinaryAccessorEntryAtBounded(accessor, i, accessorSize)
		if err != nil {
			return err
		}
		if entry.recordIndex >= recordCount {
			return fmt.Errorf("snapshots: state-domain-change binary accessor %q record index %d outside segment count %d", accessorRef.Path, entry.recordIndex, recordCount)
		}
		word := entry.recordIndex / 64
		mask := uint64(1) << (entry.recordIndex % 64)
		if seen[word]&mask != 0 {
			return fmt.Errorf("snapshots: state-domain-change binary accessor %q covers segment record %d more than once", accessorRef.Path, entry.recordIndex)
		}
		if err := validateStateDomainChangeBinaryAccessorEntryAgainstSegment(source, segment, segmentSize, entry); err != nil {
			return err
		}
		seen[word] |= mask
	}
	// accessorCount equals recordCount and every in-range record index is unique,
	// therefore every segment record is covered without a second full scan.
	return nil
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
	if err := file.Close(); err != nil {
		return err
	}
	return nil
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

func writeStateDomainChangeBinaryHeaderTo(w io.Writer, magic [8]byte, fromTxNum, toTxNum, count uint64) error {
	version := stateDomainChangeBinaryIndexVersion
	if magic == stateDomainChangeBinarySegmentMagic {
		version = stateDomainChangeBinarySegmentVersion
	}
	return writeStateDomainChangeBinaryHeaderToVersion(w, magic, fromTxNum, toTxNum, count, version)
}

func writeStateDomainChangeBinaryHeaderToVersion(w io.Writer, magic [8]byte, fromTxNum, toTxNum, count uint64, version uint32) error {
	var header [stateDomainChangeBinaryHeaderSize]byte
	copy(header[:8], magic[:])
	binary.BigEndian.PutUint32(header[8:12], version)
	binary.BigEndian.PutUint64(header[12:20], fromTxNum)
	binary.BigEndian.PutUint64(header[20:28], toTxNum)
	binary.BigEndian.PutUint64(header[28:36], count)
	_, err := w.Write(header[:])
	return err
}

func writeStateDomainChangeBinaryIndexEntryTo(w io.Writer, entry stateDomainChangeBinaryTxOffset) error {
	var raw [stateDomainChangeBinaryIndexEntrySize]byte
	putStateDomainChangeBinaryIndexEntry(&raw, entry)
	_, err := w.Write(raw[:])
	return err
}

func putStateDomainChangeBinaryIndexEntry(raw *[stateDomainChangeBinaryIndexEntrySize]byte, entry stateDomainChangeBinaryTxOffset) {
	binary.BigEndian.PutUint64(raw[0:8], entry.txNum)
	binary.BigEndian.PutUint64(raw[8:16], entry.offset)
	binary.BigEndian.PutUint64(raw[16:24], entry.recordIndex)
	binary.BigEndian.PutUint64(raw[24:32], entry.count)
}

func writeStateDomainChangeBinaryAccessorOffsetAt(file *os.File, index, offset uint64) error {
	if index > (math.MaxInt64-stateDomainChangeBinaryHeaderSize)/8 {
		return fmt.Errorf("snapshots: state-domain-change accessor index too large: %d", index)
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], offset)
	_, err := file.WriteAt(raw[:], int64(stateDomainChangeBinaryHeaderSize+index*8))
	return err
}

func writeStateDomainChangeBinaryAccessorEntryTo(w io.Writer, entry stateDomainChangeBinaryAccessorEntry) error {
	if len(entry.key) > math.MaxUint32 {
		return fmt.Errorf("snapshots: state-domain-change accessor key is too large: %d bytes", len(entry.key))
	}
	var head [4]byte
	binary.BigEndian.PutUint32(head[:], uint32(len(entry.key)))
	if _, err := w.Write(head[:]); err != nil {
		return err
	}
	if _, err := w.Write(entry.key); err != nil {
		return err
	}
	var ints [stateDomainChangeBinaryAccessorInts]byte
	binary.BigEndian.PutUint64(ints[0:8], entry.txNum)
	binary.BigEndian.PutUint64(ints[8:16], entry.seq)
	binary.BigEndian.PutUint64(ints[16:24], entry.offset)
	binary.BigEndian.PutUint64(ints[24:32], entry.recordIndex)
	_, err := w.Write(ints[:])
	return err
}

func writeZeroes(w io.Writer, n uint64) error {
	for n > 0 {
		chunk := uint64(len(stateDomainChangeBinaryZeroes))
		if n < chunk {
			chunk = n
		}
		if _, err := w.Write(stateDomainChangeBinaryZeroes[:chunk]); err != nil {
			return err
		}
		n -= chunk
	}
	return nil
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

	var accRaw *os.File
	var accStat os.FileInfo
	var accNormRel, accPhys string
	var accFP verifiedSnapshotFileFingerprint
	var accReader historySegmentReader
	var accSize uint64
	if header.version == stateDomainChangeBinaryVersionV6 || header.version == stateDomainChangeBinaryVersionV7 {
		accRef := SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
			FromTxNum: ref.FromTxNum, ToTxNum: ref.ToTxNum,
			AggregationSteps: ref.AggregationSteps, Path: stateDomainChangeBinaryAccessorPath(ref.Path),
		}
		var accErr error
		accRaw, accStat, accNormRel, accPhys, accFP, accErr = openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accRef, false)
		if accErr != nil {
			return nil, nil, accErr
		}
		var accHeader stateDomainChangeBinaryHeader
		accReader, accHeader, accSize, accErr = openStateDomainChangeBinaryAccessorFromFileContext(ctx, accRef, accRaw, accStat, cbCacheBlocks)
		if accErr != nil {
			return nil, nil, accErr
		}
		defer accReader.Close()
		if !isStateDomainChangeKeyAccessor(accHeader.version) {
			return nil, nil, fmt.Errorf("snapshots: key-oriented history accessor has version %d", accHeader.version)
		}
		if header.version == stateDomainChangeBinaryVersionV6 {
			if histReader, ok := reader.(*stateDomainChangeHistoryReader); ok {
				if err := histReader.attachV6Accessor(nonClosingHistorySegmentReader{accReader}, accSize); err != nil {
					return nil, nil, err
				}
			}
		} else if !isHistoryKeyClusteredAccessor(accHeader.version) {
			return nil, nil, fmt.Errorf("snapshots: key-clustered V7 history requires V13 accessor, got v%d", accHeader.version)
		}
	}

	txRanges, offset, err := readStateDomainChangeBinaryTxRangeTableAt(reader, logicalSize, ref, header)
	if err != nil {
		return nil, nil, err
	}
	changes := make([]*rawdb.StateDomainChange, 0, header.count)
	if header.version == stateDomainChangeBinaryVersionV7 {
		kc := unwrapHistoryKeyClusteredSegmentReader(reader)
		if kc == nil {
			return nil, nil, errors.New("snapshots: missing key-clustered V7 segment reader")
		}
		histReader, _ := reader.(*stateDomainChangeHistoryReader)
		if err := kc.IterateChronological(ctx, rootBinding.canonRoot, accReader, accSize, ref.FromTxNum, ref.ToTxNum, true, histReader, func(change *rawdb.StateDomainChange, _ uint32) (bool, error) {
			changes = append(changes, change)
			return true, nil
		}); err != nil {
			return nil, nil, err
		}
		if uint64(len(changes)) != header.count {
			return nil, nil, fmt.Errorf("snapshots: V7 segment %q yielded %d records, want %d", ref.Path, len(changes), header.count)
		}
	} else {
		for i := uint64(0); i < header.count; i++ {
			change, next, err := readStateDomainChangeBinaryRecordAtBoundedIndex(reader, offset, logicalSize, i)
			if err != nil {
				return nil, nil, fmt.Errorf("snapshots: decode state-domain-change binary record %d: %w", i, err)
			}
			changes = append(changes, change)
			offset = next
		}
		if offset != logicalSize {
			return nil, nil, fmt.Errorf("snapshots: state-domain-change binary segment %q has %d trailing bytes", ref.Path, logicalSize-offset)
		}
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
	if accRaw != nil {
		if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accNormRel); err != nil {
			return nil, nil, err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accNormRel); err != nil {
			return nil, nil, err
		}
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

// restoreStateDomainChangeBinarySegmentAuthenticated authenticates each binary
// history segment, index, and (for V6/V7) accessor ONCE on its open descriptor
// under rootBinding, streams both state-domain changes and explicit tx-range
// rows directly from those exact authenticated descriptors, and re-verifies
// open-file continuity and operation-wide root binding before returning.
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
	hasIndexRef := indexRef.Path != ""
	if hasIndexRef {
		if indexRef.Dataset != SegmentDatasetStateDomainChange || indexRef.Kind != SegmentInverted {
			return fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", indexRef.Path, indexRef.Dataset, indexRef.Kind)
		}
		if err := validateSegment(indexRef, indexRef.FromTxNum, indexRef.ToTxNum); err != nil {
			return err
		}
	} else if !hasAccessorRef || !accessorRef.SelfIndexed {
		return fmt.Errorf("snapshots: state-domain-change binary history %q missing required index companion", ref.Path)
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

	var (
		idxRaw      *os.File
		idxStat     os.FileInfo
		idxNormRel  string
		idxPhys     string
		idxFP       verifiedSnapshotFileFingerprint
		indexFile   historySegmentReader
		indexHeader stateDomainChangeBinaryHeader
	)
	if hasIndexRef {
		idxRaw, idxStat, idxNormRel, idxPhys, idxFP, err = openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, indexRef, requireChecksums)
		if err != nil {
			return err
		}
		indexFile, indexHeader, err = openStateDomainChangeBinaryIndexFromFileContext(ctx, indexRef, idxRaw, idxStat)
		if err != nil {
			return err
		}
		defer indexFile.Close()
		if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
		}
	}

	var accRaw *os.File
	var accStat os.FileInfo
	var accNormRel, accPhys string
	var accFP verifiedSnapshotFileFingerprint
	var accReader historySegmentReader
	var accHeader stateDomainChangeBinaryHeader
	var accSize uint64
	if segmentHeader.version == stateDomainChangeBinaryVersionV6 || segmentHeader.version == stateDomainChangeBinaryVersionV7 || !hasIndexRef {
		if !hasAccessorRef {
			accessorRef = SegmentRef{
				Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
				FromTxNum: ref.FromTxNum, ToTxNum: ref.ToTxNum,
				AggregationSteps: ref.AggregationSteps, Path: stateDomainChangeBinaryAccessorPath(ref.Path),
			}
		}
		var accErr error
		accRaw, accStat, accNormRel, accPhys, accFP, accErr = openAuthenticatedHistoryBinaryFileBoundContext(ctx, rootBinding, accessorRef, requireChecksums)
		if accErr != nil {
			return accErr
		}
		accReader, accHeader, accSize, accErr = openStateDomainChangeBinaryAccessorFromFileContext(ctx, accessorRef, accRaw, accStat, cbCacheBlocks)
		if accErr != nil {
			return accErr
		}
		defer accReader.Close()
		if !isStateDomainChangeKeyAccessor(accHeader.version) {
			return fmt.Errorf("snapshots: key-oriented history accessor has version %d", accHeader.version)
		}
		if segmentHeader.version == stateDomainChangeBinaryVersionV6 {
			if histReader, ok := segment.(*stateDomainChangeHistoryReader); ok {
				if err := histReader.attachV6Accessor(nonClosingHistorySegmentReader{accReader}, accSize); err != nil {
					return err
				}
			}
		}
	}

	if onChange != nil {
		if segmentHeader.version == stateDomainChangeBinaryVersionV7 {
			if !isHistoryKeyClusteredAccessor(accHeader.version) {
				return fmt.Errorf("snapshots: key-clustered V7 restore of %q requires V13 accessor, got v%d", ref.Path, accHeader.version)
			}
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
		} else if hasIndexRef {
			start, ok, err := stateDomainChangeBinaryIndexLowerBound(indexFile, indexHeader.count, fromTxNum)
			if err != nil {
				return err
			}
			if ok {
				stop := false
				for i := start; i < indexHeader.count && !stop; i++ {
					entry, err := readStateDomainChangeBinaryIndexEntryAt(indexFile, i)
					if err != nil {
						return err
					}
					if entry.txNum > toTxNum {
						break
					}
					offset := entry.offset
					for j := uint64(0); j < entry.count; j++ {
						change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, offset, segmentSize, entry.recordIndex+j)
						if err != nil {
							return err
						}
						if change.TxNum != entry.txNum {
							return fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
						}
						if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
							cont, err := onChange(cloneStateDomainChangeForSegment(change))
							if err != nil {
								return err
							}
							if !cont {
								stop = true
								break
							}
						}
						offset = nextOffset
					}
				}
			}
		} else {
			if segmentHeader.version != stateDomainChangeBinaryVersionV6 || !isHistoryTxAccessor(accHeader.version) || !isHistoryOffsetAccessor(accHeader.version) {
				return fmt.Errorf("snapshots: self-indexed restore of %q requires V6 history + V11/V12 accessor", ref.Path)
			}
			v7Header, err := decodeStateDomainChangeBinaryAccessorV7Header(accReader, accSize)
			if err != nil {
				return err
			}
			if v7Header.txRuns == nil {
				return fmt.Errorf("snapshots: self-indexed accessor %q missing GTTRUN11 table", accessorRef.Path)
			}
			locator := newHistoryAccessorOffsetResolver(accReader, v7Header)
			if err := v7Header.txRuns.IterateRange(fromTxNum, toTxNum, func(run historyTxRun) (bool, error) {
				offset, err := locator.Offset(run.first)
				if err != nil {
					return false, err
				}
				for j := uint64(0); j < uint64(run.count); j++ {
					change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, offset, segmentSize, uint64(run.first)+j)
					if err != nil {
						return false, err
					}
					if change.TxNum != run.tx {
						return false, fmt.Errorf("snapshots: state-domain-change binary txRun entry for tx %d read record tx %d", run.tx, change.TxNum)
					}
					if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
						cont, err := onChange(cloneStateDomainChangeForSegment(change))
						if err != nil || !cont {
							return cont, err
						}
					}
					offset = nextOffset
				}
				return true, nil
			}); err != nil {
				return err
			}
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
	if idxRaw != nil {
		if err := verifyAuthenticatedOpenFileUnchanged(idxRaw, idxStat, idxFP, indexRef.Path); err != nil {
			return err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, idxNormRel, idxPhys, idxStat, indexRef.Path); err != nil {
			return err
		}
	}
	if accRaw != nil {
		if err := verifyAuthenticatedOpenFileUnchanged(accRaw, accStat, accFP, accessorRef.Path); err != nil {
			return err
		}
		if err := verifyAuthenticatedSnapshotPathStillBound(rootBinding.canonRoot, accNormRel, accPhys, accStat, accessorRef.Path); err != nil {
			return err
		}
	}
	return nil
}

func readStateDomainChangeBinaryIndex(dir string, ref SegmentRef) ([]stateDomainChangeBinaryTxOffset, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentInverted {
		return nil, fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	if err := checkStateDomainChangeBinaryIndexChecksum(dir, ref); err != nil {
		return nil, err
	}
	reader, header, err := openStateDomainChangeBinaryIndexReader(dir, ref)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	index := make([]stateDomainChangeBinaryTxOffset, 0, header.count)
	for i := uint64(0); i < header.count; i++ {
		entry, err := readStateDomainChangeBinaryIndexEntryAt(reader, i)
		if err != nil {
			return nil, err
		}
		if entry.count == 0 {
			return nil, fmt.Errorf("snapshots: state-domain-change binary index %q entry %d has zero count", ref.Path, i)
		}
		if entry.txNum < ref.FromTxNum || entry.txNum > ref.ToTxNum {
			return nil, fmt.Errorf("snapshots: state-domain-change binary index %q tx %d outside range [%d,%d]", ref.Path, entry.txNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && entry.txNum <= index[i-1].txNum {
			return nil, fmt.Errorf("snapshots: state-domain-change binary index %q entries are not sorted", ref.Path)
		}
		index = append(index, entry)
	}
	return index, nil
}

func checkStateDomainChangeBinaryIndex(dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentInverted {
		return fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	raw, stat, canonRoot, normRel, physPath, fp, err := openAuthenticatedHistoryBinaryFileContext(context.Background(), dir, ref, false)
	if err != nil {
		return err
	}
	indexFile, header, err := openStateDomainChangeBinaryIndexFromFileContext(nil, ref, raw, stat)
	if err != nil {
		return err
	}
	defer indexFile.Close()

	var prev stateDomainChangeBinaryTxOffset
	for i := uint64(0); i < header.count; i++ {
		entry, err := readStateDomainChangeBinaryIndexEntryAt(indexFile, i)
		if err != nil {
			return err
		}
		if entry.count == 0 {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entry %d has zero count", ref.Path, i)
		}
		if entry.txNum < ref.FromTxNum || entry.txNum > ref.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q tx %d outside range [%d,%d]", ref.Path, entry.txNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && entry.txNum <= prev.txNum {
			return fmt.Errorf("snapshots: state-domain-change binary index %q entries are not sorted", ref.Path)
		}
		prev = entry
	}
	if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath, stat, ref.Path)
}

// checkStateDomainChangeBinaryIndexChecksum validates the immutable index
// object identity without walking its entry table. Companion coverage already
// consumes every entry and can enforce the structural invariants in that pass.
func checkStateDomainChangeBinaryIndexChecksum(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinaryIndexChecksumContext(context.Background(), dir, ref)
}

func checkStateDomainChangeBinaryIndexChecksumContext(ctx context.Context, dir string, ref SegmentRef) error {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentInverted {
		return fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	f, _, _, _, _, _, err := openAuthenticatedHistoryBinaryFileContext(ctx, dir, ref, false)
	if err != nil {
		return err
	}
	_ = f.Close()
	return nil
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
	reader, fileSize, header, err := openHistorySegmentFromFileContext(nil, dir, ref, raw, stat, cbCacheBlocks, true)
	if err != nil {
		return err
	}
	defer reader.Close()
	if header.version == stateDomainChangeBinaryVersionV7 {
		if err := checkHistoryKeyClusteredSegment(context.Background(), reader, ref); err != nil {
			return err
		}
		if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
			return err
		}
		return verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath, stat, ref.Path)
	}
	offset, err := validateStateDomainChangeBinaryTxRangeTableAt(reader, fileSize, ref, header)
	if err != nil {
		return err
	}
	if header.count > (math.MaxUint64-offset)/4 {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q count %d overflows size", ref.Path, header.count)
	}
	if minSize := offset + header.count*4; fileSize < minSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q logical size %d below record table size %d", ref.Path, fileSize, minSize)
	}
	var prevTxNum, prevSeq uint64
	for i := uint64(0); i < header.count; i++ {
		change, next, err := readStateDomainChangeBinaryRecordAtBoundedIndex(reader, offset, fileSize, i)
		if err != nil {
			return fmt.Errorf("snapshots: decode state-domain-change binary record %d: %w", i, err)
		}
		if change.TxNum < ref.FromTxNum || change.TxNum > ref.ToTxNum {
			return fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && (change.TxNum < prevTxNum || (change.TxNum == prevTxNum && change.Seq < prevSeq)) {
			return errors.New("snapshots: state-domain-change entries are not sorted")
		}
		prevTxNum = change.TxNum
		prevSeq = change.Seq
		offset = next
	}
	if offset != fileSize {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q has %d trailing bytes", ref.Path, fileSize-offset)
	}
	if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
		return err
	}
	return verifyAuthenticatedSnapshotPathStillBound(canonRoot, normRel, physPath, stat, ref.Path)
}

// checkStateDomainChangeBinarySegmentChecksum validates the immutable physical
// object identity without decoding its logical record stream. Callers which
// already cover every record (notably companion verification) can share this
// gate and avoid a second decompression pass.
func checkStateDomainChangeBinarySegmentChecksum(dir string, ref SegmentRef) error {
	return checkStateDomainChangeBinarySegmentChecksumContext(context.Background(), dir, ref)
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
	_ = f.Close()
	return nil
}

func readStateDomainChangeBinaryAccessor(dir string, ref SegmentRef) ([]stateDomainChangeBinaryAccessorEntry, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentAccessor {
		return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q is %s/%s, want state-domain-change/accessor", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	raw, stat, _, _, _, fp, err := openAuthenticatedHistoryBinaryFileContext(context.Background(), dir, ref, false)
	if err != nil {
		return nil, err
	}
	accessorFile, header, fileSize, err := openStateDomainChangeBinaryAccessorFromFileContext(nil, ref, raw, stat, cbCacheBlocks)
	if err != nil {
		return nil, err
	}
	defer accessorFile.Close()
	checkUnchanged := func(entries []stateDomainChangeBinaryAccessorEntry, readErr error) ([]stateDomainChangeBinaryAccessorEntry, error) {
		if readErr != nil {
			return nil, readErr
		}
		if err := verifyAuthenticatedOpenFileUnchanged(raw, stat, fp, ref.Path); err != nil {
			return nil, err
		}
		return entries, nil
	}
	if header.version == stateDomainChangeBinaryVersionV3 {
		return checkUnchanged(readStateDomainChangeBinaryAccessorV3Debug(dir, ref, accessorFile, fileSize, header))
	}
	if header.version == stateDomainChangeBinaryVersionV4 {
		return checkUnchanged(readStateDomainChangeBinaryAccessorV4Debug(dir, ref, accessorFile, fileSize, header))
	}
	if header.version == stateDomainChangeBinaryVersionV5 {
		return checkUnchanged(readStateDomainChangeBinaryAccessorV5Debug(dir, ref, accessorFile, fileSize, header))
	}
	if header.version == stateDomainChangeBinaryVersionV6 {
		return checkUnchanged(readStateDomainChangeBinaryAccessorV6Debug(accessorFile, fileSize))
	}
	if isStateDomainChangeFramedAccessor(header.version) {
		return checkUnchanged(readStateDomainChangeBinaryAccessorV7Debug(accessorFile, fileSize))
	}
	offsetTableLen := header.count * 8
	minOffset := uint64(stateDomainChangeBinaryHeaderSize) + offsetTableLen
	if fileSize < minOffset {
		return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q size %d below offset table size %d", ref.Path, fileSize, minOffset)
	}
	entries := make([]stateDomainChangeBinaryAccessorEntry, 0, header.count)
	var prevEntryOffset uint64
	var maxNext uint64
	for i := uint64(0); i < header.count; i++ {
		entryOffset, err := readStateDomainChangeBinaryAccessorEntryOffsetAt(accessorFile, i)
		if err != nil {
			return nil, err
		}
		if entryOffset < minOffset || entryOffset >= fileSize {
			return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q entry %d offset %d outside payload", ref.Path, i, entryOffset)
		}
		if i > 0 && entryOffset <= prevEntryOffset {
			return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q entry offsets are not strictly increasing", ref.Path)
		}
		entry, next, err := readStateDomainChangeBinaryAccessorEntryAtOffsetWithNextBounded(accessorFile, entryOffset, fileSize)
		if err != nil {
			return nil, err
		}
		if err := validateStateDomainChangeBinaryAccessorEntry(ref, entry, i); err != nil {
			return nil, err
		}
		if i > 0 {
			prev := entries[len(entries)-1]
			cmp := compareStateDomainChangeBinaryAccessorEntry(prev, entry)
			if cmp > 0 {
				return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q entries are not sorted", ref.Path)
			}
			if bytes.Equal(prev.key, entry.key) && entry.offset <= prev.offset {
				return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q offsets are not monotonic for key", ref.Path)
			}
		}
		entries = append(entries, entry)
		prevEntryOffset = entryOffset
		if next > maxNext {
			maxNext = next
		}
	}
	if header.count == 0 {
		if fileSize != uint64(stateDomainChangeBinaryHeaderSize) {
			return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q has %d trailing bytes", ref.Path, fileSize-uint64(stateDomainChangeBinaryHeaderSize))
		}
		return entries, nil
	}
	if maxNext != fileSize {
		return nil, fmt.Errorf("snapshots: state-domain-change binary accessor %q has trailing bytes after offset table entries", ref.Path)
	}
	return entries, nil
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
	_ = f.Close()
	return nil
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
	// Open strictly and authenticate physical checksum (when requested) on ONE
	// descriptor, then validate logical structure on that exact descriptor.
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
	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	if (header.version == stateDomainChangeBinaryVersionV3 || header.version == stateDomainChangeBinaryVersionV4 || header.version == stateDomainChangeBinaryVersionV5 || header.version == stateDomainChangeBinaryVersionV6 || header.version == stateDomainChangeBinaryVersionV7 || header.version == stateDomainChangeBinaryAccessorVersionV8 || isHistoryOffsetAccessor(header.version) || isHistoryKeyClusteredAccessor(header.version)) && fileSize > math.MaxInt64 {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q logical size %d exceeds int64", ref.Path, fileSize)
	}
	if header.version == stateDomainChangeBinaryVersionV3 {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV3(buffered, fileSize, header)
	}
	if header.version == stateDomainChangeBinaryVersionV4 {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV4(buffered, fileSize, header)
	}
	if header.version == stateDomainChangeBinaryVersionV5 {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV5(buffered, fileSize, header)
	}
	if header.version == stateDomainChangeBinaryVersionV6 {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV6(contextReaderAt{ctx: ctx, r: buffered}, fileSize)
	}
	if isStateDomainChangeFramedAccessor(header.version) {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV7(contextReaderAt{ctx: ctx, r: buffered}, fileSize)
	}
	if isHistoryKeyClusteredAccessor(header.version) {
		buffered := acquireStateDomainChangeAccessorValidationReader(accessorReader, fileSize)
		defer releaseStateDomainChangeAccessorValidationReader(&buffered)
		return checkStateDomainChangeBinaryAccessorV13(ctx, contextReaderAt{ctx: ctx, r: buffered}, fileSize)
	}

	offsetTableLen := header.count * 8
	minOffset := uint64(stateDomainChangeBinaryHeaderSize) + offsetTableLen
	if fileSize < minOffset {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q size %d below offset table size %d", ref.Path, fileSize, minOffset)
	}
	if header.count == 0 {
		if fileSize != uint64(stateDomainChangeBinaryHeaderSize) {
			return fmt.Errorf("snapshots: state-domain-change binary accessor %q has %d trailing bytes", ref.Path, fileSize-uint64(stateDomainChangeBinaryHeaderSize))
		}
		return nil
	}

	var prev stateDomainChangeBinaryAccessorEntry
	var prevOffset uint64
	var maxNext uint64
	for i := uint64(0); i < header.count; i++ {
		entryOffset, err := readStateDomainChangeBinaryAccessorEntryOffsetAt(accessorReader, i)
		if err != nil {
			return err
		}
		if entryOffset < minOffset || entryOffset >= fileSize {
			return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry %d offset %d outside payload", ref.Path, i, entryOffset)
		}
		if i > 0 && entryOffset <= prevOffset {
			return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry offsets are not strictly increasing", ref.Path)
		}
		entry, next, err := readStateDomainChangeBinaryAccessorEntryAtOffsetWithNextBounded(accessorReader, entryOffset, fileSize)
		if err != nil {
			return err
		}
		if err := validateStateDomainChangeBinaryAccessorEntry(ref, entry, i); err != nil {
			return err
		}
		if i > 0 {
			cmp := compareStateDomainChangeBinaryAccessorEntry(prev, entry)
			if cmp > 0 {
				return fmt.Errorf("snapshots: state-domain-change binary accessor %q entries are not sorted", ref.Path)
			}
			if bytes.Equal(prev.key, entry.key) && entry.offset <= prev.offset {
				return fmt.Errorf("snapshots: state-domain-change binary accessor %q offsets are not monotonic for key", ref.Path)
			}
		}
		prev = entry
		prevOffset = entryOffset
		if next > maxNext {
			maxNext = next
		}
	}
	if maxNext != fileSize {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q has trailing bytes after offset table entries", ref.Path)
	}
	return nil
}

func readStateDomainChangeBinarySegmentTxRange(dir string, ref SegmentRef, index []stateDomainChangeBinaryTxOffset, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	file, fileSize, _, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	var changes []*rawdb.StateDomainChange
	for _, entry := range index {
		if entry.txNum < fromTxNum || entry.txNum > toTxNum {
			continue
		}
		offset := entry.offset
		for i := uint64(0); i < entry.count; i++ {
			change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(file, offset, fileSize, entry.recordIndex+i)
			if err != nil {
				return nil, err
			}
			if change.TxNum < fromTxNum || change.TxNum > toTxNum {
				return nil, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
			}
			changes = append(changes, change)
			offset = nextOffset
		}
	}
	return changes, nil
}

func readStateDomainChangeBinarySegmentTxRangeByIndexFile(dir string, ref SegmentRef, indexRef SegmentRef, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	var changes []*rawdb.StateDomainChange
	err := iterateStateDomainChangeBinarySegmentTxRangeByIndexFile(dir, ref, indexRef, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
		changes = append(changes, change)
		return true, nil
	})
	return changes, err
}

func iterateStateDomainChangeBinarySegmentTxRangeByIndexFile(dir string, ref SegmentRef, indexRef SegmentRef, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if toTxNum < fromTxNum {
		return fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return err
	}
	segmentFile, segmentSize, _, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return err
	}
	defer segmentFile.Close()

	indexFile, indexHeader, err := openStateDomainChangeBinaryIndexReader(dir, indexRef)
	if err != nil {
		return err
	}
	defer indexFile.Close()
	if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}

	start, ok, err := stateDomainChangeBinaryIndexLowerBound(indexFile, indexHeader.count, fromTxNum)
	if err != nil || !ok {
		return err
	}
	for i := start; i < indexHeader.count; i++ {
		entry, err := readStateDomainChangeBinaryIndexEntryAt(indexFile, i)
		if err != nil {
			return err
		}
		if entry.txNum > toTxNum {
			return nil
		}
		offset := entry.offset
		for j := uint64(0); j < entry.count; j++ {
			change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, offset, segmentSize, entry.recordIndex+j)
			if err != nil {
				return err
			}
			if change.TxNum != entry.txNum {
				return fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
			}
			if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
				cont, err := fn(change)
				if err != nil || !cont {
					return err
				}
			}
			offset = nextOffset
		}
	}
	return nil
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
	segmentFile, segmentSize, segmentHeader, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return err
	}
	defer segmentFile.Close()
	if segmentHeader.version != stateDomainChangeBinaryVersionV6 && segmentHeader.version != stateDomainChangeBinaryVersionV7 {
		return fmt.Errorf("snapshots: self-indexed iteration for %q requires V6/V7 history, got v%d", ref.Path, segmentHeader.version)
	}

	accFile, accHeader, accSize, err := openStateDomainChangeBinaryAccessorReader(dir, accessorRef)
	if err != nil {
		return err
	}
	defer accFile.Close()
	if !isHistorySelfIndexedFormat(segmentHeader.version, accHeader.version) {
		return fmt.Errorf("snapshots: self-indexed iteration for %q requires V6+V11/V12 or V7+V13, got history v%d / accessor v%d", accessorRef.Path, segmentHeader.version, accHeader.version)
	}
	if accHeader.fromTxNum != ref.FromTxNum || accHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accHeader.fromTxNum, accHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if segmentHeader.version == stateDomainChangeBinaryVersionV7 {
		kc := unwrapHistoryKeyClusteredSegmentReader(segmentFile)
		if kc == nil {
			return errors.New("snapshots: missing key-clustered V7 segment reader")
		}
		histReader, _ := segmentFile.(*stateDomainChangeHistoryReader)
		return kc.IterateChronological(ctx, dir, accFile, accSize, fromTxNum, toTxNum, true, histReader, func(change *rawdb.StateDomainChange, _ uint32) (bool, error) {
			return fn(change)
		})
	}
	v7Header, err := decodeStateDomainChangeBinaryAccessorV7Header(accFile, accSize)
	if err != nil {
		return err
	}
	if v7Header.txRuns == nil {
		return fmt.Errorf("snapshots: self-indexed accessor %q missing GTTRUN11 table", accessorRef.Path)
	}
	locator := newHistoryAccessorOffsetResolver(accFile, v7Header)
	return v7Header.txRuns.IterateRange(fromTxNum, toTxNum, func(run historyTxRun) (bool, error) {
		if err := contextError(ctx); err != nil {
			return false, err
		}
		offset, err := locator.Offset(run.first)
		if err != nil {
			return false, err
		}
		for j := uint64(0); j < uint64(run.count); j++ {
			change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, offset, segmentSize, uint64(run.first)+j)
			if err != nil {
				return false, err
			}
			if change.TxNum != run.tx {
				return false, fmt.Errorf("snapshots: state-domain-change binary txRun entry for tx %d read record tx %d", run.tx, change.TxNum)
			}
			if change.TxNum >= fromTxNum && change.TxNum <= toTxNum {
				cont, err := fn(change)
				if err != nil || !cont {
					return cont, err
				}
			}
			offset = nextOffset
		}
		return true, nil
	})
}

func readStateDomainChangeBinaryTxRangeForBlockByIndexFile(dir string, ref SegmentRef, indexRef SegmentRef, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	return readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(context.Background(), dir, ref, indexRef, blockNum)
}

func readStateDomainChangeBinaryTxRangeForBlockByIndexFileContext(ctx context.Context, dir string, ref SegmentRef, indexRef SegmentRef, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	_, row, found, err := probeStateDomainChangeBinaryTxRangeForBlockContext(ctx, dir, ref, indexRef, blockNum)
	return row, found, err
}

// probeStateDomainChangeBinaryTxRangeForBlockContext opens one binary history
// segment once, extracts its inclusive [firstBlock, lastBlock] bounds from the
// fixed-width tx-range table (or legacy V1 index endpoints), and if blockNum
// lies inside those bounds resolves blockNum on the already-open reader without
// reopening the file.
func probeStateDomainChangeBinaryTxRangeForBlockContext(ctx context.Context, dir string, ref SegmentRef, indexRef SegmentRef, blockNum uint64) (stateTxRangeSegmentBounds, *rawdb.StateTxRange, bool, error) {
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
	if count > 0 {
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

	if indexRef.Path == "" {
		if segmentHeader.version >= stateDomainChangeBinaryVersionV2 {
			return stateTxRangeSegmentBounds{}, nil, false, nil
		}
		return stateTxRangeSegmentBounds{}, nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q missing required index", ref.Path)
	}
	indexFile, indexHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, indexRef)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	defer indexFile.Close()
	if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
		return stateTxRangeSegmentBounds{}, nil, false, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if indexHeader.count == 0 {
		return stateTxRangeSegmentBounds{}, nil, false, nil
	}
	indexReader := contextReaderAt{ctx: ctx, r: indexFile}
	bounds, err := readStateDomainChangeBinaryIndexBlockBounds(segmentFile, segmentSize, indexReader, indexHeader.count)
	if err != nil {
		return stateTxRangeSegmentBounds{}, nil, false, err
	}
	if !bounds.hasBlocks || blockNum < bounds.firstBlock || blockNum > bounds.lastBlock {
		return bounds, nil, false, nil
	}
	row, found, err := readStateDomainChangeBinaryTxRangeForBlockFromOpenIndex(segmentFile, segmentSize, indexReader, ref, indexHeader.count, blockNum)
	return bounds, row, found, err
}

func readStateDomainChangeBinaryIndexBlockBounds(segment io.ReaderAt, segmentSize uint64, index io.ReaderAt, count uint64) (stateTxRangeSegmentBounds, error) {
	if count == 0 {
		return stateTxRangeSegmentBounds{}, nil
	}
	firstEntry, err := readStateDomainChangeBinaryIndexEntryAt(index, 0)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	firstChange, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, firstEntry.offset, segmentSize, firstEntry.recordIndex)
	if err != nil {
		return stateTxRangeSegmentBounds{}, err
	}
	if firstChange.TxNum != firstEntry.txNum {
		return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", firstEntry.txNum, firstChange.TxNum)
	}
	lastBlock := firstChange.BlockNum
	if count > 1 {
		lastEntry, err := readStateDomainChangeBinaryIndexEntryAt(index, count-1)
		if err != nil {
			return stateTxRangeSegmentBounds{}, err
		}
		lastChange, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, lastEntry.offset, segmentSize, lastEntry.recordIndex)
		if err != nil {
			return stateTxRangeSegmentBounds{}, err
		}
		if lastChange.TxNum != lastEntry.txNum {
			return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", lastEntry.txNum, lastChange.TxNum)
		}
		lastBlock = lastChange.BlockNum
	}
	if lastBlock < firstChange.BlockNum {
		return stateTxRangeSegmentBounds{}, fmt.Errorf("snapshots: state-domain-change binary index block bounds inverted [%d,%d]", firstChange.BlockNum, lastBlock)
	}
	return stateTxRangeSegmentBounds{
		firstBlock: firstChange.BlockNum,
		lastBlock:  lastBlock,
		hasBlocks:  true,
	}, nil
}

func readStateDomainChangeBinaryTxRangeForBlockFromOpenIndex(segmentFile io.ReaderAt, segmentSize uint64, indexReader io.ReaderAt, ref SegmentRef, indexCount, blockNum uint64) (*rawdb.StateTxRange, bool, error) {
	start, ok, err := stateDomainChangeBinaryIndexBlockLowerBound(segmentFile, segmentSize, indexReader, indexCount, blockNum)
	if err != nil || !ok {
		return nil, ok, err
	}
	var derived *rawdb.StateTxRange
	for i := start; i < indexCount; i++ {
		entry, err := readStateDomainChangeBinaryIndexEntryAt(indexReader, i)
		if err != nil {
			return nil, false, err
		}
		offset := entry.offset
		for j := uint64(0); j < entry.count; j++ {
			change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, offset, segmentSize, entry.recordIndex+j)
			if err != nil {
				return nil, false, err
			}
			if change.TxNum != entry.txNum {
				return nil, false, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
			}
			if change.BlockNum > blockNum {
				if derived != nil {
					return derived, true, nil
				}
				return nil, false, nil
			}
			if change.BlockNum == blockNum {
				if derived == nil {
					derived = &rawdb.StateTxRange{
						BlockNum:   change.BlockNum,
						BlockHash:  change.BlockHash,
						BeginTxNum: change.TxNum,
						EndTxNum:   change.TxNum,
					}
				} else {
					if change.BlockHash != derived.BlockHash {
						return nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q has multiple hashes for block %d", ref.Path, blockNum)
					}
					if change.TxNum < derived.BeginTxNum {
						derived.BeginTxNum = change.TxNum
					}
					if change.TxNum > derived.EndTxNum {
						derived.EndTxNum = change.TxNum
					}
				}
			}
			offset = nextOffset
		}
	}
	if derived != nil {
		return derived, true, nil
	}
	return nil, false, nil
}

// iterateStateDomainChangeBinaryTxRangesByBlockRangeContext opens one binary
// history segment once, returns its block bounds, and streams all tx-range rows
// with blockNum in [fromBlock, toBlock] in ascending block order.
func iterateStateDomainChangeBinaryTxRangesByBlockRangeContext(ctx context.Context, dir string, ref SegmentRef, indexRef SegmentRef, fromBlock, toBlock uint64, fn func(*rawdb.StateTxRange) (bool, error)) (stateTxRangeSegmentBounds, bool, error) {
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
	if count > 0 {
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
			lastBlock:  lastRow.BlockNum,
			hasBlocks:  true,
		}
		if toBlock < bounds.firstBlock || fromBlock > bounds.lastBlock {
			return bounds, true, nil
		}
		// Binary search for the first table row with BlockNum >= fromBlock.
		low, high := uint64(0), count
		if fromBlock <= firstRow.BlockNum {
			low = 0
		} else {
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

	indexFile, indexHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, indexRef)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	defer indexFile.Close()
	if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
		return stateTxRangeSegmentBounds{}, false, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if indexHeader.count == 0 {
		return stateTxRangeSegmentBounds{}, true, nil
	}
	indexReader := contextReaderAt{ctx: ctx, r: indexFile}
	bounds, err := readStateDomainChangeBinaryIndexBlockBounds(segmentFile, segmentSize, indexReader, indexHeader.count)
	if err != nil {
		return stateTxRangeSegmentBounds{}, false, err
	}
	if !bounds.hasBlocks || toBlock < bounds.firstBlock || fromBlock > bounds.lastBlock {
		return bounds, true, nil
	}
	cont, err := iterateStateDomainChangeBinaryTxRangesFromOpenIndex(ctx, segmentFile, segmentSize, indexReader, ref, indexHeader.count, fromBlock, toBlock, fn)
	return bounds, cont, err
}

func iterateStateDomainChangeBinaryTxRangesFromOpenIndex(ctx context.Context, segmentFile io.ReaderAt, segmentSize uint64, indexReader io.ReaderAt, ref SegmentRef, indexCount, fromBlock, toBlock uint64, fn func(*rawdb.StateTxRange) (bool, error)) (bool, error) {
	start, ok, err := stateDomainChangeBinaryIndexBlockLowerBound(segmentFile, segmentSize, indexReader, indexCount, fromBlock)
	if err != nil || !ok {
		return true, err
	}
	var current *rawdb.StateTxRange
	for i := start; i < indexCount; i++ {
		if err := contextError(ctx); err != nil {
			return false, err
		}
		entry, err := readStateDomainChangeBinaryIndexEntryAt(indexReader, i)
		if err != nil {
			return false, err
		}
		offset := entry.offset
		for j := uint64(0); j < entry.count; j++ {
			change, nextOffset, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, offset, segmentSize, entry.recordIndex+j)
			if err != nil {
				return false, err
			}
			if change.TxNum != entry.txNum {
				return false, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
			}
			if change.BlockNum > toBlock {
				if current != nil {
					cont, err := fn(current)
					return cont, err
				}
				return true, nil
			}
			if change.BlockNum >= fromBlock {
				if current != nil && current.BlockNum != change.BlockNum {
					cont, err := fn(current)
					if err != nil || !cont {
						return cont, err
					}
					current = nil
				}
				if current == nil {
					current = &rawdb.StateTxRange{
						BlockNum:   change.BlockNum,
						BlockHash:  change.BlockHash,
						BeginTxNum: change.TxNum,
						EndTxNum:   change.TxNum,
					}
				} else {
					if change.BlockHash != current.BlockHash {
						return false, fmt.Errorf("snapshots: state-domain-change binary segment %q has multiple hashes for block %d", ref.Path, change.BlockNum)
					}
					if change.TxNum < current.BeginTxNum {
						current.BeginTxNum = change.TxNum
					}
					if change.TxNum > current.EndTxNum {
						current.EndTxNum = change.TxNum
					}
				}
			}
			offset = nextOffset
		}
	}
	if current != nil {
		return fn(current)
	}
	return true, nil
}

// readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext resolves the
// StateTxRange covering txNum inside one binary history segment using O(log B)
// lookup in its tx-range table (or V1 index fallback).
func readStateDomainChangeBinaryTxRangeForTxNumByIndexFileContext(ctx context.Context, dir string, ref SegmentRef, indexRef SegmentRef, txNum uint64) (*rawdb.StateTxRange, bool, error) {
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
	if count > 0 {
		return findStateDomainChangeBinaryTxRangeForTxNumOptional(segmentFile, segmentSize, ref, segmentHeader, txNum)
	}
	if indexRef.Path == "" {
		if segmentHeader.version >= stateDomainChangeBinaryVersionV2 {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("snapshots: state-domain-change binary segment %q missing required index", ref.Path)
	}
	indexFile, indexHeader, err := openStateDomainChangeBinaryIndexReaderContext(ctx, dir, indexRef)
	if err != nil {
		return nil, false, err
	}
	defer indexFile.Close()
	if indexHeader.fromTxNum != ref.FromTxNum || indexHeader.toTxNum != ref.ToTxNum {
		return nil, false, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", indexRef.Path, indexHeader.fromTxNum, indexHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if indexHeader.count == 0 {
		return nil, false, nil
	}
	indexReader := contextReaderAt{ctx: ctx, r: indexFile}
	pos, ok, err := stateDomainChangeBinaryIndexLowerBound(indexReader, indexHeader.count, txNum)
	if err != nil || !ok {
		return nil, false, err
	}
	entry, err := readStateDomainChangeBinaryIndexEntryAt(indexReader, pos)
	if err != nil {
		return nil, false, err
	}
	if entry.txNum != txNum {
		return nil, false, nil
	}
	change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, entry.offset, segmentSize, entry.recordIndex)
	if err != nil {
		return nil, false, err
	}
	if change.TxNum != entry.txNum {
		return nil, false, fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
	}
	return readStateDomainChangeBinaryTxRangeForBlockFromOpenIndex(segmentFile, segmentSize, indexReader, ref, indexHeader.count, change.BlockNum)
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

// iterateStateDomainChangeBinarySegmentByAccessorKeysFile opens one immutable
// history/accessor pair and resolves all requested keys against those shared
// readers. Dynamic-property archive reads routinely request more than one
// hundred keys, so reopening and reparsing the same compressed block directory
// once per key dominates the actual lookup work.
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
	accessorOwned := true
	defer func() {
		if accessorOwned {
			_ = accessorFile.Close()
		}
	}()
	if accessorHeader.fromTxNum != ref.FromTxNum || accessorHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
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
		if isStateDomainChangeKeyAccessor(accessorHeader.version) && !isHistoryKeyClusteredAccessor(accessorHeader.version) {
			if history, ok := sf.(*stateDomainChangeHistoryReader); ok {
				if err := history.attachV6Accessor(accessorFile, accessorSize); err != nil {
					_ = sf.Close()
					return nil, 0, err
				}
				accessorOwned = false
			}
		}
		if isStateDomainChangeFramedAccessor(accessorHeader.version) || isHistoryKeyClusteredAccessor(accessorHeader.version) {
			if err := verifyStateDomainChangeBinaryKeyDictionaryPair(sf, contextReaderAt{ctx: ctx, r: accessorFile}, accessorSize); err != nil {
				_ = sf.Close()
				return nil, 0, err
			}
		}
		segmentFile = sf
		segmentSize = ss
		segOpened = true
		return segmentFile, segmentSize, nil
	}

	if isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return iterateHistoryKeyClusteredByAccessorKeysLazyContext(ctx, openSegment, contextReaderAt{ctx: ctx, r: accessorFile}, accessorSize, lookupKeys, fromTxNum, toTxNum, fn)
	}
	if isStateDomainChangeFramedAccessor(accessorHeader.version) {
		return iterateStateDomainChangeBinarySegmentByAccessorV7KeysLazyContext(ctx, openSegment, contextReaderAt{ctx: ctx, r: accessorFile}, accessorSize, lookupKeys, fromTxNum, toTxNum, fn)
	}
	seg, segSize, err := openSegment()
	if err != nil {
		return err
	}
	for _, lookupKey := range lookupKeys {
		if err := ctx.Err(); err != nil {
			return err
		}
		cont := true
		err := iterateStateDomainChangeBinarySegmentByOpenAccessorKey(seg, segSize, contextReaderAt{ctx: ctx, r: accessorFile}, accessorHeader, accessorSize, lookupKey, fromTxNum, toTxNum, func(change *rawdb.StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			var err error
			cont, err = fn(lookupKey, change)
			return cont, err
		})
		if err != nil {
			return err
		}
		if !cont {
			continue
		}
	}
	return ctx.Err()
}

func iterateStateDomainChangeBinarySegmentByOpenAccessorKey(segmentFile io.ReaderAt, segmentSize uint64, accessorFile io.ReaderAt, accessorHeader stateDomainChangeBinaryHeader, accessorSize uint64, lookupKey []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if accessorHeader.version == stateDomainChangeBinaryVersionV3 {
		return iterateStateDomainChangeBinarySegmentByAccessorV3Key(segmentFile, segmentSize, accessorFile, accessorSize, accessorHeader, lookupKey, fromTxNum, toTxNum, fn)
	}
	if accessorHeader.version == stateDomainChangeBinaryVersionV4 {
		return iterateStateDomainChangeBinarySegmentByAccessorV4Key(segmentFile, segmentSize, accessorFile, accessorSize, accessorHeader, lookupKey, fromTxNum, toTxNum, fn)
	}
	if accessorHeader.version == stateDomainChangeBinaryVersionV5 {
		return iterateStateDomainChangeBinarySegmentByAccessorV5Key(segmentFile, segmentSize, accessorFile, accessorSize, accessorHeader, lookupKey, fromTxNum, toTxNum, fn)
	}
	if accessorHeader.version == stateDomainChangeBinaryVersionV6 {
		return iterateStateDomainChangeBinarySegmentByAccessorV6Key(segmentFile, segmentSize, accessorFile, accessorSize, lookupKey, fromTxNum, toTxNum, fn)
	}
	if isStateDomainChangeFramedAccessor(accessorHeader.version) {
		return iterateStateDomainChangeBinarySegmentByAccessorV7Key(segmentFile, segmentSize, accessorFile, accessorSize, lookupKey, fromTxNum, toTxNum, fn)
	}
	if isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return iterateHistoryKeyClusteredByAccessorKey(segmentFile, accessorFile, accessorSize, lookupKey, fromTxNum, toTxNum, fn)
	}

	start, ok, err := stateDomainChangeBinaryAccessorKeyTxLowerBound(accessorFile, accessorSize, accessorHeader.count, lookupKey, fromTxNum)
	if err != nil || !ok {
		return err
	}
	for i := uint64(start); i < accessorHeader.count; i++ {
		entry, err := readStateDomainChangeBinaryAccessorEntryAtBounded(accessorFile, i, accessorSize)
		if err != nil {
			return err
		}
		if !bytes.Equal(entry.key, lookupKey) {
			if bytes.Compare(entry.key, lookupKey) > 0 {
				return nil
			}
			continue
		}
		if entry.txNum < fromTxNum || entry.txNum > toTxNum {
			continue
		}
		change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segmentFile, entry.offset, segmentSize, entry.recordIndex)
		if err != nil {
			return err
		}
		if change.TxNum != entry.txNum || change.Seq != entry.seq {
			return fmt.Errorf("snapshots: state-domain-change accessor entry tx/seq [%d,%d] read record [%d,%d]", entry.txNum, entry.seq, change.TxNum, change.Seq)
		}
		if !bytes.Equal(stateDomainChangeBinaryAccessorKey(change), lookupKey) {
			return fmt.Errorf("snapshots: state-domain-change accessor key mismatch at offset %d", entry.offset)
		}
		cont, err := fn(change)
		if err != nil || !cont {
			return err
		}
	}
	return nil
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
	legacyDomainPrefixes func() [][]byte,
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
	accessorOwned := true
	defer func() {
		if accessorOwned {
			_ = accessorFile.Close()
		}
	}()
	if accessorHeader.fromTxNum != ref.FromTxNum || accessorHeader.toTxNum != ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", accessorRef.Path, accessorHeader.fromTxNum, accessorHeader.toTxNum, ref.FromTxNum, ref.ToTxNum)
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
		if isStateDomainChangeKeyAccessor(accessorHeader.version) && !isHistoryKeyClusteredAccessor(accessorHeader.version) {
			if history, ok := sf.(*stateDomainChangeHistoryReader); ok {
				if err := history.attachV6Accessor(accessorFile, accessorSize); err != nil {
					_ = sf.Close()
					return nil, 0, err
				}
				accessorOwned = false
			}
		}
		segmentFile = sf
		segmentSize = ss
		segOpened = true
		return segmentFile, segmentSize, nil
	}

	accessorReader := contextReaderAt{ctx: ctx, r: accessorFile}
	if isHistoryKeyClusteredAccessor(accessorHeader.version) {
		return iterateHistoryKeyClusteredByAccessorPrefixLazyContext(
			ctx, openSegment, accessorReader, accessorSize, lookupPrefix, fromTxNum, toTxNum, firstOnlyPerKey, skipAccessorKey, fn,
		)
	}

	seg, segSize, err := openSegment()
	if err != nil {
		return err
	}
	// Non-V13 prefix iterators treat a false callback return as stopping the
	// entire segment rather than advancing to the next key. When firstOnlyPerKey
	// is requested, continue across all keys in the segment so the caller's
	// earliest-per-key reducer never drops subsequent keys.
	emit := fn
	if firstOnlyPerKey {
		emit = func(change *rawdb.StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			_, err := fn(change)
			return err == nil, err
		}
	}

	// V3/V4/V5 accessors require a full 31-byte (flatDomain+owner+gen+domain)
	// prefix. When a multi-domain caller supplies a shorter 29/30-byte prefix,
	// fan out over the caller's per-domain 31-byte prefixes for V3-V5 only.
	if accessorHeader.version == stateDomainChangeBinaryVersionV3 ||
		accessorHeader.version == stateDomainChangeBinaryVersionV4 ||
		accessorHeader.version == stateDomainChangeBinaryVersionV5 {
		prefixes := [][]byte{lookupPrefix}
		if len(lookupPrefix) < 1+common.AccountIDLength+8+2 && legacyDomainPrefixes != nil {
			prefixes = legacyDomainPrefixes()
		}
		for _, pfx := range prefixes {
			if err := ctx.Err(); err != nil {
				return err
			}
			var iterErr error
			switch accessorHeader.version {
			case stateDomainChangeBinaryVersionV3:
				iterErr = iterateStateDomainChangeBinarySegmentByAccessorV3Prefix(seg, segSize, accessorReader, accessorSize, accessorHeader, pfx, fromTxNum, toTxNum, emit)
			case stateDomainChangeBinaryVersionV4:
				iterErr = iterateStateDomainChangeBinarySegmentByAccessorV4Prefix(seg, segSize, accessorReader, accessorSize, accessorHeader, pfx, fromTxNum, toTxNum, emit)
			case stateDomainChangeBinaryVersionV5:
				iterErr = iterateStateDomainChangeBinarySegmentByAccessorV5Prefix(seg, segSize, accessorReader, accessorSize, accessorHeader, pfx, fromTxNum, toTxNum, emit)
			}
			if iterErr != nil {
				return iterErr
			}
		}
		return nil
	}
	if accessorHeader.version == stateDomainChangeBinaryVersionV6 {
		return iterateStateDomainChangeBinarySegmentByAccessorV6Prefix(seg, segSize, accessorReader, accessorSize, lookupPrefix, fromTxNum, toTxNum, emit)
	}
	if isStateDomainChangeFramedAccessor(accessorHeader.version) {
		return iterateStateDomainChangeBinarySegmentByAccessorV7Prefix(seg, segSize, accessorReader, accessorSize, lookupPrefix, fromTxNum, toTxNum, emit)
	}

	start, ok, err := stateDomainChangeBinaryAccessorLowerBound(accessorReader, accessorSize, accessorHeader.count, lookupPrefix)
	if err != nil || !ok {
		return err
	}
	for i := uint64(start); i < accessorHeader.count; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry, err := readStateDomainChangeBinaryAccessorEntryAtBounded(accessorReader, i, accessorSize)
		if err != nil {
			return err
		}
		if !bytes.HasPrefix(entry.key, lookupPrefix) {
			return nil
		}
		if entry.txNum < fromTxNum || entry.txNum > toTxNum {
			continue
		}
		if skipAccessorKey != nil && skipAccessorKey(entry.key) {
			continue
		}
		change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(seg, entry.offset, segSize, entry.recordIndex)
		if err != nil {
			return err
		}
		if change.TxNum != entry.txNum || change.Seq != entry.seq {
			return fmt.Errorf("snapshots: state-domain-change accessor entry tx/seq [%d,%d] read record [%d,%d]", entry.txNum, entry.seq, change.TxNum, change.Seq)
		}
		if !bytes.HasPrefix(stateDomainChangeBinaryAccessorKey(change), lookupPrefix) {
			return fmt.Errorf("snapshots: state-domain-change accessor prefix mismatch at offset %d", entry.offset)
		}
		cont, err := emit(change)
		if err != nil || !cont {
			return err
		}
	}
	return nil
}

func readStateDomainChangeBinarySegmentByAccessorEntries(dir string, ref SegmentRef, accessor []stateDomainChangeBinaryAccessorEntry, lookupKey []byte, fromTxNum, toTxNum uint64) ([]*rawdb.StateDomainChange, error) {
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	if len(lookupKey) == 0 {
		return nil, errors.New("snapshots: empty state-domain-change accessor lookup key")
	}
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentHistory {
		return nil, fmt.Errorf("snapshots: state-domain-change binary segment %q is %s/%s, want state-domain-change/history", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, err
	}
	file, fileSize, _, err := openHistorySegmentForRead(dir, ref)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	start := sort.Search(len(accessor), func(i int) bool {
		return bytes.Compare(accessor[i].key, lookupKey) >= 0
	})
	var changes []*rawdb.StateDomainChange
	for i := start; i < len(accessor) && bytes.Equal(accessor[i].key, lookupKey); i++ {
		entry := accessor[i]
		if entry.txNum < fromTxNum || entry.txNum > toTxNum {
			continue
		}
		change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(file, entry.offset, fileSize, entry.recordIndex)
		if err != nil {
			return nil, err
		}
		if change.TxNum != entry.txNum || change.Seq != entry.seq {
			return nil, fmt.Errorf("snapshots: state-domain-change accessor entry tx/seq [%d,%d] read record [%d,%d]", entry.txNum, entry.seq, change.TxNum, change.Seq)
		}
		if !bytes.Equal(stateDomainChangeBinaryAccessorKey(change), lookupKey) {
			return nil, fmt.Errorf("snapshots: state-domain-change accessor key mismatch at offset %d", entry.offset)
		}
		changes = append(changes, change)
	}
	return changes, nil
}

func encodeStateDomainChangeBinarySegment(fromTxNum, toTxNum uint64, changes []*rawdb.StateDomainChange, txRangeSets ...[]*rawdb.StateTxRange) ([]byte, []stateDomainChangeBinaryTxOffset, []stateDomainChangeBinaryAccessorEntry, error) {
	if toTxNum < fromTxNum {
		return nil, nil, nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	txRanges, err := normalizeStateTxRangesForBinary(fromTxNum, toTxNum, changes, firstStateTxRangeSet(txRangeSets))
	if err != nil {
		return nil, nil, nil, err
	}
	var buf bytes.Buffer
	writeStateDomainChangeBinaryHeaderVersion(&buf, stateDomainChangeBinarySegmentMagic, fromTxNum, toTxNum, uint64(len(changes)), stateDomainChangeBinaryVersionV5)
	if err := writeStateDomainChangeBinaryTxRangeTable(&buf, txRanges); err != nil {
		return nil, nil, nil, err
	}

	index := make([]stateDomainChangeBinaryTxOffset, 0)
	accessor := make([]stateDomainChangeBinaryAccessorEntry, 0, len(changes))
	for i, change := range changes {
		if change.TxNum < fromTxNum || change.TxNum > toTxNum {
			return nil, nil, nil, fmt.Errorf("snapshots: state-domain-change tx %d outside segment range [%d,%d]", change.TxNum, fromTxNum, toTxNum)
		}
		payload, err := encodeStateDomainChangeRecordV5(change)
		if err != nil {
			return nil, nil, nil, err
		}
		if len(payload) > math.MaxUint32 {
			return nil, nil, nil, fmt.Errorf("snapshots: state-domain-change record %d is too large: %d bytes", i, len(payload))
		}
		offset := uint64(buf.Len())
		writeUint32(&buf, uint32(len(payload)))
		buf.Write(payload)
		accessor = append(accessor, stateDomainChangeBinaryAccessorEntry{
			key:         stateDomainChangeBinaryAccessorKey(change),
			txNum:       change.TxNum,
			seq:         uint64(i) + 1,
			offset:      offset,
			recordIndex: uint64(i),
		})
		if len(index) == 0 || index[len(index)-1].txNum != change.TxNum {
			index = append(index, stateDomainChangeBinaryTxOffset{
				txNum:       change.TxNum,
				offset:      offset,
				recordIndex: uint64(i),
				count:       1,
			})
			continue
		}
		index[len(index)-1].count++
	}
	return buf.Bytes(), index, accessor, nil
}

func writeStateDomainChangeBinaryTxRangeTable(w io.Writer, txRanges []*rawdb.StateTxRange) error {
	if uint64(len(txRanges)) > math.MaxUint64/stateDomainChangeBinaryTxRangeSize {
		return fmt.Errorf("snapshots: state-domain-change tx range count %d overflows size", len(txRanges))
	}
	if err := writeStateDomainChangeBinaryTxRangeCount(w, uint64(len(txRanges))); err != nil {
		return err
	}
	var raw [stateDomainChangeBinaryTxRangeSize]byte
	for i, row := range txRanges {
		if row == nil {
			return fmt.Errorf("snapshots: nil state tx range entry %d", i)
		}
		if err := putStateDomainChangeBinaryTxRangeEntry(&raw, row); err != nil {
			return err
		}
		if _, err := w.Write(raw[:]); err != nil {
			return err
		}
	}
	return nil
}

func writeStateDomainChangeBinaryTxRangeCount(w io.Writer, count uint64) error {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], count)
	_, err := w.Write(raw[:])
	return err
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

func decodeStateDomainChangeBinaryTxRangeTable(ref SegmentRef, header stateDomainChangeBinaryHeader, data []byte) ([]*rawdb.StateTxRange, []byte, error) {
	if header.version == stateDomainChangeBinaryVersionV1 {
		return nil, data, nil
	}
	if header.version != stateDomainChangeBinaryVersionV2 && header.version != stateDomainChangeBinaryVersionV5 && header.version != stateDomainChangeBinaryVersionV6 {
		return nil, nil, fmt.Errorf("snapshots: unsupported state-domain-change binary version %d", header.version)
	}
	if header.version == stateDomainChangeBinaryVersionV6 {
		if len(data) < stateDomainChangeBinaryV6DictionaryCommitmentSize {
			return nil, nil, io.ErrUnexpectedEOF
		}
		data = data[stateDomainChangeBinaryV6DictionaryCommitmentSize:]
	}
	if len(data) < 8 {
		return nil, nil, io.ErrUnexpectedEOF
	}
	count := binary.BigEndian.Uint64(data[:8])
	payload := data[8:]
	if count > uint64(len(payload))/stateDomainChangeBinaryTxRangeSize {
		return nil, nil, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range count %d exceeds payload size %d", ref.Path, count, len(payload))
	}
	txRanges := make([]*rawdb.StateTxRange, 0, count)
	for i := uint64(0); i < count; i++ {
		raw := payload[:stateDomainChangeBinaryTxRangeSize]
		row := decodeStateDomainChangeBinaryTxRange(raw)
		if err := validateStateDomainChangeBinaryTxRange(ref, row, i, txRanges); err != nil {
			return nil, nil, err
		}
		txRanges = append(txRanges, row)
		payload = payload[stateDomainChangeBinaryTxRangeSize:]
	}
	return txRanges, payload, nil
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

func stateDomainChangeBinaryTxRangeTableBoundsAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader) (uint64, uint64, error) {
	if header.version == stateDomainChangeBinaryVersionV1 {
		return 0, stateDomainChangeBinaryHeaderSize, nil
	}
	if header.version != stateDomainChangeBinaryVersionV2 && header.version != stateDomainChangeBinaryVersionV5 && header.version != stateDomainChangeBinaryVersionV6 && header.version != stateDomainChangeBinaryVersionV7 {
		return 0, 0, fmt.Errorf("snapshots: unsupported state-domain-change binary version %d", header.version)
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
	start := uint64(stateDomainChangeBinaryHeaderSize)
	if version == stateDomainChangeBinaryVersionV6 {
		start += stateDomainChangeBinaryV6DictionaryCommitmentSize
	}
	return start
}

// findStateDomainChangeBinaryTxRangeForBlock performs a point lookup in the
// fixed-width, block-sorted tx-range table. Snapshot creation and remote
// bootstrap validate table ordering before the manifest becomes usable, so the
// archive read path can avoid decoding every block range for one lookup.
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

// findStateDomainChangeBinaryTxRangeForTxNum resolves the block-level context
// omitted by v5 records. StateTxRange is monotonic in both block and global
// txNum order, so a point read needs O(log blocks-per-segment) fixed-width reads.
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
	var err error
	if compressed, ok := r.(*compressedBlockReader); ok {
		_, err = compressed.ReadAt(raw[:], int64(offset))
	} else {
		_, err = r.ReadAt(raw[:], int64(offset))
	}
	if err != nil {
		return err
	}
	decodeStateDomainChangeBinaryTxRangeInto(row, raw[:])
	if err := validateStateDomainChangeBinaryTxRange(ref, row, index, nil); err != nil {
		return err
	}
	return nil
}

func validateStateDomainChangeBinaryTxRangeTableAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader) (uint64, error) {
	return iterateStateDomainChangeBinaryTxRangeTableAt(r, fileSize, ref, header, nil)
}

// iterateStateDomainChangeBinaryTxRangeTableAt validates the fixed-width range
// table and streams rows to fn. It keeps only the preceding block number, so
// archive restore never needs a resident []StateTxRange for a whole segment.
func iterateStateDomainChangeBinaryTxRangeTableAt(r io.ReaderAt, fileSize uint64, ref SegmentRef, header stateDomainChangeBinaryHeader, fn func(*rawdb.StateTxRange) (bool, error)) (uint64, error) {
	count, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(r, fileSize, ref, header)
	if err != nil {
		return 0, err
	}
	if payloadOffset > math.MaxInt64 {
		return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range table exceeds int64", ref.Path)
	}
	var previousBlock uint64
	for i := uint64(0); i < count; i++ {
		offset := stateDomainChangeBinaryTxRangeTableStart(header.version) + 8 + i*stateDomainChangeBinaryTxRangeSize
		var raw [stateDomainChangeBinaryTxRangeSize]byte
		if _, err := r.ReadAt(raw[:], int64(offset)); err != nil {
			return 0, err
		}
		row := decodeStateDomainChangeBinaryTxRange(raw[:])
		if row.EndTxNum < row.BeginTxNum {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d is inverted", ref.Path, row.BlockNum)
		}
		if row.EndTxNum < ref.FromTxNum || row.BeginTxNum > ref.ToTxNum {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx range for block %d outside range [%d,%d]", ref.Path, row.BlockNum, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && row.BlockNum <= previousBlock {
			return 0, fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
		}
		previousBlock = row.BlockNum
		if fn != nil {
			cont, err := fn(row)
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

// iterateStateDomainChangeBinaryTxRanges opens a binary history segment and
// streams its explicit block-to-tx-range table. Blocks with no state changes
// still need these rows restored during snapshot bootstrap.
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
	if len(previous) > 0 && row.BlockNum <= previous[len(previous)-1].BlockNum {
		return fmt.Errorf("snapshots: state-domain-change binary segment %q tx ranges are not sorted", ref.Path)
	}
	return nil
}

func encodeStateDomainChangeBinaryIndex(fromTxNum, toTxNum uint64, index []stateDomainChangeBinaryTxOffset) ([]byte, error) {
	if toTxNum < fromTxNum {
		return nil, fmt.Errorf("snapshots: state-domain-change range [%d,%d] is inverted", fromTxNum, toTxNum)
	}
	var buf bytes.Buffer
	writeStateDomainChangeBinaryHeaderVersion(&buf, stateDomainChangeBinaryIndexMagic, fromTxNum, toTxNum, uint64(len(index)), stateDomainChangeBinaryIndexVersion)
	for i, entry := range index {
		if entry.count == 0 {
			return nil, fmt.Errorf("snapshots: state-domain-change index entry %d has zero count", i)
		}
		if entry.txNum < fromTxNum || entry.txNum > toTxNum {
			return nil, fmt.Errorf("snapshots: state-domain-change index tx %d outside segment range [%d,%d]", entry.txNum, fromTxNum, toTxNum)
		}
		if i > 0 && entry.txNum <= index[i-1].txNum {
			return nil, errors.New("snapshots: state-domain-change index entries are not sorted")
		}
		writeUint64(&buf, entry.txNum)
		writeUint64(&buf, entry.offset)
		writeUint64(&buf, entry.recordIndex)
		writeUint64(&buf, entry.count)
	}
	return buf.Bytes(), nil
}

func encodeStateDomainChangeBinaryAccessor(fromTxNum, toTxNum uint64, entries []stateDomainChangeBinaryAccessorEntry) ([]byte, error) {
	return encodeStateDomainChangeBinaryAccessorV5(fromTxNum, toTxNum, entries)
}

func decodeStateDomainChangeBinaryHeader(data []byte, magic [8]byte) (stateDomainChangeBinaryHeader, []byte, error) {
	if len(data) < stateDomainChangeBinaryHeaderSize {
		return stateDomainChangeBinaryHeader{}, nil, fmt.Errorf("snapshots: state-domain-change binary file is too small: %d bytes", len(data))
	}
	if !bytes.Equal(data[:8], magic[:]) {
		return stateDomainChangeBinaryHeader{}, nil, errors.New("snapshots: invalid state-domain-change binary magic")
	}
	version := binary.BigEndian.Uint32(data[8:12])
	if version != stateDomainChangeBinaryVersionV1 && version != stateDomainChangeBinaryVersionV2 && version != stateDomainChangeBinaryVersionV3 && version != stateDomainChangeBinaryVersionV4 && version != stateDomainChangeBinaryVersionV5 && version != stateDomainChangeBinaryVersionV6 && version != stateDomainChangeBinaryVersionV7 && !(version == 8 && (magic == stateDomainChangeBinaryIndexMagic || magic == stateDomainChangeBinaryAccessorMagic)) && !((isHistoryOffsetAccessor(version) || isHistoryKeyClusteredAccessor(version)) && magic == stateDomainChangeBinaryAccessorMagic) {
		return stateDomainChangeBinaryHeader{}, nil, fmt.Errorf("snapshots: unsupported state-domain-change binary version %d", version)
	}
	return stateDomainChangeBinaryHeader{
		version:   version,
		fromTxNum: binary.BigEndian.Uint64(data[12:20]),
		toTxNum:   binary.BigEndian.Uint64(data[20:28]),
		count:     binary.BigEndian.Uint64(data[28:36]),
	}, data[stateDomainChangeBinaryHeaderSize:], nil
}

func writeStateDomainChangeBinaryHeader(buf *bytes.Buffer, magic [8]byte, fromTxNum, toTxNum, count uint64) {
	version := stateDomainChangeBinaryIndexVersion
	if magic == stateDomainChangeBinarySegmentMagic {
		version = stateDomainChangeBinarySegmentVersion
	}
	writeStateDomainChangeBinaryHeaderVersion(buf, magic, fromTxNum, toTxNum, count, version)
}

func writeStateDomainChangeBinaryHeaderVersion(buf *bytes.Buffer, magic [8]byte, fromTxNum, toTxNum, count uint64, version uint32) {
	buf.Write(magic[:])
	writeUint32(buf, version)
	writeUint64(buf, fromTxNum)
	writeUint64(buf, toTxNum)
	writeUint64(buf, count)
}

func readStateDomainChangeBinaryHeaderAt(r io.ReaderAt, magic [8]byte) (stateDomainChangeBinaryHeader, error) {
	header := make([]byte, stateDomainChangeBinaryHeaderSize)
	if _, err := r.ReadAt(header, 0); err != nil {
		return stateDomainChangeBinaryHeader{}, err
	}
	decoded, _, err := decodeStateDomainChangeBinaryHeader(header, magic)
	return decoded, err
}

// historySegmentReader is the io.ReaderAt + Closer a read path uses for a
// (possibly compressed) state-domain-change .seg. *os.File satisfies it for
// legacy segments; *compressedBlockReader satisfies it for compressed ones.
type historySegmentReader interface {
	io.ReaderAt
	io.Closer
}

type stateDomainChangeBinaryV6KeyResolver interface {
	v6Key(keyID uint32) ([]byte, error)
}

// stateDomainChangeHistoryReader retains the segment header and a one-row
// StateTxRange cache. Sequential archive scans therefore restore block context
// with one fixed-width table read per block, while random accessor reads fall
// back to a logarithmic table lookup. The mutex keeps a shared reader race-safe.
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
	v6Accessor  historySegmentReader
	v6Size      uint64
	v6Header    stateDomainChangeBinaryAccessorV6Header
	v6Ready     bool
	v6KeyCache  map[int][]stateDomainChangeBinaryAccessorV6Record
	v6CacheFIFO []int
}

func (r *stateDomainChangeHistoryReader) ReadAt(p []byte, off int64) (int, error) {
	return (contextReaderAt{ctx: r.ctx, r: r.historySegmentReader}).ReadAt(p, off)
}

func (r *stateDomainChangeHistoryReader) Close() error {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	var accessorErr error
	if r.v6Accessor != nil {
		accessorErr = r.v6Accessor.Close()
		r.v6Accessor = nil
	}
	segmentErr := r.historySegmentReader.Close()
	if segmentErr != nil {
		return segmentErr
	}
	return accessorErr
}

func (r *stateDomainChangeHistoryReader) v6Key(keyID uint32) ([]byte, error) {
	if r != nil {
		if err := contextError(r.ctx); err != nil {
			return nil, err
		}
	}
	if r == nil || r.header.version != stateDomainChangeBinaryVersionV6 {
		return nil, errors.New("snapshots: V6 key requested from non-V6 history reader")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.v6Accessor == nil {
		accessorRef := SegmentRef{
			Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
			FromTxNum: r.ref.FromTxNum, ToTxNum: r.ref.ToTxNum,
			AggregationSteps: r.ref.AggregationSteps, Path: stateDomainChangeBinaryAccessorPath(r.ref.Path),
		}
		accessor, header, size, err := openStateDomainChangeBinaryAccessorReader(r.dir, accessorRef)
		if err != nil {
			return nil, err
		}
		if !isStateDomainChangeKeyAccessor(header.version) {
			_ = accessor.Close()
			return nil, fmt.Errorf("snapshots: key-oriented history accessor has version %d", header.version)
		}
		r.v6Accessor, r.v6Size = accessor, size
	}
	if !r.v6Ready {
		v6Header, err := decodeStateDomainChangeBinaryAccessorKeyHeader(r.v6Accessor, r.v6Size)
		if err != nil {
			return nil, err
		}
		segmentDigest, err := readStateDomainChangeBinaryV6DictionaryCommitment(r.historySegmentReader)
		if err != nil {
			return nil, err
		}
		if segmentDigest != v6Header.dictionaryDigest {
			return nil, errors.New("snapshots: V6 history/accessor dictionary commitment mismatch")
		}
		r.v6Header = v6Header
		r.v6Ready = true
		r.v6KeyCache = make(map[int][]stateDomainChangeBinaryAccessorV6Record)
	}
	if uint64(keyID) >= r.v6Header.keyCount {
		return nil, errors.New("snapshots: V6 accessor key id outside dictionary")
	}
	blockIndex := int(keyID / stateDomainChangeBinaryAccessorV6BlockKeys)
	records, ok := r.v6KeyCache[blockIndex]
	if !ok {
		block, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r.v6Accessor, r.v6Header, uint64(blockIndex))
		if err != nil {
			return nil, err
		}
		records, err = stateDomainChangeBinaryAccessorV6ReadBlock(r.v6Accessor, r.v6Size, r.v6Header, block, uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys))
		if err != nil {
			return nil, err
		}
		if len(r.v6CacheFIFO) >= stateDomainChangeV6DictionaryCacheBlocks {
			delete(r.v6KeyCache, r.v6CacheFIFO[0])
			r.v6CacheFIFO = r.v6CacheFIFO[1:]
		}
		r.v6KeyCache[blockIndex] = records
		r.v6CacheFIFO = append(r.v6CacheFIFO, blockIndex)
	}
	within := int(keyID % stateDomainChangeBinaryAccessorV6BlockKeys)
	if within >= len(records) {
		return nil, errors.New("snapshots: V6 accessor key id outside block")
	}
	return records[within].key, nil
}

// prepareV6AccessorContext is restricted to a new, unpublished reader. It
// performs all yielding I/O before storing raw readers used under r.mu.
func (r *stateDomainChangeHistoryReader) prepareV6AccessorContext(ctx context.Context) error {
	ref := SegmentRef{Dataset: SegmentDatasetStateDomainChange, Kind: SegmentAccessor,
		FromTxNum: r.ref.FromTxNum, ToTxNum: r.ref.ToTxNum, AggregationSteps: r.ref.AggregationSteps,
		Path: stateDomainChangeBinaryAccessorPath(r.ref.Path)}
	accessor, header, size, err := openStateDomainChangeBinaryAccessorReaderContext(ctx, r.dir, ref)
	if err != nil {
		return err
	}
	fail := func(err error) error { _ = accessor.Close(); return err }
	if !isStateDomainChangeKeyAccessor(header.version) {
		return fail(fmt.Errorf("snapshots: key-oriented history accessor has version %d", header.version))
	}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(contextReaderAt{ctx: ctx, r: accessor}, size)
	if err != nil {
		return fail(err)
	}
	digest, err := readStateDomainChangeBinaryV6DictionaryCommitment(contextReaderAt{ctx: ctx, r: r.historySegmentReader})
	if err != nil {
		return fail(err)
	}
	if digest != h.dictionaryDigest {
		return fail(errors.New("snapshots: V6 history/accessor dictionary commitment mismatch"))
	}
	r.v6Accessor, r.v6Size, r.v6Header, r.v6Ready = accessor, size, h, true
	r.v6KeyCache = make(map[int][]stateDomainChangeBinaryAccessorV6Record)
	return nil
}

func (r *stateDomainChangeHistoryReader) attachV6Accessor(accessor historySegmentReader, size uint64) error {
	if r == nil || accessor == nil || r.header.version != stateDomainChangeBinaryVersionV6 {
		return errors.New("snapshots: invalid V6 history/accessor attachment")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.v6Accessor != nil {
		return errors.New("snapshots: V6 history accessor is already attached")
	}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(accessor, size)
	if err != nil {
		return err
	}
	digest, err := readStateDomainChangeBinaryV6DictionaryCommitment(r.historySegmentReader)
	if err != nil {
		return err
	}
	if digest != h.dictionaryDigest {
		return errors.New("snapshots: V6 history/accessor dictionary commitment mismatch")
	}
	r.v6Accessor, r.v6Size, r.v6Header, r.v6Ready = accessor, size, h, true
	r.v6KeyCache = make(map[int][]stateDomainChangeBinaryAccessorV6Record)
	return nil
}

// stateDomainChangeTxRangeCursor is the compaction-only, single-threaded
// counterpart of stateDomainChangeHistoryReader.txRangeForTxNum. It reuses two
// fixed rows and reads the independent range stream directly, avoiding a mutex
// and one heap object for every block crossed by a sequential record scan.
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
	// The dominant path is a forward record scan. Advance one table row before
	// falling back to binary search so each new block costs one small ReadAt.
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

// openHistorySegmentForRead opens a state-domain-change history .seg for reading
// records at uncompressed offsets. A legacy segment (magic gtsdcseg) is served
// straight from the file; a compressed segment (magic gtcblk01) is served through
// the block codec's ReadAt over its uncompressed logical bytes. Either way the
// returned reader and logicalSize address records at the SAME offsets the .idx /
// .kv accessors store, so downstream readers are identical for both formats.
func openHistorySegmentForRead(dir string, ref SegmentRef) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimit(dir, ref, cbCacheBlocks)
}

// openHistorySegmentForSequentialRead is the Erigon-style single-pass view:
// scans retain one decompressed block and recycle it at the next block, while
// the regular opener keeps its larger MRU for keyed and binary-search reads.
func openHistorySegmentForSequentialRead(dir string, ref SegmentRef) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimit(dir, ref, 1)
}

func openHistorySegmentForReadWithCacheLimit(dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadWithCacheLimitContext(nil, dir, ref, compressedCacheLimit)
}

func openHistorySegmentForReadWithCacheLimitContext(ctx context.Context, dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	return openHistorySegmentForReadContext(ctx, dir, ref, compressedCacheLimit, true)
}

// Exact-key batches attach their manifest-validated accessor explicitly. Other
// maintenance readers prepare it here, before entering the record-reader mutex.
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
// error paths and builds the logical segment reader directly on that open
// descriptor without reopening ref.Path from disk.
func openHistorySegmentFromFileContext(ctx context.Context, dir string, ref SegmentRef, file *os.File, stat os.FileInfo, compressedCacheLimit int, prepareAccessor bool) (historySegmentReader, uint64, stateDomainChangeBinaryHeader, error) {
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		_ = file.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary segment %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	var magic [8]byte
	if _, err := (contextReaderAt{ctx: ctx, r: file}).ReadAt(magic[:], 0); err != nil {
		_ = file.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, err
	}

	var reader historySegmentReader
	var header stateDomainChangeBinaryHeader
	logicalSize := uint64(stat.Size())
	if magic == historyKeyClusteredSegmentMagic {
		kc, err := openHistoryKeyClusteredSegmentFromFileContext(ctx, file, stat, compressedCacheLimit)
		if err != nil {
			return nil, 0, stateDomainChangeBinaryHeader{}, err
		}
		reader = kc
		logicalSize = kc.LogicalSize()
		header = kc.BinaryHeader()
	} else {
		if string(magic[:]) == historyReferenceMagic {
			// Reference files retain V6 virtual offsets and own all chunk data.
			// Construct the reader directly on the already-open file descriptor so
			// authenticated verification never reopens the path.
			if stat.Size() < historyReferenceHeaderSize {
				_ = file.Close()
				return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("%w: file", errHistoryReferenceCorrupt)
			}
			cacheBytes := max(0, min(compressedCacheLimit, cbCacheBlocks)) * historyReferenceMaxChunk
			rr, err := newHistoryReferenceReader(ctx, file, uint64(stat.Size()), file, cacheBytes)
			if err != nil {
				_ = file.Close()
				return nil, 0, stateDomainChangeBinaryHeader{}, err
			}
			reader = rr
			logicalSize = rr.UncompressedSize()
		} else {
			// Keep the initial magic/header and later compressed prefix reads on the
			// same bounded physical pages. The reader owns this descriptor on all paths.
			physicalFile := newHistoryPhysicalPages(ctx, file, uint64(stat.Size()), historyDirectoryPageSize)
			reader = physicalFile
			if string(magic[:]) == compressedBlockMagic {
				cr, err := openCompressedBlockFileWithCacheLimitContext(ctx, physicalFile, stat, compressedCacheLimit)
				if err != nil {
					return nil, 0, stateDomainChangeBinaryHeader{}, err
				}
				cr.prefixCache = sharedHistoryHeaderCache
				reader = cr
				logicalSize = cr.UncompressedSize()
			}
		}

		var err error
		header, err = readStateDomainChangeBinaryHeaderAt(contextReaderAt{ctx: ctx, r: reader}, stateDomainChangeBinarySegmentMagic)
		if err != nil {
			_ = reader.Close()
			return nil, 0, stateDomainChangeBinaryHeader{}, err
		}
	}
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		_ = reader.Close()
		return nil, 0, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary segment %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	result := &stateDomainChangeHistoryReader{
		historySegmentReader: reader, ctx: ctx, header: header, logicalSize: logicalSize, ref: ref, dir: dir,
	}
	// Before exposing this private reader, initialize the V6 dictionary outside
	// its mutex. Lazy v6Key initialization otherwise opens an entire compressed
	// accessor while locked and cannot safely yield the maintenance token.
	if prepareAccessor && maintenance.HasWorkCheckpoint(ctx) && header.version == stateDomainChangeBinaryVersionV6 {
		if err := result.prepareV6AccessorContext(ctx); err != nil {
			_ = result.Close()
			return nil, 0, stateDomainChangeBinaryHeader{}, err
		}
	}
	return result, logicalSize, header, nil
}

func openStateDomainChangeBinarySegmentReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir, ref, cbCacheBlocks)
}

// openStateDomainChangeBinarySegmentSequentialReader gives compaction streams
// one recycled decoded block. Record frames and StateTxRange rows use separate
// readers, so neither sequential stream can evict the other's hot block.
func openStateDomainChangeBinarySegmentSequentialReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir, ref, 1)
}

// R1 records alternate between literal frames and independently stored value
// chunks. One decoded chunk repeatedly evicts the literal frame while streaming
// values. Retain a bounded 2 MiB working set for this private record reader;
// ordinary compressed streams and the separate tx-range reader still keep one
// block. Sources are copied and closed one at a time.
func openStateDomainChangeBinaryCompactionRecordReader(ctx context.Context, dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	reader, header, size, err := openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx, dir, ref, 1)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if contextual, ok := reader.(*stateDomainChangeHistoryReader); ok {
		if reference, ok := contextual.historySegmentReader.(*historyReferenceReader); ok {
			reference.mu.Lock()
			reference.cacheLimit = cbCacheBlocks * historyReferenceMaxChunk
			reference.mu.Unlock()
		}
	}
	return reader, header, size, nil
}

// openStateDomainChangeBinarySegmentReaderWithCacheLimit delegates to the
// magic-dispatching history opener, then applies record-table sanity checks to
// the uncompressed logical size.
func openStateDomainChangeBinarySegmentReaderWithCacheLimit(dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	return openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(nil, dir, ref, compressedCacheLimit)
}

func openStateDomainChangeBinarySegmentReaderWithCacheLimitContext(ctx context.Context, dir string, ref SegmentRef, compressedCacheLimit int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	reader, logicalSize, header, err := openHistorySegmentForReadWithCacheLimitContext(ctx, dir, ref, compressedCacheLimit)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	_, payloadOffset, err := stateDomainChangeBinaryTxRangeTableBoundsAt(reader, logicalSize, ref, header)
	if err != nil {
		_ = reader.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if header.version != stateDomainChangeBinaryVersionV7 {
		if header.count > (math.MaxUint64-payloadOffset)/4 {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary segment %q count %d overflows size", ref.Path, header.count)
		}
		if minSize := payloadOffset + header.count*4; logicalSize < minSize {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary segment %q logical size %d below record table size %d", ref.Path, logicalSize, minSize)
		}
	}
	return reader, header, logicalSize, nil
}

func openStateDomainChangeBinaryIndexReader(dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, error) {
	return openStateDomainChangeBinaryIndexReaderContext(nil, dir, ref)
}

func openStateDomainChangeBinaryIndexReaderContext(ctx context.Context, dir string, ref SegmentRef) (historySegmentReader, stateDomainChangeBinaryHeader, error) {
	if ref.Dataset != SegmentDatasetStateDomainChange || ref.Kind != SegmentInverted {
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q is %s/%s, want state-domain-change/inverted", ref.Path, ref.Dataset, ref.Kind)
	}
	if err := validateSegment(ref, ref.FromTxNum, ref.ToTxNum); err != nil {
		return nil, stateDomainChangeBinaryHeader{}, err
	}
	file, _, _, _, stat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return nil, stateDomainChangeBinaryHeader{}, err
	}
	return openStateDomainChangeBinaryIndexFromFileContext(ctx, ref, file, stat)
}

func openStateDomainChangeBinaryIndexFromFileContext(ctx context.Context, ref SegmentRef, file *os.File, stat os.FileInfo) (historySegmentReader, stateDomainChangeBinaryHeader, error) {
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	header, err := readStateDomainChangeBinaryHeaderAt(contextReaderAt{ctx: ctx, r: file}, stateDomainChangeBinaryIndexMagic)
	if err != nil {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, err
	}
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if header.version == stateDomainChangeBinaryIndexCurrentVersion || header.version == stateDomainChangeBinaryVersionV7 {
		reader, err := openStateDomainChangeBinaryIndexV7ReaderContext(ctx, file, uint64(stat.Size()), header)
		if err != nil {
			_ = file.Close()
			return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q v7 layout: %w", ref.Path, err)
		}
		return reader, header, nil
	}
	if header.version != stateDomainChangeBinaryIndexVersion {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: unsupported state-domain-change index version %d", header.version)
	}
	if header.count > (^uint64(0)-stateDomainChangeBinaryHeaderSize)/stateDomainChangeBinaryIndexEntrySize {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q count %d overflows size", ref.Path, header.count)
	}
	wantSize := uint64(stateDomainChangeBinaryHeaderSize) + header.count*stateDomainChangeBinaryIndexEntrySize
	if uint64(stat.Size()) != wantSize {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, fmt.Errorf("snapshots: state-domain-change binary index %q size %d, want %d from count", ref.Path, stat.Size(), wantSize)
	}
	return file, header, nil
}

// openStateDomainChangeBinaryAccessorReader opens a .kv accessor for reading at
// uncompressed offsets, magic-dispatching like the .seg opener: a legacy accessor
// is served from the file, a compressed (gtcblk01) one through the codec's ReadAt.
// It returns the logical (uncompressed) size, so callers no longer Stat the file
// — that size is what the entry bounds-checks need, and for a compressed accessor
// the physical file is smaller.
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

func openStateDomainChangeBinaryAccessorFromFileContext(ctx context.Context, ref SegmentRef, file *os.File, stat os.FileInfo, cacheBlocks int) (historySegmentReader, stateDomainChangeBinaryHeader, uint64, error) {
	if ref.Size != 0 && uint64(stat.Size()) != ref.Size {
		_ = file.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q size %d, want %d", ref.Path, stat.Size(), ref.Size)
	}
	physicalFile := newHistoryAccessorPages(ctx, file, uint64(stat.Size()))
	var magic [8]byte
	if _, err := (contextReaderAt{ctx: ctx, r: physicalFile}).ReadAt(magic[:], 0); err != nil {
		_ = physicalFile.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	var reader historySegmentReader = physicalFile
	logicalSize := uint64(stat.Size())
	if string(magic[:]) == compressedBlockMagic {
		cr, err := openCompressedBlockFileWithCacheLimitContext(ctx, physicalFile, stat, cacheBlocks)
		if err != nil {
			return nil, stateDomainChangeBinaryHeader{}, 0, err
		}
		cr.prefixCache = sharedHistoryHeaderCache
		reader = cr
		logicalSize = cr.UncompressedSize()
	}
	header, err := readStateDomainChangeBinaryHeaderAt(contextReaderAt{ctx: ctx, r: reader}, stateDomainChangeBinaryAccessorMagic)
	if err != nil {
		_ = reader.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, err
	}
	if header.fromTxNum != ref.FromTxNum || header.toTxNum != ref.ToTxNum {
		_ = reader.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q range [%d,%d], want [%d,%d]", ref.Path, header.fromTxNum, header.toTxNum, ref.FromTxNum, ref.ToTxNum)
	}
	if header.version == stateDomainChangeBinaryVersionV3 {
		if _, err := stateDomainChangeBinaryAccessorV3LayoutAt(reader, logicalSize, header); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v3 layout: %w", ref.Path, err)
		}
	} else if header.version == stateDomainChangeBinaryVersionV4 {
		if _, err := stateDomainChangeBinaryAccessorV4LayoutAt(reader, logicalSize, header); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v4 layout: %w", ref.Path, err)
		}
	} else if header.version == stateDomainChangeBinaryVersionV5 {
		if _, err := stateDomainChangeBinaryAccessorV5LayoutAt(reader, logicalSize, header); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v5 layout: %w", ref.Path, err)
		}
	} else if header.version == stateDomainChangeBinaryVersionV6 {
		if _, err := decodeStateDomainChangeBinaryAccessorV6Header(reader, logicalSize); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v6 layout: %w", ref.Path, err)
		}
	} else if isStateDomainChangeFramedAccessor(header.version) {
		if _, err := decodeStateDomainChangeBinaryAccessorV7Header(reader, logicalSize); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v7 layout: %w", ref.Path, err)
		}
	} else if isHistoryKeyClusteredAccessor(header.version) {
		if _, err := decodeStateDomainChangeBinaryAccessorV13Header(reader, logicalSize); err != nil {
			_ = reader.Close()
			return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q v13 layout: %w", ref.Path, err)
		}
	} else if minSize := uint64(stateDomainChangeBinaryHeaderSize) + header.count*8; logicalSize < minSize {
		_ = reader.Close()
		return nil, stateDomainChangeBinaryHeader{}, 0, fmt.Errorf("snapshots: state-domain-change binary accessor %q logical size %d below offset table size %d", ref.Path, logicalSize, minSize)
	}
	return reader, header, logicalSize, nil
}

func readStateDomainChangeBinaryIndexEntryAt(r io.ReaderAt, index uint64) (stateDomainChangeBinaryTxOffset, error) {
	if index > (math.MaxInt64-stateDomainChangeBinaryHeaderSize)/stateDomainChangeBinaryIndexEntrySize {
		return stateDomainChangeBinaryTxOffset{}, fmt.Errorf("snapshots: state-domain-change index entry index too large: %d", index)
	}
	var raw [stateDomainChangeBinaryIndexEntrySize]byte
	if _, err := r.ReadAt(raw[:], int64(stateDomainChangeBinaryHeaderSize+index*stateDomainChangeBinaryIndexEntrySize)); err != nil {
		return stateDomainChangeBinaryTxOffset{}, err
	}
	return stateDomainChangeBinaryTxOffset{
		txNum:       binary.BigEndian.Uint64(raw[0:8]),
		offset:      binary.BigEndian.Uint64(raw[8:16]),
		recordIndex: binary.BigEndian.Uint64(raw[16:24]),
		count:       binary.BigEndian.Uint64(raw[24:32]),
	}, nil
}

func readStateDomainChangeBinaryAccessorEntryAt(r io.ReaderAt, index uint64) (stateDomainChangeBinaryAccessorEntry, error) {
	return readStateDomainChangeBinaryAccessorEntryAtBounded(r, index, uint64(math.MaxInt64))
}

func readStateDomainChangeBinaryAccessorEntryAtBounded(r io.ReaderAt, index, fileSize uint64) (stateDomainChangeBinaryAccessorEntry, error) {
	offset, err := readStateDomainChangeBinaryAccessorEntryOffsetAt(r, index)
	if err != nil {
		return stateDomainChangeBinaryAccessorEntry{}, err
	}
	return readStateDomainChangeBinaryAccessorEntryAtOffsetBounded(r, offset, fileSize)
}

func readStateDomainChangeBinaryAccessorEntryOffsetAt(r io.ReaderAt, index uint64) (uint64, error) {
	if index > (math.MaxInt64-stateDomainChangeBinaryHeaderSize)/8 {
		return 0, fmt.Errorf("snapshots: state-domain-change accessor index too large: %d", index)
	}
	var offsetRaw [8]byte
	if _, err := r.ReadAt(offsetRaw[:], int64(stateDomainChangeBinaryHeaderSize+index*8)); err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint64(offsetRaw[:]), nil
}

func readStateDomainChangeBinaryAccessorEntryAtOffset(r io.ReaderAt, offset uint64) (stateDomainChangeBinaryAccessorEntry, error) {
	entry, _, err := readStateDomainChangeBinaryAccessorEntryAtOffsetWithNext(r, offset)
	return entry, err
}

func readStateDomainChangeBinaryAccessorEntryAtOffsetWithNext(r io.ReaderAt, offset uint64) (stateDomainChangeBinaryAccessorEntry, uint64, error) {
	return readStateDomainChangeBinaryAccessorEntryAtOffsetWithNextBounded(r, offset, uint64(math.MaxInt64))
}

func readStateDomainChangeBinaryAccessorEntryAtOffsetBounded(r io.ReaderAt, offset, fileSize uint64) (stateDomainChangeBinaryAccessorEntry, error) {
	entry, _, err := readStateDomainChangeBinaryAccessorEntryAtOffsetWithNextBounded(r, offset, fileSize)
	return entry, err
}

func readStateDomainChangeBinaryAccessorEntryAtOffsetWithNextBounded(r io.ReaderAt, offset, fileSize uint64) (stateDomainChangeBinaryAccessorEntry, uint64, error) {
	if offset > math.MaxInt64 {
		return stateDomainChangeBinaryAccessorEntry{}, 0, fmt.Errorf("snapshots: state-domain-change accessor offset too large: %d", offset)
	}
	if offset > fileSize || fileSize-offset < 4 {
		return stateDomainChangeBinaryAccessorEntry{}, 0, io.ErrUnexpectedEOF
	}
	var keyLenRaw [4]byte
	if _, err := r.ReadAt(keyLenRaw[:], int64(offset)); err != nil {
		return stateDomainChangeBinaryAccessorEntry{}, 0, err
	}
	keyLen := binary.BigEndian.Uint32(keyLenRaw[:])
	entryLen := uint64(4) + uint64(keyLen) + stateDomainChangeBinaryAccessorInts
	if entryLen > fileSize-offset {
		return stateDomainChangeBinaryAccessorEntry{}, 0, io.ErrUnexpectedEOF
	}
	if entryLen > math.MaxInt32 && offset > uint64(math.MaxInt64)-entryLen {
		return stateDomainChangeBinaryAccessorEntry{}, 0, fmt.Errorf("snapshots: state-domain-change accessor entry too large: %d", entryLen)
	}
	payload := make([]byte, entryLen)
	if _, err := r.ReadAt(payload, int64(offset)); err != nil {
		return stateDomainChangeBinaryAccessorEntry{}, 0, err
	}
	entry, _, err := decodeStateDomainChangeBinaryAccessorEntryFrame(payload, offset)
	return entry, offset + entryLen, err
}

func decodeStateDomainChangeBinaryAccessorEntryAt(data []byte, offset uint64) (stateDomainChangeBinaryAccessorEntry, uint64, error) {
	if offset > uint64(len(data)) {
		return stateDomainChangeBinaryAccessorEntry{}, 0, io.ErrUnexpectedEOF
	}
	return decodeStateDomainChangeBinaryAccessorEntryFrame(data[offset:], offset)
}

func decodeStateDomainChangeBinaryAccessorEntryFrame(data []byte, absoluteOffset uint64) (stateDomainChangeBinaryAccessorEntry, uint64, error) {
	if len(data) < 4 {
		return stateDomainChangeBinaryAccessorEntry{}, 0, io.ErrUnexpectedEOF
	}
	keyLen := binary.BigEndian.Uint32(data[:4])
	entryLen := uint64(4) + uint64(keyLen) + stateDomainChangeBinaryAccessorInts
	if uint64(len(data)) < entryLen {
		return stateDomainChangeBinaryAccessorEntry{}, 0, io.ErrUnexpectedEOF
	}
	rest := data[4:]
	entry := stateDomainChangeBinaryAccessorEntry{
		key:         append([]byte(nil), rest[:keyLen]...),
		txNum:       binary.BigEndian.Uint64(rest[keyLen : keyLen+8]),
		seq:         binary.BigEndian.Uint64(rest[keyLen+8 : keyLen+16]),
		offset:      binary.BigEndian.Uint64(rest[keyLen+16 : keyLen+24]),
		recordIndex: binary.BigEndian.Uint64(rest[keyLen+24 : keyLen+32]),
	}
	return entry, absoluteOffset + entryLen, nil
}

func validateStateDomainChangeBinaryAccessorEntry(ref SegmentRef, entry stateDomainChangeBinaryAccessorEntry, index uint64) error {
	if len(entry.key) == 0 {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry %d has empty key", ref.Path, index)
	}
	if entry.txNum < ref.FromTxNum || entry.txNum > ref.ToTxNum {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q tx %d outside range [%d,%d]", ref.Path, entry.txNum, ref.FromTxNum, ref.ToTxNum)
	}
	if entry.offset < stateDomainChangeBinaryHeaderSize {
		return fmt.Errorf("snapshots: state-domain-change binary accessor %q entry %d has invalid offset %d", ref.Path, index, entry.offset)
	}
	return nil
}

func stateDomainChangeBinaryAccessorLowerBound(accessor io.ReaderAt, accessorSize uint64, count uint64, lookupKey []byte) (uint64, bool, error) {
	var foundErr error
	i := sort.Search(int(count), func(i int) bool {
		if foundErr != nil {
			return true
		}
		entry, err := readStateDomainChangeBinaryAccessorEntryAtBounded(accessor, uint64(i), accessorSize)
		if err != nil {
			foundErr = err
			return true
		}
		return bytes.Compare(entry.key, lookupKey) >= 0
	})
	if foundErr != nil {
		return 0, false, foundErr
	}
	return uint64(i), uint64(i) < count, nil
}

func stateDomainChangeBinaryAccessorKeyTxLowerBound(accessor io.ReaderAt, accessorSize uint64, count uint64, lookupKey []byte, fromTxNum uint64) (uint64, bool, error) {
	var foundErr error
	i := sort.Search(int(count), func(i int) bool {
		if foundErr != nil {
			return true
		}
		entry, err := readStateDomainChangeBinaryAccessorEntryAtBounded(accessor, uint64(i), accessorSize)
		if err != nil {
			foundErr = err
			return true
		}
		cmp := bytes.Compare(entry.key, lookupKey)
		return cmp > 0 || (cmp == 0 && entry.txNum >= fromTxNum)
	})
	if foundErr != nil {
		return 0, false, foundErr
	}
	return uint64(i), uint64(i) < count, nil
}

func stateDomainChangeBinaryIndexLowerBound(index io.ReaderAt, count uint64, txNum uint64) (uint64, bool, error) {
	var foundErr error
	i := sort.Search(int(count), func(i int) bool {
		if foundErr != nil {
			return true
		}
		entry, err := readStateDomainChangeBinaryIndexEntryAt(index, uint64(i))
		if err != nil {
			foundErr = err
			return true
		}
		return entry.txNum >= txNum
	})
	if foundErr != nil {
		return 0, false, foundErr
	}
	return uint64(i), uint64(i) < count, nil
}

func stateDomainChangeBinaryIndexBlockLowerBound(segment io.ReaderAt, segmentSize uint64, index io.ReaderAt, count uint64, blockNum uint64) (uint64, bool, error) {
	var foundErr error
	i := sort.Search(int(count), func(i int) bool {
		if foundErr != nil {
			return true
		}
		entry, err := readStateDomainChangeBinaryIndexEntryAt(index, uint64(i))
		if err != nil {
			foundErr = err
			return true
		}
		change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndex(segment, entry.offset, segmentSize, entry.recordIndex)
		if err != nil {
			foundErr = err
			return true
		}
		if change.TxNum != entry.txNum {
			foundErr = fmt.Errorf("snapshots: state-domain-change binary index entry for tx %d read record tx %d", entry.txNum, change.TxNum)
			return true
		}
		return change.BlockNum >= blockNum
	})
	if foundErr != nil {
		return 0, false, foundErr
	}
	return uint64(i), uint64(i) < count, nil
}

// readStateDomainChangeBinaryRecordAtBoundedIndex is the segment-aware record
// reader. v1/v2 records carry their legacy context. v5 records recover Seq from
// the immutable record ordinal and block identity from the StateTxRange table.
func readStateDomainChangeBinaryRecordAtBoundedIndex(r io.ReaderAt, offset, fileSize, recordIndex uint64) (*rawdb.StateDomainChange, uint64, error) {
	return readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(r, offset, fileSize, recordIndex, true)
}

func readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(r io.ReaderAt, offset, fileSize, recordIndex uint64, hydrateBlock bool) (*rawdb.StateDomainChange, uint64, error) {
	header, err := stateDomainChangeBinaryHeaderForReader(r)
	if err != nil {
		return nil, 0, err
	}
	return readStateDomainChangeBinaryRecordFrame(r, offset, fileSize, header.version, recordIndex, hydrateBlock)
}

func stateDomainChangeBinaryHeaderForReader(r io.ReaderAt) (stateDomainChangeBinaryHeader, error) {
	if contextual, ok := r.(*stateDomainChangeHistoryReader); ok {
		return contextual.header, nil
	}
	return readStateDomainChangeBinaryHeaderAt(r, stateDomainChangeBinarySegmentMagic)
}

func readStateDomainChangeBinaryRecordFrame(r io.ReaderAt, offset, fileSize uint64, version uint32, recordIndex uint64, hydrateBlock bool) (*rawdb.StateDomainChange, uint64, error) {
	if offset > math.MaxInt64 {
		return nil, 0, fmt.Errorf("snapshots: state-domain-change record offset too large: %d", offset)
	}
	if offset > fileSize || fileSize-offset < 4 {
		return nil, 0, io.ErrUnexpectedEOF
	}
	var prefix [4]byte
	if _, err := r.ReadAt(prefix[:], int64(offset)); err != nil {
		return nil, 0, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if uint64(length) > fileSize-offset-4 {
		return nil, 0, io.ErrUnexpectedEOF
	}
	payload := make([]byte, length)
	if _, err := r.ReadAt(payload, int64(offset)+4); err != nil {
		return nil, 0, err
	}
	var change *rawdb.StateDomainChange
	var err error
	if version == stateDomainChangeBinaryVersionV6 {
		keyID, decoded, decodeErr := decodeStateDomainChangeRecordV6(payload)
		change, err = decoded, decodeErr
		if err == nil {
			contextual, ok := r.(stateDomainChangeBinaryV6KeyResolver)
			if !ok {
				err = errors.New("snapshots: V6 state-domain-change record requires contextual history reader")
			} else {
				var key []byte
				key, err = contextual.v6Key(keyID)
				if err == nil {
					err = decodeStateDomainChangeBinaryAccessorKey(key, change)
				}
			}
		}
		if err == nil {
			err = hydrateStateDomainChangeBinaryRecordV5(r, fileSize, recordIndex, hydrateBlock, change)
		}
	} else if version == stateDomainChangeBinaryVersionV5 {
		change, err = decodeStateDomainChangeRecordV5(payload)
		if err == nil {
			err = hydrateStateDomainChangeBinaryRecordV5(r, fileSize, recordIndex, hydrateBlock, change)
		}
	} else {
		change, err = decodeStateDomainChangeRecord(payload)
	}
	if err != nil {
		return nil, 0, err
	}
	return change, offset + 4 + uint64(length), nil
}

func readStateDomainChangeBinaryRecordV5FrameInto(r io.ReaderAt, offset, fileSize, recordIndex uint64, payload []byte, change *rawdb.StateDomainChange) ([]byte, uint64, error) {
	if offset > math.MaxInt64 {
		return payload, 0, fmt.Errorf("snapshots: state-domain-change record offset too large: %d", offset)
	}
	if offset > fileSize || fileSize-offset < 4 {
		return payload, 0, io.ErrUnexpectedEOF
	}
	var prefix [4]byte
	if _, err := r.ReadAt(prefix[:], int64(offset)); err != nil {
		return payload, 0, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if uint64(length) > fileSize-offset-4 {
		return payload, 0, io.ErrUnexpectedEOF
	}
	if cap(payload) < int(length) {
		payload = make([]byte, length)
	} else {
		payload = payload[:length]
	}
	if _, err := r.ReadAt(payload, int64(offset)+4); err != nil {
		return payload, 0, err
	}
	if err := decodeStateDomainChangeRecordV5Into(change, payload); err != nil {
		return payload, 0, err
	}
	if err := hydrateStateDomainChangeBinaryRecordV5(r, fileSize, recordIndex, true, change); err != nil {
		return payload, 0, err
	}
	return payload, offset + 4 + uint64(length), nil
}

// readStateDomainChangeBinaryRecordV6FrameInto decodes the compact value while
// deliberately leaving its logical key unresolved. V6 compaction supplies a
// precomputed source-keyID to target-keyID mapping, avoiding one dictionary
// block lookup and decompression for every history record.
func readStateDomainChangeBinaryRecordV6FrameInto(r io.ReaderAt, offset, fileSize, recordIndex uint64, payload []byte, change *rawdb.StateDomainChange) ([]byte, uint32, uint64, error) {
	payload, keyID, next, err := readStateDomainChangeBinaryRecordV6FrameRawInto(r, offset, fileSize, payload, change)
	if err != nil {
		return payload, 0, 0, err
	}
	if err := hydrateStateDomainChangeBinaryRecordV5(r, fileSize, recordIndex, true, change); err != nil {
		return payload, 0, 0, err
	}
	return payload, keyID, next, nil
}

func readStateDomainChangeBinaryRecordV6FrameRawInto(r io.ReaderAt, offset, fileSize uint64, payload []byte, change *rawdb.StateDomainChange) ([]byte, uint32, uint64, error) {
	if offset > math.MaxInt64 {
		return payload, 0, 0, fmt.Errorf("snapshots: state-domain-change record offset too large: %d", offset)
	}
	if offset > fileSize || fileSize-offset < 4 {
		return payload, 0, 0, io.ErrUnexpectedEOF
	}
	var prefix [4]byte
	if _, err := r.ReadAt(prefix[:], int64(offset)); err != nil {
		return payload, 0, 0, err
	}
	length := binary.BigEndian.Uint32(prefix[:])
	if uint64(length) > fileSize-offset-4 {
		return payload, 0, 0, io.ErrUnexpectedEOF
	}
	if cap(payload) < int(length) {
		payload = make([]byte, length)
	} else {
		payload = payload[:length]
	}
	if _, err := r.ReadAt(payload, int64(offset)+4); err != nil {
		return payload, 0, 0, err
	}
	keyID, err := decodeStateDomainChangeRecordV6Into(payload, change)
	if err != nil {
		return payload, 0, 0, err
	}
	return payload, keyID, offset + 4 + uint64(length), nil
}

func hydrateStateDomainChangeBinaryRecordV5(r io.ReaderAt, fileSize, recordIndex uint64, hydrateBlock bool, change *rawdb.StateDomainChange) error {
	if recordIndex == math.MaxUint64 {
		return errors.New("snapshots: v5 state-domain-change record requires record index")
	}
	if !hydrateBlock {
		change.Seq = recordIndex + 1
		return nil
	}
	var (
		row *rawdb.StateTxRange
		err error
	)
	if contextual, ok := r.(*stateDomainChangeHistoryReader); ok {
		row, err = contextual.txRangeForTxNum(change.TxNum)
	} else {
		header, headerErr := readStateDomainChangeBinaryHeaderAt(r, stateDomainChangeBinarySegmentMagic)
		if headerErr != nil {
			return headerErr
		}
		ref := SegmentRef{FromTxNum: header.fromTxNum, ToTxNum: header.toTxNum}
		row, err = findStateDomainChangeBinaryTxRangeForTxNum(r, fileSize, ref, header, change.TxNum)
	}
	if err != nil {
		return err
	}
	return hydrateStateDomainChangeBinaryRecordV5FromRange(row, recordIndex, change)
}

func hydrateStateDomainChangeBinaryRecordV5FromRange(row *rawdb.StateTxRange, recordIndex uint64, change *rawdb.StateDomainChange) error {
	if change == nil {
		return errors.New("snapshots: nil v5 state-domain-change record")
	}
	if row == nil {
		return errors.New("snapshots: nil v5 state-domain-change tx range")
	}
	change.BlockNum = row.BlockNum
	change.BlockHash = row.BlockHash
	var err error
	change.Seq, err = stateDomainChangeBinaryV5Sequence(row, change.TxNum, recordIndex)
	return err
}

// stateDomainChangeBinaryV5Sequence creates a stable hot-row sequence without
// storing Seq per cold record. A history boundary may split one block between
// segments, so recordIndex alone is insufficient. The high word identifies the
// transaction ordinal inside the block and the low word preserves record order
// inside the (single-owner) txNum segment. v4 accessors already cap a segment at
// MaxUint32 records, making the packing lossless for supported segments.
func stateDomainChangeBinaryV5Sequence(row *rawdb.StateTxRange, txNum, recordIndex uint64) (uint64, error) {
	if row == nil || txNum < row.BeginTxNum || txNum > row.EndTxNum {
		return 0, fmt.Errorf("snapshots: state-domain-change tx %d is outside its block range", txNum)
	}
	txOrdinal := txNum - row.BeginTxNum
	if txOrdinal > math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: state-domain-change tx ordinal %d exceeds uint32", txOrdinal)
	}
	if recordIndex >= math.MaxUint32 {
		return 0, fmt.Errorf("snapshots: state-domain-change record index %d exceeds v5 sequence capacity", recordIndex)
	}
	return txOrdinal<<32 | (recordIndex + 1), nil
}

func verifyStateDomainChangeBinaryRef(ref SegmentRef, data []byte) error {
	if ref.Size != 0 && uint64(len(data)) != ref.Size {
		return fmt.Errorf("snapshots: segment %q size %d, want %d", ref.Path, len(data), ref.Size)
	}
	if ref.Checksum != "" {
		sum := sha256.Sum256(data)
		if got := "sha256:" + hex.EncodeToString(sum[:]); got != ref.Checksum {
			return fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, got, ref.Checksum)
		}
	}
	return nil
}

func setStateDomainChangeBinaryRefMetadata(ref *SegmentRef, data []byte) {
	sum := sha256.Sum256(data)
	ref.Size = uint64(len(data))
	ref.Checksum = "sha256:" + hex.EncodeToString(sum[:])
}

func writeStateDomainChangeBinaryFileInDir(dir, relPath string, data []byte, ownerScope *pendingOutputScope) error {
	abs := filepath.Join(dir, relPath)
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(abs), "."+filepath.Base(abs)+".*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	sum := sha256.Sum256(data)
	checksum := "sha256:" + hex.EncodeToString(sum[:])
	outcome, err := installImmutableSnapshotFile(dir, relPath, tmpName, uint64(len(data)), checksum, ownerScope)
	if err != nil {
		if outcome.Created && ownerScope == nil {
			reclaimUnreferencedBuiltOutcome(dir, nil, SegmentRef{Path: relPath, Size: uint64(len(data)), Checksum: checksum}, outcome)
		}
		return err
	}
	return nil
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
			// All account-local split domains share high byte 0x02; including
			// it skips ContractStorage (0x0100) and Witness* (0x03xx) entirely.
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

func compareStateDomainChangeBinaryAccessorEntry(a, b stateDomainChangeBinaryAccessorEntry) int {
	if cmp := bytes.Compare(a.key, b.key); cmp != 0 {
		return cmp
	}
	if a.txNum != b.txNum {
		return compareUint64(a.txNum, b.txNum)
	}
	if a.seq != b.seq {
		return compareUint64(a.seq, b.seq)
	}
	if a.offset != b.offset {
		return compareUint64(a.offset, b.offset)
	}
	return compareUint64(a.recordIndex, b.recordIndex)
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
	if len(data) > math.MaxUint32 {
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
