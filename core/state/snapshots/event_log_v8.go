package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	eventLogV8MaterializeBatchSize        = 2048
	eventLogV8UpgradeDefaultWorker        = 4
	eventLogV8UpgradeMaxWorkers           = 16
	eventLogV8UpgradeMinBatchSize         = 16
	eventLogV8AnchorSampleCount           = 16
	eventLogV8RecoverabilityBatchBlocks   = 256
	eventLogV8UnverifiedRetainedFile      = "event-log-v8-unverified-retained.json"
	eventLogV8UnverifiedRetainedVersionV1 = 1
	eventLogV8UnverifiedRetainedVersion   = 2

	eventLogV8RetainedStatePending            = "pending"
	eventLogV8RetainedStateVerifiedForRemoval = "verified_for_removal"
)

var (
	errEventLogV8RequiresResolver            = errors.New("snapshots: V8 event-log segment requires a txHash resolver")
	errEventLogV8DestructiveRequiresResolver = errors.New("snapshots: destructive V8 event-log upgrade requires a verified block-body TxHashResolver (use --retain-obsolete to keep V6/V7 sources)")

	eventLogV8UnverifiedRetainedMu               sync.Mutex
	testEventLogV8MarkerWrites                   atomic.Int64
	testEventLogV8MarkerPostRenameSyncHook       func(canonRoot string) error
	testBeforeEventLogV8PostTranscodeVerifyHook  func(canonRoot, relPath string)
	testBeforePostRenameEventLogMarkerUpdateHook func(canonRoot string) error
	testBeforePostTrimEventLogMarkerClearHook    func(canonRoot string) error
	testAfterBatchMarkerPromoteBeforeUnlinkHook  func(canonRoot string, promoted []string)
	testAfterVerifyV8MergeSourcesBeforeBuildHook func(dir string, sources []SegmentRef)
	testAfterEventLogCompactionProbeHook         func(dir string, sources []SegmentRef)
	testAfterCollectDisplacedEventLogSourcesHook func(dir string, displaced []SegmentRef)
	testBeforeStep0LegacyMarkerClearHook         func(canonRoot string)
)

type eventLogV8MarkerPostRenameSyncError struct {
	err error
}

func (e *eventLogV8MarkerPostRenameSyncError) Error() string { return e.err.Error() }
func (e *eventLogV8MarkerPostRenameSyncError) Unwrap() error { return e.err }

func isEventLogV8MarkerPostRenameSyncError(err error) bool {
	var target *eventLogV8MarkerPostRenameSyncError
	return errors.As(err, &target)
}

// EventLogBlockTxHashRequest requests canonical transaction hashes for one
// block while binding the lookup to the expected BlockHash from the V8
// segment's blockDict.
type EventLogBlockTxHashRequest struct {
	BlockNum  uint64
	BlockHash common.Hash
	TxIndices []uint64
}

// EventLogTxHashResolver resolves canonical transaction hashes for
// (blockNum, blockHash, txIndex) requests when reading txDict-free V8
// event-log segments.
type EventLogTxHashResolver interface {
	ResolveBlockTxHashes(ctx context.Context, requests []EventLogBlockTxHashRequest) (map[uint64]map[uint64]common.Hash, error)
}

// SetEventLogTxHashResolver attaches a transaction-hash resolver to m (and any
// subsequent PinHistoryReadView leases derived from m) for reading txDict-free
// V8 event-log segments.
func (m *Manager) SetEventLogTxHashResolver(r EventLogTxHashResolver) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.eventLogTxHashResolver = r
	m.mu.Unlock()
}

func (m *Manager) getEventLogTxHashResolver() EventLogTxHashResolver {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	r := m.eventLogTxHashResolver
	m.mu.RUnlock()
	return r
}

// LookupEventLogBlockTimestampMs returns a cached canonical block millisecond
// timestamp bound to (blockNum, blockHash) if the attached V8 txHash resolver
// recently parsed and verified that block header.
func (m *Manager) LookupEventLogBlockTimestampMs(blockNum uint64, blockHash common.Hash) (int64, bool) {
	if m == nil || blockHash == (common.Hash{}) {
		return 0, false
	}
	r := m.getEventLogTxHashResolver()
	if lookup, ok := r.(interface {
		LookupBlockTimestampMs(uint64, common.Hash) (int64, bool)
	}); ok {
		return lookup.LookupBlockTimestampMs(blockNum, blockHash)
	}
	return 0, false
}

func (m *Manager) setVerifiedEventLogSourceBindings(bindings map[string]verifiedActiveV8Binding) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.eventLogVerifiedSources = bindings
	m.mu.Unlock()
}

func (m *Manager) getVerifiedEventLogSourceBindings() map[string]verifiedActiveV8Binding {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	b := m.eventLogVerifiedSources
	m.mu.RUnlock()
	return b
}

type eventLogVerifiedSourceBinder interface {
	setVerifiedEventLogSourceBindings(bindings map[string]verifiedActiveV8Binding)
}

func verifyOpenEventLogSegmentMatchesBinding(seg *EventLogSegment, want verifiedActiveV8Binding) error {
	if seg == nil || seg.file == nil {
		return fmt.Errorf("snapshots: event-log merge source %q has nil open file descriptor", want.ref.Path)
	}
	st, err := seg.file.Stat()
	if err != nil {
		return fmt.Errorf("snapshots: stat opened event-log merge source %q: %w", want.ref.Path, err)
	}
	if !st.Mode().IsRegular() || !os.SameFile(want.stat, st) || !snapshotFileIdentityMatches(want.fp, snapshotFileFingerprint(st)) {
		return fmt.Errorf("snapshots: event-log merge source %q opened fd does not match verified binding", want.ref.Path)
	}
	return nil
}

// eventLogOmittedTxHashOptInReader is an explicit non-promoted opt-in interface
// (NOT implemented by *Manager) for wrapper types that explicitly support
// omitted-txHash iteration for internal V8-to-V8 rewrites.
type eventLogOmittedTxHashOptInReader interface {
	iterateEventLogsAllowOmittedTxHashOptIn(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error
}

// iterateEventLogsAllowOmittedTxHash streams event logs for internal V8-to-V8
// compaction/rewrite without requiring a txHash resolver. It must NEVER be
// used for public queries or for writing V2..V7 segments.
func (m *Manager) iterateEventLogsAllowOmittedTxHash(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if m == nil {
		return nil
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: event log manager range [%d,%d] is inverted", fromBlock, toBlock)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return err
	}
	if canonical, err := m.eventSourcesCanonical(manifest, fromBlock, toBlock); err != nil {
		return err
	} else if !canonical {
		return fmt.Errorf("snapshots: event source range [%d,%d] is not locally canonical", fromBlock, toBlock)
	}
	refs, err := m.eventLogRefsForQuery(manifest, fromBlock, toBlock, filter)
	if err != nil {
		return err
	}
	return m.iterateEventLogRefsWithOptions(context.Background(), refs, fromBlock, toBlock, filter, true, nil, true, fn)
}

func iterateEventLogBuildSource(reader rawdb.EventLogReader, fromBlock, toBlock uint64, allowOmittedTxHash bool, fn func(EventLog) (bool, error)) error {
	if allowOmittedTxHash {
		// Only concrete *Manager (never arbitrary structs embedding *Manager)
		// implicitly uses omitted-txHash iteration so custom IterateEventLogs
		// overrides on embedding wrappers are never silently bypassed.
		if m, ok := reader.(*Manager); ok {
			return m.iterateEventLogsAllowOmittedTxHash(fromBlock, toBlock, EventLogFilter{}, fn)
		}
		if optIn, ok := reader.(eventLogOmittedTxHashOptInReader); ok {
			return optIn.iterateEventLogsAllowOmittedTxHashOptIn(fromBlock, toBlock, EventLogFilter{}, fn)
		}
	}
	return reader.IterateEventLogs(fromBlock, toBlock, EventLogFilter{}, fn)
}

// BuildEventLogV8SegmentFromReader writes a txDict-free V8 event-log segment
// (2048-row columnar Zstd-Better row frames without txID, 128 KiB raw-data
// Zstd-Better payload frames, and Lookup V5 unified 32B topic dictionary).
func BuildEventLogV8SegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeys(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV8Version, eventLogPayloadWorkers())
	return ref, err
}

func buildEventLogV8PairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, EventLogSegmentV8Version, workers, nil)
}

// encodeEventLogV8Rows encodes a V8 row frame in columnar layout identical to
// V7 except Column 4 (txID deltas) is omitted because V8 is txDict-free and
// resolves canonical txHash values from ancient/v2/bodies on read.
func encodeEventLogV8Rows(rows []eventLogV3Row) ([]byte, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	raw := make([]byte, 0, len(rows)*12)

	// Column 1: blockID deltas.
	for i, row := range rows {
		v := row.blockID
		if i > 0 {
			if row.blockID < rows[i-1].blockID {
				return nil, errors.New("snapshots: V8 row blockID regressed")
			}
			v = row.blockID - rows[i-1].blockID
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 2: txIndex (delta within same block, raw on new block).
	for i, row := range rows {
		v := row.txIndex
		if i > 0 && row.blockID == rows[i-1].blockID {
			if row.txIndex < rows[i-1].txIndex {
				return nil, errors.New("snapshots: V8 row txIndex regressed within block")
			}
			v = row.txIndex - rows[i-1].txIndex
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 3: logIndex (delta within same block+tx, raw on new block or new tx).
	for i, row := range rows {
		v := row.logIndex
		if i > 0 && row.blockID == rows[i-1].blockID && row.txIndex == rows[i-1].txIndex {
			if row.logIndex < rows[i-1].logIndex {
				return nil, errors.New("snapshots: V8 row logIndex regressed within transaction")
			}
			v = row.logIndex - rows[i-1].logIndex
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 4 (V8): addressID (raw for row 0, zigzag delta thereafter).
	for i, row := range rows {
		v := row.addressID
		if i > 0 {
			v = zigzagEncodeDelta(row.addressID, rows[i-1].addressID)
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 5 (V8): row 0 payloadOffset + payloadFrame deltas (strictly contiguous).
	raw = binary.AppendUvarint(raw, rows[0].payloadOffset)
	for i, row := range rows {
		v := row.payloadFrame
		if i > 0 {
			if row.payloadFrame < rows[i-1].payloadFrame {
				return nil, errors.New("snapshots: V8 row payloadFrame regressed")
			}
			v = row.payloadFrame - rows[i-1].payloadFrame
			var wantOffset uint64
			if v == 0 {
				var overflow bool
				wantOffset, overflow = checkedAdd(rows[i-1].payloadOffset, rows[i-1].payloadLength)
				if overflow {
					return nil, errors.New("snapshots: V8 row payloadOffset overflow")
				}
			}
			if row.payloadOffset != wantOffset {
				return nil, fmt.Errorf("snapshots: V8 row %d payloadOffset %d != expected %d", i, row.payloadOffset, wantOffset)
			}
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 6 (V8): payloadLength.
	for _, row := range rows {
		raw = binary.AppendUvarint(raw, row.payloadLength)
	}
	// Column 7 (V8): topic counts + per-position topicID columns.
	maxTopics := 0
	for _, row := range rows {
		raw = binary.AppendUvarint(raw, uint64(len(row.topicIDs)))
		if len(row.topicIDs) > maxTopics {
			maxTopics = len(row.topicIDs)
		}
	}
	for pos := 0; pos < maxTopics; pos++ {
		havePrev := false
		var prevTopic uint64
		for _, row := range rows {
			if pos >= len(row.topicIDs) {
				continue
			}
			tid := row.topicIDs[pos]
			if !havePrev {
				raw = binary.AppendUvarint(raw, tid)
				havePrev = true
			} else {
				raw = binary.AppendUvarint(raw, zigzagEncodeDelta(tid, prevTopic))
			}
			prevTopic = tid
		}
	}
	return raw, nil
}

// decodeEventLogV8Rows decodes a txID-free columnar V8 row frame into count rows.
// Every decoded row has row.txID == 0.
func decodeEventLogV8Rows(raw []byte, count int) ([]eventLogV3Row, int, error) {
	if count == 0 {
		if len(raw) != 0 {
			return nil, 0, errors.New("V8 empty row frame has trailing bytes")
		}
		return nil, 0, nil
	}
	rows := make([]eventLogV3Row, count)
	reader := bytes.NewReader(raw)

	// Column 1: blockID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].blockID < v {
				return nil, 0, errors.New("V8 blockID overflow")
			}
			v += rows[i-1].blockID
		}
		rows[i].blockID = v
	}
	// Column 2: txIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID {
			if math.MaxUint64-rows[i-1].txIndex < v {
				return nil, 0, errors.New("V8 txIndex overflow")
			}
			v += rows[i-1].txIndex
		}
		rows[i].txIndex = v
	}
	// Column 3: logIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID && rows[i].txIndex == rows[i-1].txIndex {
			if math.MaxUint64-rows[i-1].logIndex < v {
				return nil, 0, errors.New("V8 logIndex overflow")
			}
			v += rows[i-1].logIndex
		}
		rows[i].logIndex = v
	}
	// Column 4 (V8): addressID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			var decErr error
			v, decErr = zigzagDecodeDelta(v, rows[i-1].addressID)
			if decErr != nil {
				return nil, 0, fmt.Errorf("V8 addressID: %w", decErr)
			}
		}
		rows[i].addressID = v
	}
	// Column 5 (V8): row 0 payloadOffset + payloadFrame deltas.
	firstPayloadOffset, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, 0, err
	}
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].payloadFrame < v {
				return nil, 0, errors.New("V8 payloadFrame overflow")
			}
			v += rows[i-1].payloadFrame
		}
		rows[i].payloadFrame = v
	}
	// Column 6 (V8): payloadLength + deterministic payloadOffset reconstruction.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		rows[i].payloadLength = v
		if i == 0 {
			rows[i].payloadOffset = firstPayloadOffset
		} else if rows[i].payloadFrame == rows[i-1].payloadFrame {
			nextOff, overflow := checkedAdd(rows[i-1].payloadOffset, rows[i-1].payloadLength)
			if overflow {
				return nil, 0, errors.New("V8 payloadOffset overflow")
			}
			rows[i].payloadOffset = nextOff
		} else {
			rows[i].payloadOffset = 0
		}
	}
	// Column 7 (V8): topic counts + per-position topicIDs.
	topicCounts := make([]int, count)
	var totalTopics uint64
	maxTopics := 0
	for i := 0; i < count; i++ {
		tc, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if tc > uint64(reader.Len()) || tc > uint64(math.MaxInt) {
			return nil, 0, errors.New("V8 topic dictionary id count exceeds row frame")
		}
		nextTotal, overflow := checkedAdd(totalTopics, tc)
		if overflow || nextTotal > uint64(reader.Len()) {
			return nil, 0, errors.New("V8 total topic ids exceed row frame")
		}
		totalTopics = nextTotal
		n := int(tc)
		topicCounts[i] = n
		if n > maxTopics {
			maxTopics = n
		}
	}
	var topicSlab []uint64
	if totalTopics > 0 {
		topicSlab = make([]uint64, int(totalTopics))
		cursor := 0
		for i := 0; i < count; i++ {
			n := topicCounts[i]
			if n > 0 {
				rows[i].topicIDs = topicSlab[cursor : cursor+n : cursor+n]
				cursor += n
			}
		}
		for pos := 0; pos < maxTopics; pos++ {
			havePrev := false
			var prevTopic uint64
			for i := 0; i < count; i++ {
				if pos >= len(rows[i].topicIDs) {
					continue
				}
				v, err := binary.ReadUvarint(reader)
				if err != nil {
					return nil, 0, err
				}
				if !havePrev {
					havePrev = true
				} else {
					var decErr error
					v, decErr = zigzagDecodeDelta(v, prevTopic)
					if decErr != nil {
						return nil, 0, fmt.Errorf("V8 topicID: %w", decErr)
					}
				}
				rows[i].topicIDs[pos] = v
				prevTopic = v
			}
		}
	}
	if reader.Len() != 0 {
		return nil, 0, errors.New("V8 row frame has trailing bytes")
	}
	return rows, cap(topicSlab) * 8, nil
}

type eventLogV8MatchedRow struct {
	row       eventLogV3Row
	blockNum  uint64
	blockHash common.Hash
	address   common.Address
	topics    [][]byte
}

func (s *EventLogSegment) iterateEventLogV8FullScan(ctx context.Context, fromBlock, toBlock uint64, filter EventLogFilter, resolver EventLogTxHashResolver, allowOmittedTxHash bool, fn func(EventLog) (bool, error)) error {
	if !allowOmittedTxHash && resolver == nil {
		return errEventLogV8RequiresResolver
	}
	fromRow, toRow, err := s.eventLogV4QueryRowRange(fromBlock, toBlock)
	if err != nil {
		return err
	}
	if fromRow >= toRow {
		return nil
	}
	batchRows := make([]eventLogV3Row, 0, min(toRow-fromRow, uint64(eventLogV8MaterializeBatchSize)))
	for start := fromRow; start < toRow; {
		if err := ctx.Err(); err != nil {
			return err
		}
		batchRows = batchRows[:0]
		limit := min(start+uint64(eventLogV8MaterializeBatchSize), toRow)
		var readErr error
		for i := start; i < limit; i++ {
			row, rerr := s.readEventLogV3Row(i)
			if rerr != nil {
				readErr = rerr
				break
			}
			batchRows = append(batchRows, row)
		}
		if len(batchRows) == 0 && readErr != nil {
			return readErr
		}
		cont, err := s.emitEventLogV8Batch(ctx, batchRows, nil, fromBlock, toBlock, filter, resolver, allowOmittedTxHash, false, fn)
		if err != nil || !cont {
			return err
		}
		start += uint64(len(batchRows))
		if readErr != nil {
			return readErr
		}
	}
	return nil
}

func (s *EventLogSegment) iterateEventLogV8ByLookup(ctx context.Context, fromBlock, toBlock uint64, filter EventLogFilter, resolver EventLogTxHashResolver, allowOmittedTxHash bool, fn func(EventLog) (bool, error)) (bool, error) {
	if !eventLogFilterHasLookupConstraint(filter) {
		return false, nil
	}
	if !allowOmittedTxHash && resolver == nil {
		return true, errEventLogV8RequiresResolver
	}
	fromRow, toRow, err := s.eventLogV4QueryRowRange(fromBlock, toBlock)
	if err != nil {
		return true, err
	}
	if fromRow >= toRow {
		return true, nil
	}
	rows, ok, err := s.lookupEventLogV3CandidateRowsInRange(filter, fromRow, toRow)
	if err != nil || !ok {
		return ok, err
	}
	batchRows := make([]eventLogV3Row, 0, min(len(rows), eventLogV8MaterializeBatchSize))
	for start := 0; start < len(rows); {
		if err := ctx.Err(); err != nil {
			return true, err
		}
		batchRows = batchRows[:0]
		limit := min(start+eventLogV8MaterializeBatchSize, len(rows))
		var readErr error
		for pos := start; pos < limit; pos++ {
			row, rerr := s.readEventLogV3Row(rows[pos])
			if rerr != nil {
				readErr = rerr
				break
			}
			batchRows = append(batchRows, row)
		}
		if len(batchRows) == 0 && readErr != nil {
			return true, readErr
		}
		cont, err := s.emitEventLogV8Batch(ctx, batchRows, rows[start:start+len(batchRows)], fromBlock, toBlock, filter, resolver, allowOmittedTxHash, true, fn)
		if err != nil || !cont {
			return true, err
		}
		start += len(batchRows)
		if readErr != nil {
			return true, readErr
		}
	}
	return true, nil
}

// emitEventLogV8Batch applies filter-before-hydrate over a batch of V8 rows:
//   1. Prefetch topic dictionary entries in parallel.
//   2. Filter by blockNum, address, and topics BEFORE requesting any txHash.
//   3. Resolve canonical txHashes for matched (blockNum, txIndex) pairs in one
//      batched call to resolver.ResolveBlockTxHashes (failing closed on nil
//      resolver or any missing hash).
//   4. Decode payloads, verify canonical payload invariants, and stream to fn.
func (s *EventLogSegment) emitEventLogV8Batch(
	ctx context.Context,
	batchRows []eventLogV3Row,
	rowIndices []uint64,
	fromBlock, toBlock uint64,
	filter EventLogFilter,
	resolver EventLogTxHashResolver,
	allowOmittedTxHash bool,
	strictLookupMatch bool,
	fn func(EventLog) (bool, error),
) (bool, error) {
	resolvedTopics := s.prefetchEventLogV4TopicsForBatch(batchRows)
	matched := make([]eventLogV8MatchedRow, 0, len(batchRows))
	var (
		wantedReqs []EventLogBlockTxHashRequest
		wantedIdx  map[uint64]int
		preErr     error
	)

	for idx, row := range batchRows {
		if row.blockID >= s.v3.blockCount || row.txID != 0 || row.addressID >= s.v3.addressCount || row.payloadFrame >= s.v3.payloadFrames {
			preErr = errors.New("snapshots: V8 row dictionary id outside bounds")
			break
		}
		blockNum, blockHash, err := s.readEventLogV3Block(row.blockID)
		if err != nil {
			preErr = err
			break
		}
		if blockNum < fromBlock || blockNum > toBlock {
			continue
		}
		addressRaw, err := s.readEventLogV3Address(row.addressID)
		if err != nil {
			preErr = err
			break
		}
		address := common.BytesToAddress(addressRaw)
		if !eventLogAddressMatches(filter, address) {
			if strictLookupMatch {
				preErr = fmt.Errorf("snapshots: V8 lookup row %d does not match filter", rowIndices[idx])
				break
			}
			continue
		}
		topics := make([][]byte, len(row.topicIDs))
		topicErr := error(nil)
		for pos, topicID := range row.topicIDs {
			if topicID >= s.v3.topicCount {
				topicErr = errors.New("snapshots: V8 row topic dictionary id outside bounds")
				break
			}
			key, ok := resolvedTopics[topicID]
			if !ok {
				key, topicErr = s.readEventLogV4Topic(topicID)
				if topicErr != nil {
					break
				}
			}
			if s.v3.topicLookupVersion == eventLogLookupV5Format {
				topics[pos] = append([]byte(nil), key...)
			} else {
				if binary.BigEndian.Uint64(key[:8]) != uint64(pos) {
					topicErr = errors.New("snapshots: V8 row topic dictionary position mismatch")
					break
				}
				topics[pos] = append([]byte(nil), key[8:]...)
			}
		}
		if topicErr != nil {
			preErr = topicErr
			break
		}
		if !eventLogTopicsMatch(filter.Topics, topics) {
			if strictLookupMatch {
				preErr = fmt.Errorf("snapshots: V8 lookup row %d does not match filter", rowIndices[idx])
				break
			}
			continue
		}
		if !allowOmittedTxHash {
			if blockHash == (common.Hash{}) {
				preErr = fmt.Errorf("snapshots: V8 block %d has zero block hash", blockNum)
				break
			}
			if wantedIdx == nil {
				wantedIdx = make(map[uint64]int)
			}
			pos, exists := wantedIdx[blockNum]
			if !exists {
				pos = len(wantedReqs)
				wantedIdx[blockNum] = pos
				wantedReqs = append(wantedReqs, EventLogBlockTxHashRequest{
					BlockNum:  blockNum,
					BlockHash: blockHash,
					TxIndices: []uint64{row.txIndex},
				})
			} else {
				req := &wantedReqs[pos]
				if req.BlockHash != blockHash {
					preErr = fmt.Errorf("snapshots: V8 block %d has inconsistent block hashes (%x vs %x)", blockNum, req.BlockHash, blockHash)
					break
				}
				if n := len(req.TxIndices); n == 0 || req.TxIndices[n-1] != row.txIndex {
					req.TxIndices = append(req.TxIndices, row.txIndex)
				}
			}
		}
		matched = append(matched, eventLogV8MatchedRow{
			row:       row,
			blockNum:  blockNum,
			blockHash: blockHash,
			address:   address,
			topics:    topics,
		})
	}

	var resolvedHashes map[uint64]map[uint64]common.Hash
	if !allowOmittedTxHash && len(wantedReqs) > 0 {
		if resolver == nil {
			return false, errEventLogV8RequiresResolver
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var err error
		resolvedHashes, err = resolver.ResolveBlockTxHashes(ctx, wantedReqs)
		if err != nil {
			return false, err
		}
		if err := ctx.Err(); err != nil {
			return false, err
		}
	}

	for _, cand := range matched {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var txHash common.Hash
		if !allowOmittedTxHash {
			blockMap, ok := resolvedHashes[cand.blockNum]
			if !ok {
				return false, fmt.Errorf("snapshots: missing resolved txHash for block=%d txIndex=%d", cand.blockNum, cand.row.txIndex)
			}
			txHash, ok = blockMap[cand.row.txIndex]
			if !ok {
				return false, fmt.Errorf("snapshots: missing resolved txHash for block=%d txIndex=%d", cand.blockNum, cand.row.txIndex)
			}
		}
		decoded, err := s.readEventLogV3PayloadFrame(cand.row.payloadFrame)
		if err != nil {
			return false, err
		}
		end, overflow := checkedAdd(cand.row.payloadOffset, cand.row.payloadLength)
		if overflow || end > uint64(len(decoded)) {
			return false, errors.New("snapshots: V8 payload slice outside frame")
		}
		var log corepb.TransactionInfo_Log
		if err := decodeEventLogV7Payload(decoded[cand.row.payloadOffset:end], &log); err != nil {
			return false, err
		}
		if len(log.Topics) != 0 {
			return false, errors.New("snapshots: V8 payload unexpectedly contains topics")
		}
		log.Address = eventLogV3PayloadAddress(cand.address)
		log.Topics = cand.topics
		entry := eventLogIndexEntry{
			blockNum:  cand.blockNum,
			txIndex:   cand.row.txIndex,
			logIndex:  cand.row.logIndex,
			txHash:    txHash,
			blockHash: cand.blockHash,
			address:   cand.address,
		}
		if err := validateEventLogPayload(entry, &log, "V8 event log read"); err != nil {
			return false, err
		}
		cont, err := fn(EventLog{
			BlockNum:  cand.blockNum,
			TxIndex:   cand.row.txIndex,
			LogIndex:  cand.row.logIndex,
			TxHash:    txHash,
			BlockHash: cand.blockHash,
			Address:   cand.address,
			Log:       &log,
		})
		if err != nil || !cont {
			return false, err
		}
	}
	if preErr != nil {
		return false, preErr
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return true, nil
}

// writeEventLogV8RowFrame encodes a V8 row frame with Zstd-Better (or raw if
// not smaller), writes it to dst, and returns its frame directory entry with
// dataOff relative to the start of rowData.
func writeEventLogV8RowFrame(dst *os.File, firstRow uint64, rows []eventLogV3Row) (eventLogV3Frame, error) {
	raw, err := encodeEventLogV8Rows(rows)
	if err != nil {
		return eventLogV3Frame{}, err
	}
	if len(raw) >= int(eventLogV5FrameStoredRaw) {
		return eventLogV3Frame{}, errors.New("snapshots: V8 row frame exceeds uint32 length limit")
	}
	enc, _, err := cbBetterCodec()
	if err != nil {
		return eventLogV3Frame{}, err
	}
	stored := raw
	storedLen := uint32(len(raw)) | eventLogV5FrameStoredRaw
	compressed := enc.EncodeAll(raw, nil)
	if len(compressed) < len(raw) && len(compressed) < int(eventLogV5FrameStoredRaw) {
		stored = compressed
		storedLen = uint32(len(compressed))
	}
	off, err := dst.Seek(0, io.SeekCurrent)
	if err != nil {
		return eventLogV3Frame{}, err
	}
	if _, err := dst.Write(stored); err != nil {
		return eventLogV3Frame{}, err
	}
	return eventLogV3Frame{
		firstRow: firstRow,
		dataOff:  uint64(off),
		dataLen:  storedLen,
		rowCount: uint32(len(rows)),
		checksum: crc32.ChecksumIEEE(raw),
		rawLen:   uint32(len(raw)),
	}, nil
}

// copyRelocatedEventLogPayloadDir copies a payload frame directory while
// relocating each entry's absolute dataOff from srcPayloadDataOff to
// dstPayloadDataOff. Payload data bytes themselves are untouched.
func copyRelocatedEventLogPayloadDir(dst io.Writer, src io.ReaderAt, srcDirOff, srcDirLen, srcPayloadDataOff, srcPayloadDataLen, dstPayloadDataOff, expectedFrames uint64) error {
	count, err := readEventLogUint64At(src, srcDirOff)
	if err != nil {
		return err
	}
	if count != expectedFrames {
		return fmt.Errorf("snapshots: payload dir count %d != expected %d", count, expectedFrames)
	}
	wantDirLen, overflow := checkedMul(count, eventLogV3FrameDirEntry)
	wantDirLen, addOverflow := checkedAdd(8, wantDirLen)
	if overflow || addOverflow || wantDirLen != srcDirLen {
		return errors.New("snapshots: invalid payload dir length")
	}
	if err := binary.Write(dst, binary.BigEndian, count); err != nil {
		return err
	}
	srcPayloadEnd, endOverflow := checkedAdd(srcPayloadDataOff, srcPayloadDataLen)
	if endOverflow {
		return errors.New("snapshots: source payload data range overflow")
	}
	var raw [eventLogV3FrameDirEntry]byte
	for i := uint64(0); i < count; i++ {
		if _, err := src.ReadAt(raw[:], int64(srcDirOff+8+i*eventLogV3FrameDirEntry)); err != nil {
			return err
		}
		oldOff := binary.BigEndian.Uint64(raw[8:16])
		dataLen := uint64(binary.BigEndian.Uint32(raw[16:20]))
		endOff, ov := checkedAdd(oldOff, dataLen)
		if ov || oldOff < srcPayloadDataOff || endOff > srcPayloadEnd {
			return fmt.Errorf("snapshots: payload frame %d outside source payload section", i)
		}
		relOff := oldOff - srcPayloadDataOff
		newOff, ov := checkedAdd(dstPayloadDataOff, relOff)
		if ov {
			return errors.New("snapshots: relocated payload frame offset overflow")
		}
		binary.BigEndian.PutUint64(raw[8:16], newOff)
		if _, err := dst.Write(raw[:]); err != nil {
			return err
		}
	}
	return nil
}

// copyRelocatedEventLogLookupV5 copies a Lookup V5 section without decoding
// key blocks or postings. Only the small block directory's absolute dataOff
// fields (and their per-entry CRC32s) are relocated from srcSectionOff to
// dstSectionOff; the header, keyData, packedFrames, packedPostings, bigChunks,
// and bigChunkData are copied byte-for-byte.
func copyRelocatedEventLogLookupV5(dst io.Writer, src io.ReaderAt, srcSectionOff, srcSectionLen, srcFileSize, dstSectionOff uint64, keySize int, unified bool) error {
	lh, err := readEventLogLookupV5Header(src, srcSectionOff, srcSectionLen, srcFileSize, keySize, unified)
	if err != nil {
		return err
	}
	var hdrRaw [eventLogLookupV5HeaderSize]byte
	if _, err := src.ReadAt(hdrRaw[:], int64(srcSectionOff)); err != nil {
		return err
	}
	if _, err := dst.Write(hdrRaw[:]); err != nil {
		return err
	}

	oldKeyDataBase := srcSectionOff + eventLogLookupV5HeaderSize + lh.blockDirLen
	newKeyDataBase := dstSectionOff + eventLogLookupV5HeaderSize + lh.blockDirLen
	oldKeyDataEnd, ov := checkedAdd(oldKeyDataBase, lh.keyDataLen)
	if ov || oldKeyDataEnd > srcSectionOff+srcSectionLen {
		return errors.New("snapshots: Lookup V5 key data range outside section")
	}

	entrySize := uint64(lh.keySize) + eventLogLookupV5BlockTail
	entryBuf := make([]byte, entrySize)
	for b := uint64(0); b < lh.blockCount; b++ {
		if _, err := src.ReadAt(entryBuf, int64(srcSectionOff+eventLogLookupV5HeaderSize+b*entrySize)); err != nil {
			return err
		}
		firstKey := entryBuf[:lh.keySize]
		tail := entryBuf[lh.keySize:]
		wantCRC := binary.BigEndian.Uint32(tail[32:36])
		checkCRC := crc32.NewIEEE()
		_, _ = checkCRC.Write(firstKey)
		_, _ = checkCRC.Write(tail[:32])
		if checkCRC.Sum32() != wantCRC {
			return fmt.Errorf("snapshots: Lookup V5 block %d directory CRC mismatch during relocation", b)
		}
		oldDataOff := binary.BigEndian.Uint64(tail[0:8])
		storedLen := uint64(binary.BigEndian.Uint32(tail[8:12]) &^ eventLogLookupV5StoredRaw)
		endOff, ov := checkedAdd(oldDataOff, storedLen)
		if ov || oldDataOff < oldKeyDataBase || endOff > oldKeyDataEnd {
			return fmt.Errorf("snapshots: Lookup V5 block %d outside key data during relocation", b)
		}
		relOff := oldDataOff - oldKeyDataBase
		newDataOff, ov := checkedAdd(newKeyDataBase, relOff)
		if ov {
			return errors.New("snapshots: Lookup V5 relocated key block offset overflow")
		}
		binary.BigEndian.PutUint64(tail[0:8], newDataOff)
		newCRC := crc32.NewIEEE()
		_, _ = newCRC.Write(firstKey)
		_, _ = newCRC.Write(tail[:32])
		binary.BigEndian.PutUint32(tail[32:36], newCRC.Sum32())
		if _, err := dst.Write(entryBuf); err != nil {
			return err
		}
	}

	tailLen := srcSectionLen - eventLogLookupV5HeaderSize - lh.blockDirLen
	if tailLen > 0 {
		if _, err := io.CopyN(dst, io.NewSectionReader(src, int64(oldKeyDataBase), int64(tailLen)), int64(tailLen)); err != nil {
			return err
		}
	}
	return nil
}

// copyEventLogSectionVerbatim copies [offset, offset+length) from src to dst.
func copyEventLogSectionVerbatim(dst io.Writer, src io.ReaderAt, offset, length uint64) error {
	if length == 0 {
		return nil
	}
	_, err := io.CopyN(dst, io.NewSectionReader(src, int64(offset), int64(length)), int64(length))
	return err
}

type eventLogSingleSegmentReader struct {
	ctx context.Context
	seg *EventLogSegment
}

func (r eventLogSingleSegmentReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if r.seg == nil {
		return false, errors.New("snapshots: nil event-log source segment")
	}
	return fromBlock == r.seg.header.fromBlock && toBlock == r.seg.header.toBlock, nil
}

func (r eventLogSingleSegmentReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	var seen uint64
	return r.seg.IterateLogs(fromBlock, toBlock, filter, func(row EventLog) (bool, error) {
		if seen&255 == 0 && r.ctx != nil {
			if err := r.ctx.Err(); err != nil {
				return false, err
			}
		}
		seen++
		return fn(row)
	})
}

type eventLogV8UnverifiedRetainedEntry struct {
	Path  string `json:"path"`
	State string `json:"state"`
}

type eventLogV8UnverifiedRetainedMarker struct {
	Version int                                 `json:"version"`
	Paths   []string                            `json:"paths,omitempty"`
	Entries []eventLogV8UnverifiedRetainedEntry `json:"entries,omitempty"`
}

func validateEventLogV8MarkerRelPath(rel string) (string, error) {
	if rel == "" {
		return "", errors.New("snapshots: empty path in event-log V8 unverified-retained marker")
	}
	if strings.ContainsRune(rel, '\x00') {
		return "", fmt.Errorf("snapshots: invalid path %q in event-log V8 unverified-retained marker", rel)
	}
	cleaned := filepath.ToSlash(filepath.Clean(rel))
	if cleaned == "" || cleaned == "." || cleaned == ".." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "/") || hasParentDir(cleaned) || cleaned != rel {
		return "", fmt.Errorf("snapshots: non-canonical path %q in event-log V8 unverified-retained marker", rel)
	}
	if !isCleanRelativeSlashPath(rel) && (filepath.IsAbs(rel) || filepath.Clean(rel) != rel || rel == "." || hasParentDir(rel)) {
		return "", fmt.Errorf("snapshots: non-canonical path %q in event-log V8 unverified-retained marker", rel)
	}
	return cleaned, nil
}

func validateEventLogV8MarkerState(state string) error {
	switch state {
	case eventLogV8RetainedStatePending, eventLogV8RetainedStateVerifiedForRemoval:
		return nil
	default:
		return fmt.Errorf("snapshots: unsupported state %q in %s", state, eventLogV8UnverifiedRetainedFile)
	}
}

func loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot string) (map[string]string, error) {
	markerPath := filepath.Join(canonRoot, eventLogV8UnverifiedRetainedFile)
	info, err := os.Lstat(markerPath)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("snapshots: stat %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("snapshots: %s is not a regular file", eventLogV8UnverifiedRetainedFile)
	}
	raw, err := os.ReadFile(markerPath)
	if err != nil {
		return nil, fmt.Errorf("snapshots: read %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var marker eventLogV8UnverifiedRetainedMarker
	if err := dec.Decode(&marker); err != nil {
		return nil, fmt.Errorf("snapshots: parse %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("snapshots: parse %s: trailing data", eventLogV8UnverifiedRetainedFile)
	}
	switch marker.Version {
	case eventLogV8UnverifiedRetainedVersionV1:
		if len(marker.Entries) != 0 {
			return nil, fmt.Errorf("snapshots: %s v1 unexpectedly contains v2 entries", eventLogV8UnverifiedRetainedFile)
		}
		if len(marker.Paths) == 0 {
			return nil, nil
		}
		out := make(map[string]string, len(marker.Paths))
		for _, p := range marker.Paths {
			norm, err := validateEventLogV8MarkerRelPath(p)
			if err != nil {
				return nil, err
			}
			out[norm] = eventLogV8RetainedStatePending
		}
		return out, nil
	case eventLogV8UnverifiedRetainedVersion:
		if len(marker.Paths) != 0 {
			return nil, fmt.Errorf("snapshots: %s v2 unexpectedly contains v1 paths", eventLogV8UnverifiedRetainedFile)
		}
		if len(marker.Entries) == 0 {
			return nil, nil
		}
		out := make(map[string]string, len(marker.Entries))
		for _, e := range marker.Entries {
			norm, err := validateEventLogV8MarkerRelPath(e.Path)
			if err != nil {
				return nil, err
			}
			if err := validateEventLogV8MarkerState(e.State); err != nil {
				return nil, err
			}
			if _, dup := out[norm]; dup {
				return nil, fmt.Errorf("snapshots: duplicate path %q in %s", norm, eventLogV8UnverifiedRetainedFile)
			}
			out[norm] = e.State
		}
		return out, nil
	default:
		return nil, fmt.Errorf("snapshots: unsupported %s version %d", eventLogV8UnverifiedRetainedFile, marker.Version)
	}
}

func loadEventLogV8UnverifiedRetainedStates(dir string) (map[string]string, error) {
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()
	return loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
}

func loadEventLogV8UnverifiedRetained(dir string) (map[string]struct{}, error) {
	states, err := loadEventLogV8UnverifiedRetainedStates(dir)
	if err != nil || len(states) == 0 {
		return nil, err
	}
	out := make(map[string]struct{}, len(states))
	for p := range states {
		out[p] = struct{}{}
	}
	return out, nil
}

type eventLogV8UnverifiedRetainedProtection struct {
	relPaths  map[string]struct{}
	physPaths map[string]struct{}
	infos     snapshotFileIdentitySet
}

func (p *eventLogV8UnverifiedRetainedProtection) empty() bool {
	return p == nil || len(p.relPaths) == 0
}

func (p *eventLogV8UnverifiedRetainedProtection) protects(relPath, physPath string, info os.FileInfo) bool {
	if p == nil || len(p.relPaths) == 0 {
		return false
	}
	if relPath != "" {
		norm := filepath.ToSlash(filepath.Clean(relPath))
		if _, ok := p.relPaths[norm]; ok {
			return true
		}
	}
	if physPath != "" {
		if _, ok := p.physPaths[physPath]; ok {
			return true
		}
	}
	if info != nil && p.infos.contains(info) {
		return true
	}
	return false
}

func buildEventLogV8UnverifiedRetainedProtection(canonRoot string, states map[string]string) (*eventLogV8UnverifiedRetainedProtection, error) {
	if len(states) == 0 {
		return &eventLogV8UnverifiedRetainedProtection{}, nil
	}
	relSet := make(map[string]struct{}, len(states))
	prot := &eventLogV8UnverifiedRetainedProtection{
		relPaths:  relSet,
		physPaths: make(map[string]struct{}, len(states)),
	}
	for rel := range states {
		relSet[rel] = struct{}{}
		_, _, phys, pathErr := resolveValidatedSnapshotPath(canonRoot, rel)
		if pathErr != nil {
			return nil, fmt.Errorf("snapshots: resolve unverified-retained event-log path %q: %w", rel, pathErr)
		}
		prot.physPaths[phys] = struct{}{}
		st, statErr := os.Lstat(phys)
		if statErr == nil && st.Mode().IsRegular() {
			prot.infos.add(st)
		} else if statErr != nil && !os.IsNotExist(statErr) {
			return nil, fmt.Errorf("snapshots: stat unverified-retained event-log path %q: %w", rel, statErr)
		}
	}
	return prot, nil
}

func loadEventLogV8UnverifiedRetainedProtection(canonRoot string) (*eventLogV8UnverifiedRetainedProtection, error) {
	states, err := loadEventLogV8UnverifiedRetainedStates(canonRoot)
	if err != nil {
		return nil, err
	}
	return buildEventLogV8UnverifiedRetainedProtection(canonRoot, states)
}

// eventLogV8UnverifiedRetainedSnapshot caches the parsed retention marker plus
// its os.Lstat fingerprint so per-file deletion/trim loops only re-parse JSON
// if a cheap Lstat shows the marker file appeared, disappeared, or changed.
type eventLogV8UnverifiedRetainedSnapshot struct {
	markerPath  string
	exists      bool
	fp          verifiedSnapshotFileFingerprint
	prot        *eventLogV8UnverifiedRetainedProtection
	pendingProt *eventLogV8UnverifiedRetainedProtection
}

func loadEventLogV8UnverifiedRetainedSnapshot(canonRoot string) (*eventLogV8UnverifiedRetainedSnapshot, error) {
	markerPath := filepath.Join(canonRoot, eventLogV8UnverifiedRetainedFile)
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()

	info, err := os.Lstat(markerPath)
	if os.IsNotExist(err) {
		return &eventLogV8UnverifiedRetainedSnapshot{
			markerPath:  markerPath,
			exists:      false,
			prot:        &eventLogV8UnverifiedRetainedProtection{},
			pendingProt: &eventLogV8UnverifiedRetainedProtection{},
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("snapshots: stat %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("snapshots: %s is not a regular file", eventLogV8UnverifiedRetainedFile)
	}
	states, err := loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
	if err != nil {
		return nil, err
	}
	prot, err := buildEventLogV8UnverifiedRetainedProtection(canonRoot, states)
	if err != nil {
		return nil, err
	}
	pendingStates := make(map[string]string, len(states))
	for rel, state := range states {
		if state == eventLogV8RetainedStatePending {
			pendingStates[rel] = state
		}
	}
	pendingProt, err := buildEventLogV8UnverifiedRetainedProtection(canonRoot, pendingStates)
	if err != nil {
		return nil, err
	}
	return &eventLogV8UnverifiedRetainedSnapshot{
		markerPath:  markerPath,
		exists:      true,
		fp:          snapshotFileFingerprint(info),
		prot:        prot,
		pendingProt: pendingProt,
	}, nil
}

func (s *eventLogV8UnverifiedRetainedSnapshot) refreshIfChanged(canonRoot string) error {
	if s == nil {
		return nil
	}
	st, err := os.Lstat(s.markerPath)
	if os.IsNotExist(err) {
		if !s.exists {
			return nil
		}
	} else if err != nil {
		return fmt.Errorf("snapshots: stat %s: %w", eventLogV8UnverifiedRetainedFile, err)
	} else if s.exists && st.Mode().IsRegular() && snapshotFileIdentityMatches(s.fp, snapshotFileFingerprint(st)) {
		return nil
	}
	fresh, err := loadEventLogV8UnverifiedRetainedSnapshot(canonRoot)
	if err != nil {
		return err
	}
	*s = *fresh
	return nil
}

func (s *eventLogV8UnverifiedRetainedSnapshot) protectsFresh(canonRoot, relPath, physPath string, curInfo os.FileInfo) (bool, error) {
	if s == nil {
		prot, err := loadEventLogV8UnverifiedRetainedProtection(canonRoot)
		if err != nil {
			return true, err
		}
		return prot.protects(relPath, physPath, curInfo), nil
	}
	if err := s.refreshIfChanged(canonRoot); err != nil {
		return true, err
	}
	return s.prot.protects(relPath, physPath, curInfo), nil
}

// protectsPendingFresh checks relPath, resolved physPath, AND os.SameFile
// inode identity against ONLY entries currently marked "pending", refreshing
// lazily if os.Lstat detects marker file changes.
func (s *eventLogV8UnverifiedRetainedSnapshot) protectsPendingFresh(canonRoot, relPath, physPath string, curInfo os.FileInfo) (bool, error) {
	if s == nil {
		snap, err := loadEventLogV8UnverifiedRetainedSnapshot(canonRoot)
		if err != nil {
			return true, err
		}
		return snap.pendingProt.protects(relPath, physPath, curInfo), nil
	}
	if err := s.refreshIfChanged(canonRoot); err != nil {
		return true, err
	}
	return s.pendingProt.protects(relPath, physPath, curInfo), nil
}

func writeEventLogV8UnverifiedRetainedStatesLocked(canonRoot string, states map[string]string) error {
	markerPath := filepath.Join(canonRoot, eventLogV8UnverifiedRetainedFile)
	if len(states) == 0 {
		if err := os.Remove(markerPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("snapshots: remove empty %s: %w", eventLogV8UnverifiedRetainedFile, err)
		}
		return syncSnapshotDir(canonRoot)
	}
	paths := make([]string, 0, len(states))
	for p := range states {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	entries := make([]eventLogV8UnverifiedRetainedEntry, 0, len(paths))
	for _, p := range paths {
		entries = append(entries, eventLogV8UnverifiedRetainedEntry{
			Path:  p,
			State: states[p],
		})
	}
	raw, err := json.MarshalIndent(eventLogV8UnverifiedRetainedMarker{
		Version: eventLogV8UnverifiedRetainedVersion,
		Entries: entries,
	}, "", "  ")
	if err != nil {
		return fmt.Errorf("snapshots: marshal %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	raw = append(raw, '\n')
	tmp, err := os.CreateTemp(canonRoot, ".event-log-v8-unverified-retained-*.tmp")
	if err != nil {
		return fmt.Errorf("snapshots: create temp %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	tmpName := tmp.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(raw); err != nil {
		return fmt.Errorf("snapshots: write temp %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("snapshots: sync temp %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("snapshots: close temp %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	if err := os.Rename(tmpName, markerPath); err != nil {
		return fmt.Errorf("snapshots: publish %s: %w", eventLogV8UnverifiedRetainedFile, err)
	}
	cleanupTmp = false
	testEventLogV8MarkerWrites.Add(1)
	if hook := testEventLogV8MarkerPostRenameSyncHook; hook != nil {
		if err := hook(canonRoot); err != nil {
			return &eventLogV8MarkerPostRenameSyncError{
				err: fmt.Errorf("snapshots: sync dir after publishing %s: %w", eventLogV8UnverifiedRetainedFile, err),
			}
		}
	}
	if err := syncSnapshotDir(canonRoot); err != nil {
		return &eventLogV8MarkerPostRenameSyncError{
			err: fmt.Errorf("snapshots: sync dir after publishing %s: %w", eventLogV8UnverifiedRetainedFile, err),
		}
	}
	return nil
}

func addEventLogV8UnverifiedRetained(dir string, refs []SegmentRef) ([]string, error) {
	if len(refs) == 0 {
		return nil, nil
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()
	states, err := loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
	if err != nil {
		return nil, err
	}
	if states == nil {
		states = make(map[string]string, len(refs))
	}
	var added []string
	changed := false
	for _, ref := range refs {
		if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		// P1-03b: Validate original unmodified ref.Path BEFORE any path
		// normalization so non-canonical aliases like "event-log/./a.seg" are
		// always rejected instead of silently cleaned.
		normRel, pathErr := validateEventLogV8MarkerRelPath(ref.Path)
		if pathErr != nil {
			return nil, fmt.Errorf("snapshots: validate unverified-retained event-log path %q: %w", ref.Path, pathErr)
		}
		resolvedRel, _, _, pathErr := resolveValidatedSnapshotPath(canonRoot, normRel)
		if pathErr != nil {
			return nil, fmt.Errorf("snapshots: validate unverified-retained event-log path %q: %w", ref.Path, pathErr)
		}
		if resolvedRel != normRel {
			return nil, fmt.Errorf("snapshots: non-canonical unverified-retained event-log path %q", ref.Path)
		}
		if existing, exists := states[normRel]; exists {
			if existing != eventLogV8RetainedStatePending {
				states[normRel] = eventLogV8RetainedStatePending
				changed = true
			}
			continue
		}
		states[normRel] = eventLogV8RetainedStatePending
		added = append(added, normRel)
		changed = true
	}
	if !changed {
		return nil, nil
	}
	if err := writeEventLogV8UnverifiedRetainedStatesLocked(canonRoot, states); err != nil {
		return nil, err
	}
	return added, nil
}

// markEventLogV8RetainedVerifiedForRemoval durably transitions marked entries
// from "pending" to "verified_for_removal" AFTER full active V8 verification
// and 100% recoverability proof, immediately BEFORE unlinking them.
func markEventLogV8RetainedVerifiedForRemoval(dir string, paths []string) error {
	_, err := markEventLogV8RetainedVerifiedForRemovalWithDelta(dir, paths)
	return err
}

// markEventLogV8RetainedVerifiedForRemovalWithDelta performs a single atomic
// batch transition from "pending" to "verified_for_removal" and returns the
// exact normalized paths that were transitioned by this call so a post-
// promotion abort (including a post-rename directory sync error) can demote
// un-deleted paths back to "pending".
func markEventLogV8RetainedVerifiedForRemovalWithDelta(dir string, paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	validated := make([]string, 0, len(paths))
	for _, p := range paths {
		norm, err := validateEventLogV8MarkerRelPath(p)
		if err != nil {
			return nil, err
		}
		validated = append(validated, norm)
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()
	states, err := loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
	if err != nil {
		return nil, err
	}
	if len(states) == 0 {
		return nil, nil
	}
	var transitioned []string
	changed := false
	for _, norm := range validated {
		if cur, exists := states[norm]; exists && cur != eventLogV8RetainedStateVerifiedForRemoval {
			states[norm] = eventLogV8RetainedStateVerifiedForRemoval
			transitioned = append(transitioned, norm)
			changed = true
		}
	}
	if !changed {
		return nil, nil
	}
	if err := writeEventLogV8UnverifiedRetainedStatesLocked(canonRoot, states); err != nil {
		if isEventLogV8MarkerPostRenameSyncError(err) {
			return transitioned, err
		}
		return nil, err
	}
	return transitioned, nil
}

// demoteEventLogV8RetainedToPending rolls back promoted "verified_for_removal"
// entries back to "pending" when post-promotion revalidation or post-rename
// directory sync fails before unlinking them.
func demoteEventLogV8RetainedToPending(dir string, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	validated := make([]string, 0, len(paths))
	for _, p := range paths {
		norm, err := validateEventLogV8MarkerRelPath(p)
		if err != nil {
			return err
		}
		validated = append(validated, norm)
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()
	states, err := loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
	if err != nil {
		return err
	}
	if len(states) == 0 {
		return nil
	}
	changed := false
	for _, norm := range validated {
		if cur, exists := states[norm]; exists && cur == eventLogV8RetainedStateVerifiedForRemoval {
			states[norm] = eventLogV8RetainedStatePending
			changed = true
		}
	}
	if !changed {
		return nil
	}
	return writeEventLogV8UnverifiedRetainedStatesLocked(canonRoot, states)
}

func removeEventLogV8UnverifiedRetained(dir string, paths []string) error {
	return removeEventLogV8UnverifiedRetainedMatchingState(dir, paths, "")
}

// removeEventLogV8UnverifiedRetainedIfState removes each path from the V8
// unverified-retained marker ONLY if its recorded state matches wantState.
// This lets deferred retired trims clear "verified_for_removal" entries while
// never removing a "pending" entry.
func removeEventLogV8UnverifiedRetainedIfState(dir string, paths []string, wantState string) error {
	if wantState == "" {
		return errors.New("snapshots: empty marker state filter")
	}
	return removeEventLogV8UnverifiedRetainedMatchingState(dir, paths, wantState)
}

func removeEventLogV8UnverifiedRetainedMatchingState(dir string, paths []string, wantState string) error {
	if len(paths) == 0 {
		return nil
	}
	validated := make([]string, 0, len(paths))
	for _, p := range paths {
		norm, err := validateEventLogV8MarkerRelPath(p)
		if err != nil {
			return err
		}
		validated = append(validated, norm)
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}
	eventLogV8UnverifiedRetainedMu.Lock()
	defer eventLogV8UnverifiedRetainedMu.Unlock()
	states, err := loadEventLogV8UnverifiedRetainedStatesLocked(canonRoot)
	if err != nil {
		return err
	}
	if len(states) == 0 {
		return nil
	}
	changed := false
	for _, norm := range validated {
		cur, exists := states[norm]
		if !exists {
			continue
		}
		if wantState != "" && cur != wantState {
			continue
		}
		delete(states, norm)
		changed = true
	}
	if !changed {
		return nil
	}
	return writeEventLogV8UnverifiedRetainedStatesLocked(canonRoot, states)
}

func rollbackEventLogV8UnverifiedRetainedIfNotRetired(canonRoot string, addedPaths []string, currentRetired []SegmentRef) {
	if len(addedPaths) == 0 {
		return
	}
	retiredSet := make(map[string]struct{}, len(currentRetired))
	for _, ref := range currentRetired {
		if norm, err := validateEventLogV8MarkerRelPath(ref.Path); err == nil {
			retiredSet[norm] = struct{}{}
		}
	}
	var safe []string
	for _, p := range addedPaths {
		norm, err := validateEventLogV8MarkerRelPath(p)
		if err != nil {
			continue
		}
		if _, isRetired := retiredSet[norm]; !isRetired {
			safe = append(safe, norm)
		}
	}
	if len(safe) > 0 {
		_ = removeEventLogV8UnverifiedRetained(canonRoot, safe)
	}
}

func hashOpenFileSHA256Context(ctx context.Context, r io.ReaderAt, size uint64) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if size > math.MaxInt64 {
		return "", errors.New("snapshots: source file size overflows int64")
	}
	bufPtr := segmentHashCopyBufPool.Get().(*[]byte)
	defer segmentHashCopyBufPool.Put(bufPtr)
	h := sha256.New()
	sr := io.NewSectionReader(r, 0, int64(size))
	n, err := io.CopyBuffer(h, contextReader{ctx: ctx, r: sr}, *bufPtr)
	if err != nil {
		return "", err
	}
	if uint64(n) != size {
		return "", fmt.Errorf("snapshots: short source checksum read %d != %d", n, size)
	}
	return "sha256:" + hex.EncodeToString(h.Sum(nil)), nil
}

func eventLogMagicVersion(magic [8]byte) (uint32, bool) {
	switch magic {
	case eventLogMagicV1:
		return 1, true
	case eventLogMagicV2:
		return EventLogSegmentVersion, true
	case eventLogMagicV3:
		return EventLogSegmentV3Version, true
	case eventLogMagicV4:
		return EventLogSegmentV4Version, true
	case eventLogMagicV5:
		return EventLogSegmentV5Version, true
	case eventLogMagicV6:
		return EventLogSegmentV6Version, true
	case eventLogMagicV7:
		return EventLogSegmentV7Version, true
	case eventLogMagicV8:
		return EventLogSegmentV8Version, true
	default:
		return 0, false
	}
}

type eventLogSourceChecksumProof struct {
	ref       SegmentRef
	canonRoot string
	physPath  string
	file      *os.File
	openStat  os.FileInfo
	openFP    verifiedSnapshotFileFingerprint
	size      uint64
	version   uint32
	ownedFile bool
}

func (p *eventLogSourceChecksumProof) close() {
	if p != nil && p.ownedFile && p.file != nil {
		_ = p.file.Close()
		p.file = nil
	}
}

func (p *eventLogSourceChecksumProof) binding() verifiedActiveV8Binding {
	if p == nil {
		return verifiedActiveV8Binding{}
	}
	return verifiedActiveV8Binding{
		ref:      p.ref,
		physPath: p.physPath,
		stat:     p.openStat,
		fp:       p.openFP,
		version:  p.version,
	}
}

func activeV8BindingsFromPublicationGuard(refs []SegmentRef, guard *verifiedManifestPublicationGuard) map[string]verifiedActiveV8Binding {
	if guard == nil || len(guard.bindings) == 0 || len(refs) == 0 {
		return nil
	}
	refByPath := make(map[string]SegmentRef, len(refs))
	for _, ref := range refs {
		if ref.Path != "" {
			refByPath[ref.Path] = ref
		}
	}
	out := make(map[string]verifiedActiveV8Binding, len(refs))
	for _, b := range guard.bindings {
		ref, ok := refByPath[b.relPath]
		if !ok || b.fp.info == nil {
			continue
		}
		out[ref.Path] = verifiedActiveV8Binding{
			ref:      ref,
			physPath: b.physPath,
			stat:     b.fp.info,
			fp:       b.fp,
		}
	}
	return out
}

func verifyEventLogSourceBeforeConsume(ctx context.Context, dir string, ref SegmentRef, openFile *os.File) (*eventLogSourceChecksumProof, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(ref.Checksum) == "" {
		return nil, fmt.Errorf("snapshots: segment %q missing required checksum", ref.Path)
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return nil, err
	}
	_, _, physPath, err := resolveValidatedSnapshotPath(canonRoot, ref.Path)
	if err != nil {
		return nil, fmt.Errorf("snapshots: validate event-log source %q: %w", ref.Path, err)
	}
	owned := false
	f := openFile
	if f == nil {
		var openErr error
		f, _, _, physPath, _, openErr = openSnapshotRegularFileStrict(dir, ref.Path)
		if openErr != nil {
			return nil, openErr
		}
		owned = true
	}
	closeOnErr := func() {
		if owned && f != nil {
			_ = f.Close()
		}
	}
	openStat, err := f.Stat()
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: stat open event-log source %q: %w", ref.Path, err)
	}
	if !openStat.Mode().IsRegular() {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: event-log source %q is not a regular file", ref.Path)
	}
	size := uint64(openStat.Size())
	if ref.Size != 0 && size != ref.Size {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: event log %q size %d, want manifest size %d", ref.Path, size, ref.Size)
	}
	openFP := snapshotFileFingerprint(openStat)
	lStat, err := os.Lstat(physPath)
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: lstat event-log source %q: %w", ref.Path, err)
	}
	if !lStat.Mode().IsRegular() || !os.SameFile(openStat, lStat) || !snapshotFileIdentityMatches(openFP, snapshotFileFingerprint(lStat)) {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: event-log source %q failed identity binding before checksum verification", ref.Path)
	}
	gotChecksum, err := hashOpenFileSHA256Context(ctx, f, size)
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: checksum event-log source %q: %w", ref.Path, err)
	}
	if !strings.EqualFold(gotChecksum, ref.Checksum) {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: segment %q checksum %s, want %s", ref.Path, gotChecksum, ref.Checksum)
	}
	postPreStat, err := f.Stat()
	if err != nil {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: stat open event-log source %q after pre-checksum: %w", ref.Path, err)
	}
	if !postPreStat.Mode().IsRegular() || uint64(postPreStat.Size()) != size || !snapshotFileIdentityMatches(openFP, snapshotFileFingerprint(postPreStat)) {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: event-log source %q changed during pre-checksum verification", ref.Path)
	}
	var magic [8]byte
	if _, err := f.ReadAt(magic[:], 0); err != nil {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: read authenticated magic for event-log source %q: %w", ref.Path, err)
	}
	authVersion, ok := eventLogMagicVersion(magic)
	if !ok {
		closeOnErr()
		return nil, fmt.Errorf("snapshots: unrecognized authenticated magic in event-log source %q", ref.Path)
	}
	return &eventLogSourceChecksumProof{
		ref:       ref,
		canonRoot: canonRoot,
		physPath:  physPath,
		file:      f,
		openStat:  openStat,
		openFP:    openFP,
		size:      size,
		version:   authVersion,
		ownedFile: owned,
	}, nil
}

func (p *eventLogSourceChecksumProof) verifyAfterConsume(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if hook := testBeforeEventLogV8PostTranscodeVerifyHook; hook != nil {
		hook(p.canonRoot, p.ref.Path)
	}
	f := p.file
	if f == nil {
		// P2-01: Bounded-FD proofs close their source descriptor immediately
		// after pre-build verification to avoid EMFILE on 1,000+ segment runs.
		// Reopen one file at a time here and validate exact inode, fingerprint,
		// physical binding, SHA-256 checksum, and header magic version.
		reopened, _, _, curPhys, reopenStat, err := openSnapshotRegularFileStrict(p.canonRoot, p.ref.Path)
		if err != nil {
			return fmt.Errorf("snapshots: reopen event-log source %q after consumption: %w", p.ref.Path, err)
		}
		defer reopened.Close()
		if curPhys != p.physPath {
			return fmt.Errorf("snapshots: event-log source %q changed physical binding during consumption (%q -> %q)", p.ref.Path, p.physPath, curPhys)
		}
		if !reopenStat.Mode().IsRegular() || uint64(reopenStat.Size()) != p.size || !os.SameFile(p.openStat, reopenStat) || !snapshotFileIdentityMatches(p.openFP, snapshotFileFingerprint(reopenStat)) {
			return fmt.Errorf("snapshots: event-log source %q replaced or mutated during consumption", p.ref.Path)
		}
		f = reopened
	}
	postStat, err := f.Stat()
	if err != nil {
		return fmt.Errorf("snapshots: stat open event-log source %q after consumption: %w", p.ref.Path, err)
	}
	if !postStat.Mode().IsRegular() || uint64(postStat.Size()) != p.size || !os.SameFile(p.openStat, postStat) || !snapshotFileIdentityMatches(p.openFP, snapshotFileFingerprint(postStat)) {
		return fmt.Errorf("snapshots: event-log source %q mutated during consumption", p.ref.Path)
	}
	gotChecksum, err := hashOpenFileSHA256Context(ctx, f, p.size)
	if err != nil {
		return fmt.Errorf("snapshots: re-checksum event-log source %q after consumption: %w", p.ref.Path, err)
	}
	if !strings.EqualFold(gotChecksum, p.ref.Checksum) {
		return fmt.Errorf("snapshots: event-log source %q checksum changed during consumption (%s != %s)", p.ref.Path, gotChecksum, p.ref.Checksum)
	}
	var magic [8]byte
	if _, err := f.ReadAt(magic[:], 0); err != nil {
		return fmt.Errorf("snapshots: re-read authenticated magic for event-log source %q after consumption: %w", p.ref.Path, err)
	}
	if authVer, ok := eventLogMagicVersion(magic); !ok || authVer != p.version {
		return fmt.Errorf("snapshots: event-log source %q magic version changed during consumption (%d != %d)", p.ref.Path, authVer, p.version)
	}
	_, _, curPhys, err := resolveValidatedSnapshotPath(p.canonRoot, p.ref.Path)
	if err != nil {
		return fmt.Errorf("snapshots: revalidate event-log source path %q after consumption: %w", p.ref.Path, err)
	}
	if curPhys != p.physPath {
		return fmt.Errorf("snapshots: event-log source %q changed physical binding during consumption (%q -> %q)", p.ref.Path, p.physPath, curPhys)
	}
	curLStat, err := os.Lstat(curPhys)
	if err != nil {
		return fmt.Errorf("snapshots: lstat event-log source %q after consumption: %w", p.ref.Path, err)
	}
	if !curLStat.Mode().IsRegular() || !os.SameFile(p.openStat, curLStat) || !snapshotFileIdentityMatches(p.openFP, snapshotFileFingerprint(curLStat)) {
		return fmt.Errorf("snapshots: event-log source %q replaced during consumption", p.ref.Path)
	}
	return nil
}

type preV8MergeSourceProof struct {
	checksum *eventLogSourceChecksumProof
}

func closePreV8MergeSourceProofs(proofs []*preV8MergeSourceProof) {
	for _, p := range proofs {
		if p != nil && p.checksum != nil {
			p.checksum.close()
		}
	}
}

func verifyPreV8MergeSourcesBeforeBuild(ctx context.Context, dir string, preV8Sources []SegmentRef, resolver EventLogTxHashResolver) ([]*preV8MergeSourceProof, error) {
	return verifyEventLogSourcesBeforeV8Build(ctx, dir, preV8Sources, resolver, false)
}

// openAuthenticatedEventLogSegment enforces strict open -> authenticate -> parse
// ordering: it opens the physical regular file once, validates path/inode
// identity and whole-file SHA-256 against ref.Checksum, and ONLY THEN parses
// the segment header and V3+ tables directly from that same open descriptor.
// The returned proof owns the open *os.File; callers MUST call proof.close()
// when finished (and must NOT call seg.Close() separately while proof is alive).
func openAuthenticatedEventLogSegment(ctx context.Context, dir string, ref SegmentRef) (*EventLogSegment, *eventLogSourceChecksumProof, error) {
	if err := validateEventLogRef(ref); err != nil {
		return nil, nil, err
	}
	proof, err := verifyEventLogSourceBeforeConsume(ctx, dir, ref, nil)
	if err != nil {
		return nil, nil, err
	}
	seg, err := openEventLogSegmentFromFile(proof.file, ref, proof.size)
	if err != nil {
		proof.close()
		return nil, nil, err
	}
	if seg.header.version != proof.version {
		proof.close()
		return nil, nil, fmt.Errorf("snapshots: event-log source %q header version %d != authenticated version %d", ref.Path, seg.header.version, proof.version)
	}
	return seg, proof, nil
}

// verifyEventLogSourcesBeforeV8Build opens and authenticates open-fd SHA-256,
// header version, and identity bindings BEFORE parsing headers for EVERY main
// event-log source participating in a V8 build (both pre-V8 and existing V8
// sources). For every source whose authenticated open-fd version is < V8, it
// enforces requireResolverForPreV8 and runs 100% block-body txHash
// recoverability verification when resolver != nil.
func verifyEventLogSourcesBeforeV8Build(ctx context.Context, dir string, sources []SegmentRef, resolver EventLogTxHashResolver, requireResolverForPreV8 bool) ([]*preV8MergeSourceProof, error) {
	proofs := make([]*preV8MergeSourceProof, 0, len(sources))
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			closePreV8MergeSourceProofs(proofs)
			return nil, err
		}
		seg, proof, err := openAuthenticatedEventLogSegment(ctx, dir, src)
		if err != nil {
			closePreV8MergeSourceProofs(proofs)
			return nil, fmt.Errorf("snapshots: open authenticated event-log source %q before V8 merge: %w", src.Path, err)
		}
		var recErr error
		if proof.version < EventLogSegmentV8Version {
			if requireResolverForPreV8 && resolver == nil {
				recErr = errEventLogV8DestructiveRequiresResolver
			} else if resolver != nil {
				recErr = verifyEventLogSourceTxHashRecoverability(ctx, seg, resolver)
			}
		}
		if recErr != nil {
			proof.close()
			closePreV8MergeSourceProofs(proofs)
			return nil, recErr
		}
		// P2-01: Close the source FD immediately after authenticating SHA-256,
		// header version, identity binding, and recoverability so multi-segment
		// V8 builds over 1,000+ segments hold O(1) file descriptors (no EMFILE).
		// verifyAfterConsume reopens one file at a time and revalidates exact
		// inode, fingerprint, SHA-256, and magic version against this proof.
		proof.close()
		proofs = append(proofs, &preV8MergeSourceProof{checksum: proof})
	}
	return proofs, nil
}

// prepareDisplacedEventLogVerification authenticates any existing event-log
// segments in [fromBlock, toBlock] that will be displaced by a background
// event-log build or companion repair targeting targetVersion. When
// targetVersion == V8, every displaced segment is authenticated via open-fd
// SHA-256 and every displaced <V8 segment must pass 100% txHash recoverability
// verification via resolver.
func prepareDisplacedEventLogVerification(ctx context.Context, dir string, baseManifest *Manifest, fromBlock, toBlock uint64, targetVersion uint32, resolver EventLogTxHashResolver) (displacedAll []SegmentRef, displacedPreV8 []SegmentRef, proofs []*preV8MergeSourceProof, err error) {
	evVer, err := normalizedEventLogBuildVersion(targetVersion)
	if err != nil {
		return nil, nil, nil, err
	}
	var probedVersions map[string]uint32
	displacedAll, displacedPreV8, probedVersions, _, err = collectDisplacedEventLogSourcesWithVersions(dir, baseManifest, fromBlock, toBlock)
	if err != nil {
		return nil, nil, nil, err
	}
	if evVer == EventLogSegmentV8Version && len(displacedAll) > 0 {
		proofs, err = verifyEventLogSourcesBeforeV8Build(ctx, dir, displacedAll, resolver, true)
		if err != nil {
			return nil, nil, nil, err
		}
		displacedPreV8, err = authenticatedPreV8RefsFromProofs(proofs, probedVersions)
		if err != nil {
			closePreV8MergeSourceProofs(proofs)
			return nil, nil, nil, err
		}
	}
	return displacedAll, displacedPreV8, proofs, nil
}

func verifyPreV8MergeSourcesAfterBuild(ctx context.Context, proofs []*preV8MergeSourceProof) error {
	for _, p := range proofs {
		if err := p.checksum.verifyAfterConsume(ctx); err != nil {
			return err
		}
	}
	return nil
}

func validateEventLogV8SourceBlockDict(file io.ReaderAt, reader *eventLogV3Reader, ref SegmentRef) error {
	if reader == nil || reader.blockCount == 0 {
		return nil
	}
	rawLen, overflow := checkedMul(reader.blockCount, 8+common.HashLength)
	if overflow || rawLen > uint64(math.MaxInt) {
		return errors.New("snapshots: V8 source block dictionary length overflow")
	}
	raw, err := readEventLogPayloadAt(file, reader.header.blockDictOffset+8, rawLen, reader.header.blockDictOffset+reader.header.blockDictLength)
	if err != nil {
		return err
	}
	entrySize := 8 + common.HashLength
	var prevNum uint64
	var zeroHash common.Hash
	for i := uint64(0); i < reader.blockCount; i++ {
		off := int(i) * entrySize
		num := binary.BigEndian.Uint64(raw[off : off+8])
		if num < ref.FromTxNum || num > ref.ToTxNum {
			return fmt.Errorf("snapshots: V8 source %q block dictionary entry %d outside [%d,%d]", ref.Path, num, ref.FromTxNum, ref.ToTxNum)
		}
		if i > 0 && num <= prevNum {
			return fmt.Errorf("snapshots: V8 source %q block dictionary is not strictly ordered at block %d", ref.Path, num)
		}
		if bytes.Equal(raw[off+8:off+entrySize], zeroHash[:]) {
			return fmt.Errorf("snapshots: V8 source %q block %d has zero block hash", ref.Path, num)
		}
		prevNum = num
	}
	return nil
}

// transcodeEventLogSegmentToV8 converts a single existing event-log segment
// (V2..V7) to a verified V8 segment covering the exact same [FromTxNum, ToTxNum].
func transcodeEventLogSegmentToV8(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope) (SegmentRef, error) {
	return transcodeEventLogSegmentToV8WithResolver(ctx, dir, ref, ownerScope, nil)
}

func transcodeEventLogSegmentToV8WithResolver(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver) (SegmentRef, error) {
	outRef, _, err := transcodeEventLogSegmentToV8WithProof(ctx, dir, ref, ownerScope, txHashResolver)
	return outRef, err
}

func transcodeEventLogSegmentToV8WithProof(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver) (SegmentRef, verifiedActiveV8Binding, error) {
	return transcodeEventLogSegmentToV8WithProofAndPolicy(ctx, dir, ref, ownerScope, txHashResolver, false)
}

func transcodeEventLogSegmentToV8WithProofAndPolicy(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver, requireResolverForPreV8 bool) (SegmentRef, verifiedActiveV8Binding, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	// P1-03: Open physical file -> verify whole-file SHA-256 & identity ->
	// ONLY THEN parse header directly from that same authenticated fd.
	seg, proof, err := openAuthenticatedEventLogSegment(ctx, dir, ref)
	if err != nil {
		return SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	defer proof.close()

	if proof.version == EventLogSegmentV8Version {
		return ref, proof.binding(), nil
	}
	if requireResolverForPreV8 && txHashResolver == nil {
		return SegmentRef{}, verifiedActiveV8Binding{}, errEventLogV8DestructiveRequiresResolver
	}
	if txHashResolver != nil {
		if err := verifyEventLogSourceTxHashRecoverability(ctx, seg, txHashResolver); err != nil {
			return SegmentRef{}, verifiedActiveV8Binding{}, err
		}
	}

	var localScope *pendingOutputScope
	installScope := ownerScope
	if installScope == nil {
		localScope = newPendingOutputScope(dir)
		installScope = localScope
	}
	succeeded := false
	defer func() {
		if localScope == nil {
			return
		}
		if succeeded {
			localScope.Release()
			return
		}
		created := localScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, nil, created...)
	}()

	var outRef SegmentRef
	switch seg.header.version {
	case EventLogSegmentV7Version:
		if err := validateEventLogV8SourceBlockDict(seg.file, seg.v3, ref); err != nil {
			return SegmentRef{}, verifiedActiveV8Binding{}, err
		}
		outRef, err = transcodeEventLogV7ToV8(ctx, dir, seg, installScope)
	case EventLogSegmentV6Version:
		if err := validateEventLogV8SourceBlockDict(seg.file, seg.v3, ref); err != nil {
			return SegmentRef{}, verifiedActiveV8Binding{}, err
		}
		outRef, err = transcodeEventLogV6ToV8(ctx, dir, seg, installScope)
	default:
		outRef, _, _, err = buildEventLogCompactSegmentWithKeysAndScope(
			eventLogSingleSegmentReader{ctx: ctx, seg: seg},
			dir,
			EventLogSegmentPath(ref.FromTxNum, ref.ToTxNum),
			ref.FromTxNum,
			ref.ToTxNum,
			EventLogSegmentV8Version,
			1,
			installScope,
		)
		if err == nil {
			outRef.SourceBlockHash = ref.SourceBlockHash
			outRef.AggregationSteps = ref.AggregationSteps
		}
	}
	if err != nil {
		return SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	if err := proof.verifyAfterConsume(ctx); err != nil {
		return SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	succeeded = true
	return outRef, proof.binding(), nil
}

// verifyEventLogSourceTxHashRecoverability proves 100% recoverability of EVERY
// distinct (blockNum, blockHash, txIndex) -> txHash entry stored in seg before
// dropping txDict in a destructive V8 upgrade/compaction. Phase 1 checks up to
// 16 deterministic anchors spanning seg as a fast fail; Phase 2 scans every row
// sequentially in bounded block batches.
func verifyEventLogSourceTxHashRecoverability(ctx context.Context, seg *EventLogSegment, resolver EventLogTxHashResolver) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if seg == nil || seg.header.rowCount == 0 || seg.header.version == EventLogSegmentV8Version {
		return nil
	}
	if resolver == nil {
		return errEventLogV8DestructiveRequiresResolver
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	verifyBatch := func(reqs []EventLogBlockTxHashRequest, expected map[uint64]map[uint64]common.Hash) error {
		if len(reqs) == 0 {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		resolved, err := resolver.ResolveBlockTxHashes(ctx, reqs)
		if err != nil {
			return fmt.Errorf("snapshots: verify block-body txHash recoverability for %q [%d,%d]: %w", seg.ref.Path, seg.ref.FromTxNum, seg.ref.ToTxNum, err)
		}
		for _, req := range reqs {
			bm, ok := resolved[req.BlockNum]
			if !ok {
				return fmt.Errorf("snapshots: block-body txHash recoverability check missing block %d for %q", req.BlockNum, seg.ref.Path)
			}
			wantMap := expected[req.BlockNum]
			for _, txIdx := range req.TxIndices {
				wantHash := wantMap[txIdx]
				gotHash, ok := bm[txIdx]
				if !ok {
					return fmt.Errorf("snapshots: block-body txHash recoverability check missing block=%d txIndex=%d for %q", req.BlockNum, txIdx, seg.ref.Path)
				}
				if gotHash != wantHash {
					return fmt.Errorf("snapshots: block-body txHash mismatch for %q block=%d txIndex=%d: chain=%x source=%x", seg.ref.Path, req.BlockNum, txIdx, gotHash, wantHash)
				}
			}
		}
		return nil
	}

	addRowToBatch := func(
		reqs *[]EventLogBlockTxHashRequest,
		reqIdxByBlock map[uint64]int,
		expected map[uint64]map[uint64]common.Hash,
		rowIdx, blockNum uint64,
		blockHash common.Hash,
		txIndex uint64,
		txHash common.Hash,
	) error {
		if blockHash == (common.Hash{}) {
			return fmt.Errorf("snapshots: source %q row %d block %d has zero block hash", seg.ref.Path, rowIdx, blockNum)
		}
		if pos, exists := reqIdxByBlock[blockNum]; !exists {
			reqIdxByBlock[blockNum] = len(*reqs)
			*reqs = append(*reqs, EventLogBlockTxHashRequest{
				BlockNum:  blockNum,
				BlockHash: blockHash,
				TxIndices: []uint64{txIndex},
			})
			expected[blockNum] = map[uint64]common.Hash{txIndex: txHash}
		} else {
			req := &(*reqs)[pos]
			if req.BlockHash != blockHash {
				return fmt.Errorf("snapshots: source %q block %d has inconsistent block hashes (%x vs %x)", seg.ref.Path, blockNum, req.BlockHash, blockHash)
			}
			wantMap := expected[blockNum]
			if prevTxHash, seenTx := wantMap[txIndex]; seenTx {
				if prevTxHash != txHash {
					return fmt.Errorf("snapshots: source %q block=%d txIndex=%d has inconsistent txHashes (%x vs %x)", seg.ref.Path, blockNum, txIndex, prevTxHash, txHash)
				}
			} else {
				wantMap[txIndex] = txHash
				req.TxIndices = append(req.TxIndices, txIndex)
			}
		}
		return nil
	}

	readRowAt := func(rowIdx uint64) (uint64, common.Hash, uint64, common.Hash, error) {
		if isEventLogCompactSegmentVersion(seg.header.version) {
			row, err := seg.readEventLogV3Row(rowIdx)
			if err != nil {
				return 0, common.Hash{}, 0, common.Hash{}, fmt.Errorf("snapshots: read source row %d of %q: %w", rowIdx, seg.ref.Path, err)
			}
			if row.blockID >= seg.v3.blockCount || row.txID >= seg.v3.txCount {
				return 0, common.Hash{}, 0, common.Hash{}, fmt.Errorf("snapshots: source row %d of %q dictionary id out of bounds", rowIdx, seg.ref.Path)
			}
			blockNum, blockHash, err := seg.readEventLogV3Block(row.blockID)
			if err != nil {
				return 0, common.Hash{}, 0, common.Hash{}, fmt.Errorf("snapshots: read source block for row %d of %q: %w", rowIdx, seg.ref.Path, err)
			}
			txHash, err := seg.readEventLogV3TxHash(row.txID)
			if err != nil {
				return 0, common.Hash{}, 0, common.Hash{}, fmt.Errorf("snapshots: read source txHash for row %d of %q: %w", rowIdx, seg.ref.Path, err)
			}
			return blockNum, blockHash, row.txIndex, txHash, nil
		}
		entry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, rowIdx))
		if err != nil {
			return 0, common.Hash{}, 0, common.Hash{}, fmt.Errorf("snapshots: read legacy source row %d of %q: %w", rowIdx, seg.ref.Path, err)
		}
		return entry.blockNum, entry.blockHash, entry.txIndex, entry.txHash, nil
	}

	// Phase 1: Fast-fail on up to 16 deterministic anchors spanning seg.
	rowCount := seg.header.rowCount
	var sampleIndices []uint64
	if rowCount <= eventLogV8AnchorSampleCount {
		sampleIndices = make([]uint64, rowCount)
		for i := uint64(0); i < rowCount; i++ {
			sampleIndices[i] = i
		}
	} else {
		sampleIndices = make([]uint64, 0, eventLogV8AnchorSampleCount)
		for k := uint64(0); k < eventLogV8AnchorSampleCount; k++ {
			idx := (k * (rowCount - 1)) / (eventLogV8AnchorSampleCount - 1)
			if len(sampleIndices) == 0 || sampleIndices[len(sampleIndices)-1] != idx {
				sampleIndices = append(sampleIndices, idx)
			}
		}
	}
	anchorReqs := make([]EventLogBlockTxHashRequest, 0, len(sampleIndices))
	anchorIdxByBlock := make(map[uint64]int, len(sampleIndices))
	anchorExpected := make(map[uint64]map[uint64]common.Hash, len(sampleIndices))
	for _, rowIdx := range sampleIndices {
		if err := ctx.Err(); err != nil {
			return err
		}
		blockNum, blockHash, txIndex, txHash, err := readRowAt(rowIdx)
		if err != nil {
			return err
		}
		if err := addRowToBatch(&anchorReqs, anchorIdxByBlock, anchorExpected, rowIdx, blockNum, blockHash, txIndex, txHash); err != nil {
			return err
		}
	}
	if err := verifyBatch(anchorReqs, anchorExpected); err != nil {
		return err
	}
	if rowCount <= eventLogV8AnchorSampleCount {
		// Phase 1 already verified 100% of rows [0, rowCount).
		return nil
	}

	// Phase 2: Exhaustively verify 100% of distinct (blockNum, blockHash,
	// txIndex) -> txHash entries across all rows in bounded 256-block batches.
	reqs := make([]EventLogBlockTxHashRequest, 0, eventLogV8RecoverabilityBatchBlocks)
	reqIdxByBlock := make(map[uint64]int, eventLogV8RecoverabilityBatchBlocks)
	expected := make(map[uint64]map[uint64]common.Hash, eventLogV8RecoverabilityBatchBlocks)
	flush := func() error {
		if len(reqs) == 0 {
			return nil
		}
		if err := verifyBatch(reqs, expected); err != nil {
			return err
		}
		reqs = reqs[:0]
		clear(reqIdxByBlock)
		clear(expected)
		return nil
	}
	observeRow := func(rowIdx, blockNum uint64, blockHash common.Hash, txIndex uint64, txHash common.Hash) error {
		if _, exists := reqIdxByBlock[blockNum]; !exists && len(reqs) >= eventLogV8RecoverabilityBatchBlocks {
			if err := flush(); err != nil {
				return err
			}
		}
		return addRowToBatch(&reqs, reqIdxByBlock, expected, rowIdx, blockNum, blockHash, txIndex, txHash)
	}

	if isEventLogCompactSegmentVersion(seg.header.version) {
		var (
			haveLastBlock bool
			lastBlockID   uint64
			lastBlockNum  uint64
			lastBlockHash common.Hash
			haveLastTx    bool
			lastTxID      uint64
			lastTxHash    common.Hash
			rowIdx        uint64
		)
		frameRows := seg.v3.header.rowFrameRows
		for frameIdx := uint64(0); frameIdx < seg.v3.rowFrameCount; frameIdx++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			rows, _, err := seg.decodeEventLogV3RowFrameOffLock(frameIdx, frameRows)
			if err != nil {
				return fmt.Errorf("snapshots: decode source row frame %d of %q: %w", frameIdx, seg.ref.Path, err)
			}
			for _, row := range rows {
				if row.blockID >= seg.v3.blockCount || row.txID >= seg.v3.txCount {
					return fmt.Errorf("snapshots: source row %d of %q dictionary id out of bounds", rowIdx, seg.ref.Path)
				}
				if !haveLastBlock || row.blockID != lastBlockID {
					bn, bh, err := seg.readEventLogV3Block(row.blockID)
					if err != nil {
						return fmt.Errorf("snapshots: read source block for row %d of %q: %w", rowIdx, seg.ref.Path, err)
					}
					lastBlockID, lastBlockNum, lastBlockHash, haveLastBlock = row.blockID, bn, bh, true
				}
				if !haveLastTx || row.txID != lastTxID {
					th, err := seg.readEventLogV3TxHash(row.txID)
					if err != nil {
						return fmt.Errorf("snapshots: read source txHash for row %d of %q: %w", rowIdx, seg.ref.Path, err)
					}
					lastTxID, lastTxHash, haveLastTx = row.txID, th, true
				}
				if err := observeRow(rowIdx, lastBlockNum, lastBlockHash, row.txIndex, lastTxHash); err != nil {
					return err
				}
				rowIdx++
			}
		}
		if rowIdx != rowCount {
			return fmt.Errorf("snapshots: source %q row frames covered %d rows, want %d", seg.ref.Path, rowIdx, rowCount)
		}
	} else {
		for rowIdx := uint64(0); rowIdx < rowCount; rowIdx++ {
			if rowIdx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			entry, err := readEventLogIndexEntryAt(seg.file, eventLogIndexEntryOffset(seg.header, rowIdx))
			if err != nil {
				return fmt.Errorf("snapshots: read legacy source row %d of %q: %w", rowIdx, seg.ref.Path, err)
			}
			if err := observeRow(rowIdx, entry.blockNum, entry.blockHash, entry.txIndex, entry.txHash); err != nil {
				return err
			}
		}
	}
	return flush()
}

// transcodeEventLogSegmentToV8PairWithScope transcodes a single V6/V7 segment
// to V8 and derives its companion V3 index directly from the V8 Lookup V5 keys
// (producing the exact same content-addressed .idx path as V6/V7).
func transcodeEventLogSegmentToV8PairWithScope(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope) (SegmentRef, SegmentRef, error) {
	return transcodeEventLogSegmentToV8PairWithResolverAndScope(ctx, dir, ref, ownerScope, nil)
}

func transcodeEventLogSegmentToV8PairWithResolverAndScope(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver) (SegmentRef, SegmentRef, error) {
	evRef, idxRef, _, err := transcodeEventLogSegmentToV8PairWithProofAndScope(ctx, dir, ref, ownerScope, txHashResolver)
	return evRef, idxRef, err
}

func transcodeEventLogSegmentToV8PairWithProofAndScope(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver) (SegmentRef, SegmentRef, verifiedActiveV8Binding, error) {
	return transcodeEventLogSegmentToV8PairWithProofPolicyAndScope(ctx, dir, ref, ownerScope, txHashResolver, false)
}

func transcodeEventLogSegmentToV8PairWithProofPolicyAndScope(ctx context.Context, dir string, ref SegmentRef, ownerScope *pendingOutputScope, txHashResolver EventLogTxHashResolver, requireResolverForPreV8 bool) (SegmentRef, SegmentRef, verifiedActiveV8Binding, error) {
	var localScope *pendingOutputScope
	installScope := ownerScope
	if installScope == nil {
		localScope = newPendingOutputScope(dir)
		installScope = localScope
	}
	succeeded := false
	defer func() {
		if localScope == nil {
			return
		}
		if succeeded {
			localScope.Release()
			return
		}
		created := localScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, nil, created...)
	}()

	evRef, srcBinding, err := transcodeEventLogSegmentToV8WithProofAndPolicy(ctx, dir, ref, installScope, txHashResolver, requireResolverForPreV8)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	seg, err := OpenEventLogSegment(dir, evRef)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	addressKeysRaw, addrErr := readEventLogV3LookupKeys(seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	var topicKeysRaw [][]byte
	var topicErr error
	if addrErr == nil {
		topicKeysRaw, topicErr = readEventLogV3LookupKeys(seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
	}
	closeErr := seg.Close()
	if addrErr != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, addrErr
	}
	if topicErr != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, topicErr
	}
	if closeErr != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, closeErr
	}
	addressKeys := make([]string, len(addressKeysRaw))
	for i, k := range addressKeysRaw {
		addressKeys[i] = string(k)
	}
	topicKeys := make([]string, len(topicKeysRaw))
	for i, k := range topicKeysRaw {
		topicKeys[i] = string(k)
	}
	idxRef, err := writeEventLogIndexV3SegmentWithScope(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: evRef.FromTxNum,
		ToTxNum:   evRef.ToTxNum,
		Path:      EventLogIndexSegmentPath(evRef.FromTxNum, evRef.ToTxNum),
	}, addressKeys, topicKeys, installScope)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, verifiedActiveV8Binding{}, err
	}
	succeeded = true
	return evRef, idxRef, srcBinding, nil
}

func transcodeEventLogV7ToV8(ctx context.Context, dir string, seg *EventLogSegment, ownerScope *pendingOutputScope) (SegmentRef, error) {
	srcH := seg.v3.header
	baseRel := EventLogSegmentPath(seg.ref.FromTxNum, seg.ref.ToTxNum)
	leafDir := filepath.Join(dir, filepath.Dir(baseRel))
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		return SegmentRef{}, err
	}

	rowDataTmp, rowDataName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-row")
	if err != nil {
		return SegmentRef{}, err
	}
	defer func() { _ = rowDataTmp.Close(); _ = os.Remove(rowDataName) }()

	newRowFrames := make([]eventLogV3Frame, 0, seg.v3.rowFrameCount)
	nextRow := uint64(0)
	nextRowOffset := srcH.rowDataOffset
	rowDataEnd := srcH.rowDataOffset + srcH.rowDataLength
	for i := uint64(0); i < seg.v3.rowFrameCount; i++ {
		if err := ctx.Err(); err != nil {
			return SegmentRef{}, err
		}
		frame, err := readEventLogV3FrameAt(seg.file, srcH.rowDirOffset, i, seg.v3.rowFrameCount)
		if err != nil {
			return SegmentRef{}, err
		}
		expectedRows := uint32(srcH.rowFrameRows)
		if remaining := srcH.rowCount - nextRow; remaining < uint64(expectedRows) {
			expectedRows = uint32(remaining)
		}
		storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
		isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
		if frame.firstRow != nextRow || frame.rowCount != expectedRows || frame.dataOff != nextRowOffset || (isRaw && storedLen != frame.rawLen) {
			return SegmentRef{}, fmt.Errorf("snapshots: V7->V8 row frame %d metadata mismatch", i)
		}
		stored, err := readEventLogPayloadAt(seg.file, frame.dataOff, uint64(storedLen), rowDataEnd)
		if err != nil {
			return SegmentRef{}, err
		}
		raw := stored
		if !isRaw {
			_, dec, err := cbCodec()
			if err != nil {
				return SegmentRef{}, err
			}
			raw, err = dec.DecodeAll(stored, make([]byte, 0, int(frame.rawLen)))
			if err != nil {
				return SegmentRef{}, err
			}
		}
		if uint32(len(raw)) != frame.rawLen || crc32.ChecksumIEEE(raw) != frame.checksum {
			return SegmentRef{}, fmt.Errorf("snapshots: V7->V8 row frame %d checksum mismatch", i)
		}
		rows, _, err := decodeEventLogV7Rows(raw, int(frame.rowCount))
		if err != nil {
			return SegmentRef{}, fmt.Errorf("snapshots: V7->V8 decode row frame %d: %w", i, err)
		}
		for j := range rows {
			rows[j].txID = 0
		}
		v8Frame, err := writeEventLogV8RowFrame(rowDataTmp, frame.firstRow, rows)
		if err != nil {
			return SegmentRef{}, err
		}
		newRowFrames = append(newRowFrames, v8Frame)
		nextRow += uint64(frame.rowCount)
		nextRowOffset += uint64(storedLen)
	}
	if nextRow != srcH.rowCount || nextRowOffset != rowDataEnd {
		return SegmentRef{}, errors.New("snapshots: V7->V8 row frames do not cover row section")
	}

	rowStat, err := rowDataTmp.Stat()
	if err != nil {
		return SegmentRef{}, err
	}
	newH := eventLogV3Header{
		fromBlock:     srcH.fromBlock,
		toBlock:       srcH.toBlock,
		rowCount:      srcH.rowCount,
		rowFrameRows:  eventLogV7RowFrameRows,
		payloadTarget: eventLogV7PayloadTarget,
	}
	newH.blockDictOffset, newH.blockDictLength = eventLogV3HeaderSize, srcH.blockDictLength
	newH.txDictOffset, newH.txDictLength = newH.blockDictOffset+newH.blockDictLength, 8
	newH.rowDirOffset, newH.rowDirLength = newH.txDictOffset+newH.txDictLength, uint64(8+len(newRowFrames)*eventLogV3FrameDirEntry)
	newH.rowDataOffset, newH.rowDataLength = newH.rowDirOffset+newH.rowDirLength, uint64(rowStat.Size())
	newH.payloadDirOffset, newH.payloadDirLength = newH.rowDataOffset+newH.rowDataLength, srcH.payloadDirLength
	newH.payloadDataOffset, newH.payloadDataLength = newH.payloadDirOffset+newH.payloadDirLength, srcH.payloadDataLength
	newH.addressIndexOffset, newH.addressIndexLength = newH.payloadDataOffset+newH.payloadDataLength, srcH.addressIndexLength
	newH.topicIndexOffset, newH.topicIndexLength = newH.addressIndexOffset+newH.addressIndexLength, srcH.topicIndexLength

	return finalizeTranscodedEventLogV8File(dir, leafDir, baseRel, seg.ref, func(dst *os.File) error {
		if err := writeEventLogV3HeaderWithVersion(dst, EventLogSegmentV8Version, newH); err != nil {
			return err
		}
		if err := copyEventLogSectionVerbatim(dst, seg.file, srcH.blockDictOffset, srcH.blockDictLength); err != nil {
			return err
		}
		if err := binary.Write(dst, binary.BigEndian, uint64(0)); err != nil {
			return err
		}
		if err := writeEventLogV3FrameDir(dst, newRowFrames, newH.rowDataOffset); err != nil {
			return err
		}
		if err := copyEventLogV3Temp(dst, rowDataTmp); err != nil {
			return err
		}
		if err := copyRelocatedEventLogPayloadDir(dst, seg.file, srcH.payloadDirOffset, srcH.payloadDirLength, srcH.payloadDataOffset, srcH.payloadDataLength, newH.payloadDataOffset, seg.v3.payloadFrames); err != nil {
			return err
		}
		if err := copyEventLogSectionVerbatim(dst, seg.file, srcH.payloadDataOffset, srcH.payloadDataLength); err != nil {
			return err
		}
		if err := copyRelocatedEventLogLookupV5(dst, seg.file, srcH.addressIndexOffset, srcH.addressIndexLength, seg.size, newH.addressIndexOffset, eventLogAddressLookupKeySize, false); err != nil {
			return err
		}
		return copyRelocatedEventLogLookupV5(dst, seg.file, srcH.topicIndexOffset, srcH.topicIndexLength, seg.size, newH.topicIndexOffset, 32, true)
	}, ownerScope)
}

func transcodeEventLogV6ToV8(ctx context.Context, dir string, seg *EventLogSegment, ownerScope *pendingOutputScope) (SegmentRef, error) {
	srcH := seg.v3.header
	baseRel := EventLogSegmentPath(seg.ref.FromTxNum, seg.ref.ToTxNum)
	leafDir := filepath.Join(dir, filepath.Dir(baseRel))
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		return SegmentRef{}, err
	}

	rowDataTmp, rowDataName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-row")
	if err != nil {
		return SegmentRef{}, err
	}
	defer func() { _ = rowDataTmp.Close(); _ = os.Remove(rowDataName) }()

	payloadDataTmp, payloadDataName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-payload")
	if err != nil {
		return SegmentRef{}, err
	}
	defer func() { _ = payloadDataTmp.Close(); _ = os.Remove(payloadDataName) }()

	payloadWriter := newEventLogV3PayloadWriterWithOptions(payloadDataTmp, 1, eventLogV7PayloadTarget, true)
	defer payloadWriter.close()

	newRowFrames := make([]eventLogV3Frame, 0, ceilDiv(srcH.rowCount, eventLogV7RowFrameRows))
	rowBuf := make([]eventLogV3Row, 0, eventLogV7RowFrameRows)
	var rowIndex uint64

	flushV8Rows := func() error {
		if len(rowBuf) == 0 {
			return nil
		}
		v8Frame, err := writeEventLogV8RowFrame(rowDataTmp, rowIndex-uint64(len(rowBuf)), rowBuf)
		if err != nil {
			return err
		}
		newRowFrames = append(newRowFrames, v8Frame)
		rowBuf = rowBuf[:0]
		return nil
	}

	// Stream V6 payload frames lazily in strict order.
	var (
		srcPayloadLoaded  bool
		srcPayloadIdx     uint64
		srcPayloadFrame   eventLogV3Frame
		srcPayloadDecoded []byte
		srcPayloadNextOff uint64
		srcPayloadRows    uint64
	)
	finishSrcPayloadFrame := func() error {
		if !srcPayloadLoaded {
			return nil
		}
		if srcPayloadRows != uint64(srcPayloadFrame.rowCount) || srcPayloadNextOff != uint64(len(srcPayloadDecoded)) {
			return errors.New("snapshots: V6->V8 source payload frame is not exactly covered")
		}
		return nil
	}
	srcPayloadEnd := srcH.payloadDataOffset + srcH.payloadDataLength
	loadSrcPayloadSlice := func(curRowIdx uint64, row eventLogV3Row) ([]byte, error) {
		if !srcPayloadLoaded || row.payloadFrame != srcPayloadIdx {
			if err := finishSrcPayloadFrame(); err != nil {
				return nil, err
			}
			wantIdx := uint64(0)
			if srcPayloadLoaded {
				wantIdx = srcPayloadIdx + 1
			}
			if row.payloadFrame != wantIdx {
				return nil, errors.New("snapshots: V6->V8 source payload frame sequence not contiguous")
			}
			pf, err := readEventLogV3FrameAt(seg.file, srcH.payloadDirOffset, row.payloadFrame, seg.v3.payloadFrames)
			if err != nil {
				return nil, err
			}
			compressed, err := readEventLogPayloadAt(seg.file, pf.dataOff, uint64(pf.dataLen), srcPayloadEnd)
			if err != nil {
				return nil, err
			}
			_, dec, err := cbCodec()
			if err != nil {
				return nil, err
			}
			decoded, err := dec.DecodeAll(compressed, make([]byte, 0, int(pf.rawLen)))
			if err != nil {
				return nil, err
			}
			if len(decoded) != int(pf.rawLen) || crc32.ChecksumIEEE(decoded) != pf.checksum {
				return nil, errors.New("snapshots: V6->V8 source payload frame checksum mismatch")
			}
			if pf.firstRow != curRowIdx {
				return nil, errors.New("snapshots: V6->V8 source payload frame firstRow mismatch")
			}
			srcPayloadLoaded, srcPayloadIdx, srcPayloadFrame, srcPayloadDecoded = true, row.payloadFrame, pf, decoded
			srcPayloadNextOff, srcPayloadRows = 0, 0
		}
		if curRowIdx != srcPayloadFrame.firstRow+srcPayloadRows || srcPayloadRows >= uint64(srcPayloadFrame.rowCount) {
			return nil, errors.New("snapshots: V6->V8 source payload row coverage mismatch")
		}
		if row.payloadOffset != srcPayloadNextOff {
			return nil, errors.New("snapshots: V6->V8 source payload offsets not contiguous")
		}
		end, overflow := checkedAdd(row.payloadOffset, row.payloadLength)
		if overflow || end > uint64(len(srcPayloadDecoded)) {
			return nil, errors.New("snapshots: V6->V8 source payload slice outside frame")
		}
		srcPayloadNextOff, srcPayloadRows = end, srcPayloadRows+1
		return srcPayloadDecoded[row.payloadOffset:end], nil
	}

	nextRow := uint64(0)
	nextRowOffset := srcH.rowDataOffset
	rowDataEnd := srcH.rowDataOffset + srcH.rowDataLength
	for i := uint64(0); i < seg.v3.rowFrameCount; i++ {
		if err := ctx.Err(); err != nil {
			return SegmentRef{}, err
		}
		frame, err := readEventLogV3FrameAt(seg.file, srcH.rowDirOffset, i, seg.v3.rowFrameCount)
		if err != nil {
			return SegmentRef{}, err
		}
		expectedRows := uint32(srcH.rowFrameRows)
		if remaining := srcH.rowCount - nextRow; remaining < uint64(expectedRows) {
			expectedRows = uint32(remaining)
		}
		storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
		isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
		if frame.firstRow != nextRow || frame.rowCount != expectedRows || frame.dataOff != nextRowOffset || (isRaw && storedLen != frame.rawLen) {
			return SegmentRef{}, fmt.Errorf("snapshots: V6->V8 row frame %d metadata mismatch", i)
		}
		stored, err := readEventLogPayloadAt(seg.file, frame.dataOff, uint64(storedLen), rowDataEnd)
		if err != nil {
			return SegmentRef{}, err
		}
		raw := stored
		if !isRaw {
			_, dec, err := cbCodec()
			if err != nil {
				return SegmentRef{}, err
			}
			raw, err = dec.DecodeAll(stored, make([]byte, 0, int(frame.rawLen)))
			if err != nil {
				return SegmentRef{}, err
			}
		}
		if uint32(len(raw)) != frame.rawLen || crc32.ChecksumIEEE(raw) != frame.checksum {
			return SegmentRef{}, fmt.Errorf("snapshots: V6->V8 row frame %d checksum mismatch", i)
		}
		rows, _, err := decodeEventLogV3Rows(raw, int(frame.rowCount))
		if err != nil {
			return SegmentRef{}, fmt.Errorf("snapshots: V6->V8 decode row frame %d: %w", i, err)
		}
		for _, row := range rows {
			payloadSlice, err := loadSrcPayloadSlice(rowIndex, row)
			if err != nil {
				return SegmentRef{}, err
			}
			var log corepb.TransactionInfo_Log
			if err := proto.Unmarshal(payloadSlice, &log); err != nil {
				return SegmentRef{}, fmt.Errorf("snapshots: V6->V8 unmarshal row %d payload: %w", rowIndex, err)
			}
			if len(log.GetAddress()) != 0 || len(log.GetTopics()) != 0 {
				return SegmentRef{}, fmt.Errorf("snapshots: V6->V8 row %d stripped payload contains address or topics", rowIndex)
			}
			v8Payload, err := encodeEventLogV7Payload(&log)
			if err != nil {
				return SegmentRef{}, err
			}
			newPFrame, newPOff, err := payloadWriter.add(rowIndex, v8Payload)
			if err != nil {
				return SegmentRef{}, err
			}
			row.txID = 0
			row.payloadFrame = newPFrame
			row.payloadOffset = newPOff
			row.payloadLength = uint64(len(v8Payload))
			rowBuf = append(rowBuf, row)
			rowIndex++
			if len(rowBuf) == eventLogV7RowFrameRows {
				if err := flushV8Rows(); err != nil {
					return SegmentRef{}, err
				}
			}
		}
		nextRow += uint64(frame.rowCount)
		nextRowOffset += uint64(storedLen)
	}
	if nextRow != srcH.rowCount || nextRowOffset != rowDataEnd || rowIndex != srcH.rowCount {
		return SegmentRef{}, errors.New("snapshots: V6->V8 row frames do not cover row section")
	}
	if err := finishSrcPayloadFrame(); err != nil {
		return SegmentRef{}, err
	}
	if srcH.rowCount == 0 {
		if srcPayloadLoaded {
			return SegmentRef{}, errors.New("snapshots: V6->V8 empty segment has payload data")
		}
	} else if !srcPayloadLoaded || srcPayloadIdx+1 != seg.v3.payloadFrames {
		return SegmentRef{}, errors.New("snapshots: V6->V8 source payload frames not fully covered")
	}
	if err := flushV8Rows(); err != nil {
		return SegmentRef{}, err
	}
	if err := payloadWriter.flush(rowIndex - uint64(payloadWriter.rows)); err != nil {
		return SegmentRef{}, err
	}
	if err := payloadWriter.drain(); err != nil {
		return SegmentRef{}, err
	}

	rowStat, err := rowDataTmp.Stat()
	if err != nil {
		return SegmentRef{}, err
	}
	payloadStat, err := payloadDataTmp.Stat()
	if err != nil {
		return SegmentRef{}, err
	}

	newH := eventLogV3Header{
		fromBlock:     srcH.fromBlock,
		toBlock:       srcH.toBlock,
		rowCount:      srcH.rowCount,
		rowFrameRows:  eventLogV7RowFrameRows,
		payloadTarget: eventLogV7PayloadTarget,
	}
	newH.blockDictOffset, newH.blockDictLength = eventLogV3HeaderSize, srcH.blockDictLength
	newH.txDictOffset, newH.txDictLength = newH.blockDictOffset+newH.blockDictLength, 8
	newH.rowDirOffset, newH.rowDirLength = newH.txDictOffset+newH.txDictLength, uint64(8+len(newRowFrames)*eventLogV3FrameDirEntry)
	newH.rowDataOffset, newH.rowDataLength = newH.rowDirOffset+newH.rowDirLength, uint64(rowStat.Size())
	newH.payloadDirOffset, newH.payloadDirLength = newH.rowDataOffset+newH.rowDataLength, uint64(8+len(payloadWriter.frames)*eventLogV3FrameDirEntry)
	newH.payloadDataOffset, newH.payloadDataLength = newH.payloadDirOffset+newH.payloadDirLength, uint64(payloadStat.Size())
	newH.addressIndexOffset, newH.addressIndexLength = newH.payloadDataOffset+newH.payloadDataLength, srcH.addressIndexLength
	newH.topicIndexOffset, newH.topicIndexLength = newH.addressIndexOffset+newH.addressIndexLength, srcH.topicIndexLength

	return finalizeTranscodedEventLogV8File(dir, leafDir, baseRel, seg.ref, func(dst *os.File) error {
		if err := writeEventLogV3HeaderWithVersion(dst, EventLogSegmentV8Version, newH); err != nil {
			return err
		}
		if err := copyEventLogSectionVerbatim(dst, seg.file, srcH.blockDictOffset, srcH.blockDictLength); err != nil {
			return err
		}
		if err := binary.Write(dst, binary.BigEndian, uint64(0)); err != nil {
			return err
		}
		if err := writeEventLogV3FrameDir(dst, newRowFrames, newH.rowDataOffset); err != nil {
			return err
		}
		if err := copyEventLogV3Temp(dst, rowDataTmp); err != nil {
			return err
		}
		if err := writeEventLogV3FrameDir(dst, payloadWriter.frames, newH.payloadDataOffset); err != nil {
			return err
		}
		if err := copyEventLogV3Temp(dst, payloadDataTmp); err != nil {
			return err
		}
		if err := copyRelocatedEventLogLookupV5(dst, seg.file, srcH.addressIndexOffset, srcH.addressIndexLength, seg.size, newH.addressIndexOffset, eventLogAddressLookupKeySize, false); err != nil {
			return err
		}
		return copyRelocatedEventLogLookupV5(dst, seg.file, srcH.topicIndexOffset, srcH.topicIndexLength, seg.size, newH.topicIndexOffset, 32, true)
	}, ownerScope)
}

func finalizeTranscodedEventLogV8File(dir, leafDir, baseRel string, origRef SegmentRef, writeFn func(*os.File) error, ownerScope *pendingOutputScope) (SegmentRef, error) {
	finalTmp, finalName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, filepath.Base(baseRel))
	if err != nil {
		return SegmentRef{}, err
	}
	removeFinalTmp := true
	defer func() {
		if removeFinalTmp {
			if finalTmp != nil {
				_ = finalTmp.Close()
			}
			_ = os.Remove(finalName)
		}
	}()
	if err := writeFn(finalTmp); err != nil {
		return SegmentRef{}, err
	}
	size, checksum, err := closeAndHashStateDomainChangeBinaryTemp(finalTmp, finalName)
	if err != nil {
		return SegmentRef{}, err
	}
	finalTmp = nil
	finalRel := filepath.ToSlash(contentAddressedSnapshotPath(baseRel, checksum))

	var localScope *pendingOutputScope
	installScope := ownerScope
	if installScope == nil {
		localScope = newPendingOutputScope(dir)
		installScope = localScope
	}
	validated := false
	defer func() {
		if localScope == nil {
			return
		}
		if validated {
			localScope.Release()
			return
		}
		created := localScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, nil, created...)
	}()

	outcome, err := installImmutableSnapshotFile(dir, finalRel, finalName, size, checksum, installScope)
	if outcome.SrcConsumed {
		removeFinalTmp = false
	}
	newRef := SegmentRef{
		Dataset:          SegmentDatasetEventLog,
		Kind:             SegmentEventLog,
		FromTxNum:        origRef.FromTxNum,
		ToTxNum:          origRef.ToTxNum,
		Path:             finalRel,
		Size:             size,
		Checksum:         checksum,
		SourceBlockHash:  origRef.SourceBlockHash,
		AggregationSteps: origRef.AggregationSteps,
	}
	if err != nil {
		return SegmentRef{}, err
	}
	if err := CheckEventLogSegment(dir, newRef); err != nil {
		return SegmentRef{}, fmt.Errorf("snapshots: verify transcoded V8 event log: %w", err)
	}
	validated = true
	return newRef, nil
}

// EventLogV8UpgradeOptions controls batch parallel upgrades of active event-log
// segments (< V8) to txDict-free V8 segments.
type EventLogV8UpgradeOptions struct {
	Workers        int
	DryRun         bool
	MaxSegments    int
	RetainObsolete bool
	// TxHashResolver verifies that local block bodies can recover canonical
	// txHash values for source segments before unlinking obsolete V2..V7 files.
	// Required when !DryRun && !RetainObsolete.
	TxHashResolver EventLogTxHashResolver
	// VerificationCache, when non-nil on non-dry-run upgrades, records each
	// newly published & verified active (indexRef, [v8Ref]) pair into the
	// advisory verification cache and flushes it cleanly before returning.
	VerificationCache *ChainFreezerVerificationCache
	Progress          func(EventLogV8UpgradeProgress)
}

// EventLogV8UpgradeProgress reports per-segment completion progress during
// UpgradeEventLogsV8Context.
type EventLogV8UpgradeProgress struct {
	TotalEligible int
	Completed     int
	Upgraded      int
	FromBlock     uint64
	ToBlock       uint64
	SourceVersion uint32
	OldPath       string
	NewPath       string
	BytesBefore   uint64
	BytesAfter    uint64
	Elapsed       time.Duration
}

// EventLogV8UpgradeResult summarizes one run of UpgradeEventLogsV8Context.
type EventLogV8UpgradeResult struct {
	SnapshotDir       string  `json:"snapshotDir"`
	DryRun            bool    `json:"dryRun"`
	TotalSegments     int     `json:"totalSegments"`
	AlreadyV8         int     `json:"alreadyV8Segments"`
	EligibleSegments  int     `json:"eligibleSegments"`
	Upgraded          int     `json:"upgradedSegments"`
	RemainingEligible int     `json:"remainingEligibleSegments"`
	BatchesPublished  int     `json:"batchesPublished"`
	BytesBefore       uint64  `json:"bytesBefore"`
	BytesAfter        uint64  `json:"bytesAfter"`
	BytesSaved        int64   `json:"bytesSaved"`
	DeletedFiles      int     `json:"deletedFiles"`
	RetiredTrimmed    int     `json:"retiredTrimmed"`
	Generation        uint64  `json:"generation"`
	ElapsedSeconds    float64 `json:"elapsedSeconds"`
}

type eventLogV8UpgradeCandidate struct {
	ref     SegmentRef
	version uint32
}

// UpgradeEventLogsV8Context upgrades active event-log segments with version < 8
// into txDict-free V8 segments in parallel bounded batches with atomic manifest
// publication, verification before publish, and optional immediate cleanup of
// obsolete replaced files.
func UpgradeEventLogsV8Context(ctx context.Context, dir string, opts EventLogV8UpgradeOptions) (*EventLogV8UpgradeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if dir == "" {
		return nil, errors.New("snapshots: V8 event-log upgrade directory is empty")
	}
	if opts.MaxSegments < 0 {
		return nil, fmt.Errorf("snapshots: V8 event-log upgrade max-segments %d must be >= 0", opts.MaxSegments)
	}
	if !opts.DryRun && !opts.RetainObsolete && opts.TxHashResolver == nil {
		return nil, errEventLogV8DestructiveRequiresResolver
	}
	if !opts.DryRun {
		if pending, jErr := hasPendingHistoryMigrationJournal(dir); jErr != nil {
			return nil, jErr
		} else if pending {
			return nil, errPendingHistoryMigrationJournal
		}
	}
	started := time.Now()
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}

	evRefs := eventLogRefs(manifest)
	eligible := make([]eventLogV8UpgradeCandidate, 0, len(evRefs))
	alreadyV8 := 0
	var totalEligibleBytes uint64
	for _, ref := range evRefs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ver, err := eventLogSegmentVersionFast(dir, ref)
		if err != nil {
			return nil, fmt.Errorf("snapshots: probe event-log segment %q: %w", ref.Path, err)
		}
		if ver == EventLogSegmentV8Version {
			alreadyV8++
			continue
		}
		if ver == EventLogSegmentV3Version || ver < EventLogSegmentVersion || ver > EventLogSegmentV8Version {
			return nil, fmt.Errorf("snapshots: unsupported event-log segment %q version %d for V8 upgrade", ref.Path, ver)
		}
		eligible = append(eligible, eventLogV8UpgradeCandidate{ref: ref, version: ver})
		totalEligibleBytes += ref.Size
	}

	// Process largest segments first so disk space is reclaimed earliest; break
	// ties deterministically by ascending FromTxNum.
	sort.Slice(eligible, func(i, j int) bool {
		if eligible[i].ref.Size != eligible[j].ref.Size {
			return eligible[i].ref.Size > eligible[j].ref.Size
		}
		return eligible[i].ref.FromTxNum < eligible[j].ref.FromTxNum
	})

	res := &EventLogV8UpgradeResult{
		SnapshotDir:       dir,
		DryRun:            opts.DryRun,
		TotalSegments:     len(evRefs),
		AlreadyV8:         alreadyV8,
		EligibleSegments:  len(eligible),
		RemainingEligible: len(eligible),
		Generation:        manifest.Generation,
	}
	if opts.DryRun {
		res.BytesBefore = totalEligibleBytes
		res.BytesAfter = totalEligibleBytes
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}
	if opts.VerificationCache != nil {
		defer func() {
			if flushErr := opts.VerificationCache.Flush(); flushErr != nil {
				coldSnapshotLog.Warn("Could not flush advisory event-log verification cache after V8 upgrade", "err", flushErr)
			}
		}()
	}

	expectedGen := manifest.Generation
	currentManifest := manifest

	// Reconcile any leftover retired event-log entries from an earlier
	// interrupted V8 upgrade (either obsolete files still on disk or already-
	// unlinked files still listed in manifest.Retired) when !RetainObsolete.
	reconcileRetiredEventLogs := func() error {
		if opts.RetainObsolete {
			return nil
		}
		return reconcileRetiredEventLogsAfterV8Upgrade(ctx, dir, &currentManifest, &expectedGen, res, opts.TxHashResolver)
	}

	if len(eligible) == 0 {
		if err := reconcileRetiredEventLogs(); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, nil
	}

	workList := eligible
	if opts.MaxSegments > 0 && len(workList) > opts.MaxSegments {
		workList = workList[:opts.MaxSegments]
	}

	workers := opts.Workers
	if workers <= 0 {
		workers = eventLogV8UpgradeDefaultWorker
	}
	if workers > eventLogV8UpgradeMaxWorkers {
		workers = eventLogV8UpgradeMaxWorkers
	}
	if workers > len(workList) {
		workers = len(workList)
	}
	batchSize := max(workers*2, eventLogV8UpgradeMinBatchSize)

	completed := 0

	for bStart := 0; bStart < len(workList); bStart += batchSize {
		if err := ctx.Err(); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
		bEnd := min(bStart+batchSize, len(workList))
		batch := workList[bStart:bEnd]

		if err := func() error {
			batchNewRefs := make([]SegmentRef, len(batch))
			batchOldRefs := make([]SegmentRef, len(batch))
			batchSourceBindings := make([]verifiedActiveV8Binding, len(batch))
			for i, item := range batch {
				batchOldRefs[i] = item.ref
			}

			pending := newPendingOutputScope(dir)
			endBuild := beginPendingSnapshotBuild(dir)
			batchCommitted := false
			postRenameUncertain := false
			defer func() {
				endBuild()
				if batchCommitted || postRenameUncertain {
					pending.Release()
					return
				}
				created := pending.ReleaseForCleanup()
				reclaimUnreferencedBuiltOutputs(dir, currentManifest, created...)
			}()

			batchWorkers := min(workers, len(batch))
			batchCtx, cancelBatch := context.WithCancel(ctx)
			defer cancelBatch()
			jobs := make(chan int, len(batch))
			for i := range batch {
				jobs <- i
			}
			close(jobs)

			var firstErr error
			var errOnce sync.Once
			setErr := func(e error) {
				if e == nil {
					return
				}
				errOnce.Do(func() {
					firstErr = e
					cancelBatch()
				})
			}

			var wg sync.WaitGroup
			wg.Add(batchWorkers)
			for w := 0; w < batchWorkers; w++ {
				go func() {
					defer wg.Done()
					for idx := range jobs {
						if err := batchCtx.Err(); err != nil {
							return
						}
						newRef, srcBinding, err := transcodeEventLogSegmentToV8WithProofAndPolicy(batchCtx, dir, batch[idx].ref, pending, opts.TxHashResolver, !opts.RetainObsolete)
						if err != nil {
							setErr(err)
							return
						}
						if srcBinding.version != batch[idx].version || srcBinding.version >= EventLogSegmentV8Version {
							setErr(fmt.Errorf("snapshots: event-log upgrade source %q authenticated version %d != probed version %d", batch[idx].ref.Path, srcBinding.version, batch[idx].version))
							return
						}
						batchNewRefs[idx] = newRef
						batchSourceBindings[idx] = srcBinding
					}
				}()
			}
			wg.Wait()

			if firstErr != nil {
				return firstErr
			}
			if err := ctx.Err(); err != nil {
				return err
			}

			pending.PinRefs(batchNewRefs...)
			endBuild()

			markerAction := eventLogMarkerActionNone
			if opts.RetainObsolete && opts.TxHashResolver == nil {
				markerAction = eventLogMarkerActionAddPending
			} else if opts.RetainObsolete && opts.TxHashResolver != nil {
				// Retained + 100% verified recoverability: clear stale pending
				// entries atomically inside manifestPublicationMu right after rename.
				markerAction = eventLogMarkerActionClearReplaced
			}
			// P1-03a: For destructive upgrades (!opts.RetainObsolete), do NOT
			// promote existing pending markers during publication; route ALL
			// pending -> verified_for_removal promotions through guarded cleanup
			// (deleteObsoleteEventLogCompactionFilesWithGuard) so corrupted V8
			// outputs abort before promotion or roll back to pending on abort.
			published, publishedDigest, publishedBindings, pubErr := publishEventLogV8UpgradeBatchManifestWithAction(dir, batchOldRefs, batchNewRefs, expectedGen, markerAction)
			if pubErr != nil && published == nil {
				if isManifestPostRenameSyncError(pubErr) {
					postRenameUncertain = true
				}
				return pubErr
			}
			batchCommitted = true
			pending.Release()
			currentManifest = published
			expectedGen = published.Generation
			res.Generation = published.Generation
			res.BatchesPublished++

			for i, item := range batch {
				newRef := batchNewRefs[i]
				completed++
				res.Upgraded++
				res.RemainingEligible--
				res.BytesBefore += item.ref.Size
				res.BytesAfter += newRef.Size
				res.BytesSaved += signedByteSavings(item.ref.Size, newRef.Size)
				if opts.Progress != nil {
					opts.Progress(EventLogV8UpgradeProgress{
						TotalEligible: len(workList),
						Completed:     completed,
						Upgraded:      res.Upgraded,
						FromBlock:     item.ref.FromTxNum,
						ToBlock:       item.ref.ToTxNum,
						SourceVersion: item.version,
						OldPath:       item.ref.Path,
						NewPath:       newRef.Path,
						BytesBefore:   item.ref.Size,
						BytesAfter:    newRef.Size,
						Elapsed:       time.Since(started),
					})
				}
			}
			if pubErr != nil {
				// P2-01b: Manifest publication succeeded (published != nil), so
				// newly published active V8 files and counters are preserved and
				// obsolete sources are NOT unlinked on post-publication error.
				return pubErr
			}

			if opts.VerificationCache != nil {
				opts.VerificationCache.pruneEventLogSourceRecords(batchOldRefs)
				publishedEvRefs := eventLogRefs(published)
				publishedIdxRefs := eventLogIndexRefs(published)
				indexByRange := make(map[[2]uint64]SegmentRef, len(publishedIdxRefs))
				for _, idxRef := range publishedIdxRefs {
					indexByRange[[2]uint64{idxRef.FromTxNum, idxRef.ToTxNum}] = idxRef
				}
				for _, v8Ref := range batchNewRefs {
					indexRef, ok := indexByRange[[2]uint64{v8Ref.FromTxNum, v8Ref.ToTxNum}]
					if !ok {
						continue
					}
					companions := eventLogRefsForIndex(publishedEvRefs, indexRef)
					if len(companions) != 1 || companions[0] != v8Ref {
						continue
					}
					if err := verifyEventLogIndexAgainstVerifiedCompactSegment(ctx, dir, indexRef, v8Ref, publishedBindings[v8Ref.Path]); err != nil {
						coldSnapshotLog.Warn("Skipping verification cache trust record for unverified event-log index after V8 upgrade",
							"index", indexRef.Path, "segment", v8Ref.Path, "err", err)
						continue
					}
					if err := opts.VerificationCache.recordTrustedEventLogs(dir, indexRef, []SegmentRef{v8Ref}); err != nil {
						coldSnapshotLog.Warn("Could not record trusted V8 event-log verification proof",
							"index", indexRef.Path, "segment", v8Ref.Path, "err", err)
					}
				}
			}

			if !opts.RetainObsolete {
				activeByRetired := make(map[string][]verifiedActiveV8Binding, len(batchOldRefs))
				verifiedSources := make(map[string]verifiedActiveV8Binding, len(batchOldRefs))
				promotePending := make(map[string]struct{}, len(batchOldRefs))
				for i, oldRef := range batchOldRefs {
					if b, ok := publishedBindings[batchNewRefs[i].Path]; ok {
						activeByRetired[oldRef.Path] = []verifiedActiveV8Binding{b}
					}
					if batchSourceBindings[i].physPath != "" {
						verifiedSources[oldRef.Path] = batchSourceBindings[i]
					}
					if oldRef.Path != "" {
						promotePending[oldRef.Path] = struct{}{}
					}
				}
				cleanupGuard := &eventLogCleanupGuard{
					expectedGen:                published.Generation,
					expectedDigest:             publishedDigest,
					activeByRetired:            activeByRetired,
					verifiedSources:            verifiedSources,
					promotePendingMarkers:      promotePending,
					requireVerifiedMainSources: true,
				}
				deletedRefs, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dir, batchOldRefs, nil, batchNewRefs, syncSnapshotOutputDirHook, cleanupGuard)
				res.DeletedFiles += len(deletedRefs)
				if len(deletedRefs) > 0 {
					deletedPaths := make(map[string]struct{}, len(deletedRefs))
					for p := range deletedRefs {
						deletedPaths[p] = struct{}{}
					}
					// P1-03: Trim manifest.Retired AND clear unreferenced marker
					// entries atomically inside manifestPublicationMu.
					trimmedManifest, trimmedNow, _, trimErr := trimUnlinkedEventLogRetiredManifestExpectedGenWithMarkerClear(dir, expectedGen, deletedPaths, deletedRefs)
					res.RetiredTrimmed += trimmedNow
					if trimmedManifest != nil {
						currentManifest = trimmedManifest
						expectedGen = trimmedManifest.Generation
						res.Generation = trimmedManifest.Generation
					}
					if trimErr != nil {
						if derr != nil {
							return errors.Join(derr, trimErr)
						}
						return trimErr
					}
				}
				if derr != nil {
					return derr
				}
			}
			return nil
		}(); err != nil {
			res.ElapsedSeconds = time.Since(started).Seconds()
			return res, err
		}
	}

	if err := reconcileRetiredEventLogs(); err != nil {
		res.ElapsedSeconds = time.Since(started).Seconds()
		return res, err
	}
	res.ElapsedSeconds = time.Since(started).Seconds()
	return res, nil
}

type verifiedActiveV8Binding struct {
	ref      SegmentRef
	physPath string
	stat     os.FileInfo
	fp       verifiedSnapshotFileFingerprint
	version  uint32
}

// verifyEventLogSegmentFileAndCaptureBinding hashes ref over a single open
// regular-file descriptor and captures its exact (physPath, stat, fp) binding
// from that same descriptor before closing it (zero close-then-Lstat gap).
func verifyEventLogSegmentFileAndCaptureBinding(ctx context.Context, dir string, ref SegmentRef) (verifiedActiveV8Binding, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return verifiedActiveV8Binding{}, err
	}
	if strings.TrimSpace(ref.Checksum) == "" {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q missing required checksum", ref.Path)
	}
	file, canonRoot, _, physPath, preStat, err := openSnapshotRegularFileStrict(dir, ref.Path)
	if err != nil {
		return verifiedActiveV8Binding{}, err
	}
	defer file.Close()

	preFP := snapshotFileFingerprint(preStat)
	size := uint64(preStat.Size())
	if ref.Size != 0 && size != ref.Size {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q size %d, want %d", ref.Path, size, ref.Size)
	}
	gotChecksum, err := hashOpenFileSHA256Context(ctx, file, size)
	if err != nil {
		return verifiedActiveV8Binding{}, err
	}
	if !strings.EqualFold(gotChecksum, ref.Checksum) {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q checksum %s, want %s", ref.Path, gotChecksum, ref.Checksum)
	}
	postStat, err := file.Stat()
	if err != nil {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: stat active V8 replacement %q after checksum: %w", ref.Path, err)
	}
	postFP := snapshotFileFingerprint(postStat)
	if !postStat.Mode().IsRegular() || uint64(postStat.Size()) != size || !snapshotFileIdentityMatches(preFP, postFP) {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q changed identity during checksum verification", ref.Path)
	}
	_, _, postPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
	if pathErr != nil || postPhys != physPath {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q changed physical binding during verification", ref.Path)
	}
	lStat, lErr := os.Lstat(physPath)
	if lErr != nil {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: lstat active V8 replacement %q after verification: %w", ref.Path, lErr)
	}
	if !lStat.Mode().IsRegular() || !os.SameFile(postStat, lStat) || !snapshotFileIdentityMatches(postFP, snapshotFileFingerprint(lStat)) {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: active V8 replacement %q replaced during verification", ref.Path)
	}
	var magic [8]byte
	if _, err := file.ReadAt(magic[:], 0); err != nil {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: read authenticated magic for active segment %q: %w", ref.Path, err)
	}
	authVersion, ok := eventLogMagicVersion(magic)
	if !ok {
		return verifiedActiveV8Binding{}, fmt.Errorf("snapshots: unrecognized authenticated magic in active segment %q", ref.Path)
	}
	return verifiedActiveV8Binding{
		ref:      ref,
		physPath: physPath,
		stat:     postStat,
		fp:       postFP,
		version:  authVersion,
	}, nil
}

func unreferencedMarkerClearPaths(m *Manifest, candidates map[string]struct{}, retryable map[string]SegmentRef) ([]string, error) {
	if len(candidates) == 0 {
		return nil, nil
	}
	present := make(map[string]struct{})
	if m != nil {
		for _, ref := range m.Segments {
			if ref.Path != "" {
				present[ref.Path] = struct{}{}
			}
		}
		for _, ref := range m.Retired {
			if ref.Path != "" {
				present[ref.Path] = struct{}{}
			}
		}
	}
	var out []string
	for p := range candidates {
		if _, stillRetry := retryable[p]; stillRetry {
			continue
		}
		norm, err := validateEventLogV8MarkerRelPath(p)
		if err != nil {
			return nil, err
		}
		if _, stillPresent := present[norm]; stillPresent {
			continue
		}
		out = append(out, norm)
	}
	return out, nil
}

func cleanupStaleEventLogV8MarkersUnderPublicationLock(dir, canonRoot string, expectedGen uint64) (*Manifest, [32]byte, []SegmentRef, map[string]struct{}, map[string]string, error) {
	return cleanupStaleEventLogV8MarkersWithAuth(context.Background(), dir, canonRoot, expectedGen)
}

func cleanupStaleEventLogV8MarkersWithAuth(ctx context.Context, dir, canonRoot string, expectedGen uint64) (*Manifest, [32]byte, []SegmentRef, map[string]struct{}, map[string]string, error) {
	var zeroDigest [32]byte
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, zeroDigest, nil, nil, nil, err
	}

	// Phase 1 (under manifestPublicationMu): inspect authoritative manifest &
	// marker states, clear already-orphaned verified_for_removal entries, and
	// collect any pending entries that appear covered strictly by active <V8
	// segments (without clearing pending entries until Phase 2 authenticates
	// those covering <V8 files via open-fd SHA-256 + magic version < V8).
	var (
		snapManifest       *Manifest
		expectedDigest     [32]byte
		activeV8Refs       []SegmentRef
		activeLegacyRefs   []SegmentRef
		activePaths        map[string]struct{}
		markerStates       map[string]string
		pendingCandidates  []string
		pendingRetiredRefs []SegmentRef
	)
	if err := func() error {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		var err error
		snapManifest, expectedDigest, _, err = readManifestSnapshotStrict(canonRoot)
		if err != nil {
			return err
		}
		if snapManifest.Generation != expectedGen {
			return fmt.Errorf("snapshots: V8 reconciliation manifest generation changed concurrently from %d to %d", expectedGen, snapManifest.Generation)
		}
		markerStates, err = loadEventLogV8UnverifiedRetainedStates(canonRoot)
		if err != nil {
			return err
		}

		activePaths = make(map[string]struct{}, len(snapManifest.Segments))
		for _, ref := range snapManifest.Segments {
			if ref.Path != "" {
				activePaths[filepath.ToSlash(filepath.Clean(ref.Path))] = struct{}{}
			}
			if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog {
				continue
			}
			ver, err := eventLogSegmentVersionFast(dir, ref)
			if err != nil {
				return fmt.Errorf("snapshots: probe active event-log segment %q during V8 reconciliation: %w", ref.Path, err)
			}
			if ver == EventLogSegmentV8Version {
				activeV8Refs = append(activeV8Refs, ref)
			} else {
				activeLegacyRefs = append(activeLegacyRefs, ref)
			}
		}

		retiredByNorm := make(map[string]SegmentRef, len(snapManifest.Retired))
		for _, ref := range snapManifest.Retired {
			if ref.Path != "" {
				retiredByNorm[filepath.ToSlash(filepath.Clean(ref.Path))] = ref
			}
		}

		if len(markerStates) > 0 {
			activeV8RangeSet, activeV8OK := newMergedTxRangeSet(activeV8Refs)
			activeLegacyRangeSet, activeLegacyOK := newMergedTxRangeSet(activeLegacyRefs)
			var orphanVerifiedClear []string
			for relPath, state := range markerStates {
				_, inActive := activePaths[relPath]
				retRef, inRetired := retiredByNorm[relPath]
				switch state {
				case eventLogV8RetainedStateVerifiedForRemoval:
					if !inActive && !inRetired {
						orphanVerifiedClear = append(orphanVerifiedClear, relPath)
					}
				case eventLogV8RetainedStatePending:
					if !inActive && inRetired &&
						retRef.Kind == SegmentEventLog && retRef.normalizedDataset() == SegmentDatasetEventLog &&
						(!activeV8OK || !activeV8RangeSet.overlapsRef(retRef)) &&
						activeLegacyOK && activeLegacyRangeSet.coversRef(retRef) {
						pendingCandidates = append(pendingCandidates, relPath)
						pendingRetiredRefs = append(pendingRetiredRefs, retRef)
					}
				}
			}
			if len(orphanVerifiedClear) > 0 {
				if err := removeEventLogV8UnverifiedRetainedIfState(canonRoot, orphanVerifiedClear, eventLogV8RetainedStateVerifiedForRemoval); err != nil {
					return err
				}
				for _, p := range orphanVerifiedClear {
					delete(markerStates, p)
				}
			}
		}
		return nil
	}(); err != nil {
		return nil, zeroDigest, nil, nil, nil, err
	}

	if len(pendingCandidates) == 0 {
		return snapManifest, expectedDigest, activeV8Refs, activePaths, markerStates, nil
	}

	// Phase 2 (OUTSIDE manifestPublicationMu): authenticate EVERY covering
	// active <V8 replacement via open-fd SHA-256 + authenticated magic version
	// (< V8) + identity binding before clearing any pending marker.
	pendingRangeSet, ok := newMergedTxRangeSet(pendingRetiredRefs)
	if !ok {
		return nil, zeroDigest, nil, nil, nil, errors.New("snapshots: invalid pending retired event-log range during Step 0 authentication")
	}
	coveringLegacy := pendingRangeSet.filterOverlapping(activeLegacyRefs)
	coveringLegacyRangeSet, coverOK := newMergedTxRangeSet(coveringLegacy)
	if len(coveringLegacy) == 0 || !coverOK || !coveringLegacyRangeSet.coversAll(pendingRetiredRefs) {
		return nil, zeroDigest, nil, nil, nil, errors.New("snapshots: active <V8 segments do not cover pending stale markers")
	}
	coveringBindings := make([]verifiedActiveV8Binding, 0, len(coveringLegacy))
	for _, legRef := range coveringLegacy {
		b, bindErr := verifyEventLogSegmentFileAndCaptureBinding(ctx, dir, legRef)
		if bindErr != nil {
			return nil, zeroDigest, nil, nil, nil, fmt.Errorf("snapshots: authenticate covering <V8 segment %q before clearing pending markers: %w", legRef.Path, bindErr)
		}
		if b.version >= EventLogSegmentV8Version {
			return nil, zeroDigest, nil, nil, nil, fmt.Errorf("snapshots: covering active segment %q authenticated as version %d (expected <V8) before clearing pending markers", legRef.Path, b.version)
		}
		coveringBindings = append(coveringBindings, b)
	}
	if hook := testBeforeStep0LegacyMarkerClearHook; hook != nil {
		hook(canonRoot)
	}

	// Phase 3 (re-acquire manifestPublicationMu): verify manifest gen/digest
	// AND every authenticated covering <V8 file binding still match before
	// clearing the pending markers.
	if err := func() error {
		manifestPublicationMu.Lock()
		defer manifestPublicationMu.Unlock()

		curSnap, curDigest, _, err := readManifestSnapshotStrict(canonRoot)
		if err != nil {
			return err
		}
		if curSnap.Generation != expectedGen || curDigest != expectedDigest {
			return fmt.Errorf("snapshots: V8 reconciliation manifest changed concurrently before clearing legacy-covered pending markers (gen=%d want=%d)", curSnap.Generation, expectedGen)
		}
		for _, b := range coveringBindings {
			_, _, curPhys, pathErr := resolveValidatedSnapshotPath(canonRoot, b.ref.Path)
			if pathErr != nil || curPhys != b.physPath {
				return fmt.Errorf("snapshots: covering <V8 segment %q changed path before clearing pending markers", b.ref.Path)
			}
			curStat, stErr := os.Lstat(curPhys)
			if stErr != nil || !curStat.Mode().IsRegular() || !os.SameFile(b.stat, curStat) || !snapshotFileIdentityMatches(b.fp, snapshotFileFingerprint(curStat)) {
				return fmt.Errorf("snapshots: covering <V8 segment %q changed identity before clearing pending markers", b.ref.Path)
			}
		}
		if err := removeEventLogV8UnverifiedRetainedIfState(canonRoot, pendingCandidates, eventLogV8RetainedStatePending); err != nil {
			return err
		}
		for _, p := range pendingCandidates {
			delete(markerStates, p)
		}
		snapManifest = curSnap
		return nil
	}(); err != nil {
		return nil, zeroDigest, nil, nil, nil, err
	}
	return snapManifest, expectedDigest, activeV8Refs, activePaths, markerStates, nil
}

// buildOverlappingActiveV8BindingsMap precomputes, for each retired ref, ONLY
// the overlapping active V8 replacement binding(s) in O(N log M), so per-file
// lock-held cleanup verification stays O(1) per file instead of O(N*M).
func buildOverlappingActiveV8BindingsMap(retired []SegmentRef, activeBindings []verifiedActiveV8Binding) map[string][]verifiedActiveV8Binding {
	if len(retired) == 0 || len(activeBindings) == 0 {
		return nil
	}
	sortedActive := append([]verifiedActiveV8Binding(nil), activeBindings...)
	sort.Slice(sortedActive, func(i, j int) bool {
		if sortedActive[i].ref.FromTxNum != sortedActive[j].ref.FromTxNum {
			return sortedActive[i].ref.FromTxNum < sortedActive[j].ref.FromTxNum
		}
		return sortedActive[i].ref.ToTxNum < sortedActive[j].ref.ToTxNum
	})
	// Active event-log segments are non-overlapping and sorted by FromTxNum, so
	// prefixMaxTo[i] == max_{k<=i} sortedActive[k].ref.ToTxNum is monotonic.
	prefixMaxTo := make([]uint64, len(sortedActive))
	var maxTo uint64
	for i, b := range sortedActive {
		if b.ref.ToTxNum > maxTo {
			maxTo = b.ref.ToTxNum
		}
		prefixMaxTo[i] = maxTo
	}
	out := make(map[string][]verifiedActiveV8Binding, len(retired))
	for _, r := range retired {
		if r.Path == "" {
			continue
		}
		start := sort.Search(len(prefixMaxTo), func(i int) bool {
			return prefixMaxTo[i] >= r.FromTxNum
		})
		var overlapping []verifiedActiveV8Binding
		for i := start; i < len(sortedActive); i++ {
			if sortedActive[i].ref.FromTxNum > r.ToTxNum {
				break
			}
			if sortedActive[i].ref.ToTxNum >= r.FromTxNum {
				overlapping = append(overlapping, sortedActive[i])
			}
		}
		if len(overlapping) > 0 {
			out[r.Path] = overlapping
		}
	}
	return out
}

// reconcileRetiredEventLogsAfterV8Upgrade cleans up any retired event-log
// segments left behind by a prior interrupted or --retain-obsolete V8 upgrade
// whose block ranges are covered by verified active V8 segments:
//  1. Atomically cleans orphaned/stale marker entries under manifestPublicationMu
//     even when manifest.Retired is empty.
//  2. Fully authenticates active V8 replacements (structural/CRC/index +
//     single-fd SHA-256 + binding capture).
//  3. Rejects missing "pending" unverified-retained files fail-closed; allows
//     missing files only if unmarked or already "verified_for_removal".
//  4. Verifies open-fd SHA-256 + 100% recoverability + post-consume identity of
//     every present retired source and durably transitions marked paths to
//     "verified_for_removal" BEFORE unlinking.
//  5. Enforces manifest generation + digest, O(1) per-file active V8 bindings,
//     and exact verified retired source identity INSIDE historyReadLeaseGate +
//     manifestPublicationMu.
//  6. Trims manifest.Retired under strict expectedGen AND clears marker entries
//     atomically inside manifestPublicationMu.
func reconcileRetiredEventLogsAfterV8Upgrade(ctx context.Context, dir string, currentManifest **Manifest, expectedGen *uint64, res *EventLogV8UpgradeResult, resolver EventLogTxHashResolver) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if currentManifest == nil || *currentManifest == nil {
		return nil
	}
	if resolver == nil {
		return errEventLogV8DestructiveRequiresResolver
	}
	canonRoot, err := resolveSnapshotRootStrict(dir)
	if err != nil {
		return err
	}

	// Step 0 (P1-03 + P1-04): Clean orphaned verified_for_removal markers and
	// authenticate any covering <V8 replacements before clearing legacy-covered
	// pending markers BEFORE early returns!
	m, expectedDigest, activeV8Refs, activePaths, markerStates, err := cleanupStaleEventLogV8MarkersWithAuth(ctx, dir, canonRoot, *expectedGen)
	if err != nil {
		return err
	}
	*currentManifest = m

	if len(m.Retired) == 0 || len(activeV8Refs) == 0 {
		return nil
	}

	activeV8RangeSet, activeV8OK := newMergedTxRangeSet(activeV8Refs)
	if !activeV8OK || activeV8RangeSet.empty() {
		return nil
	}
	var candidates []SegmentRef
	for _, ref := range m.Retired {
		if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog || ref.Path == "" {
			continue
		}
		norm := filepath.ToSlash(filepath.Clean(ref.Path))
		if _, isActive := activePaths[norm]; isActive {
			continue
		}
		if !activeV8RangeSet.coversRef(ref) {
			continue
		}
		candidates = append(candidates, ref)
	}
	if len(candidates) == 0 {
		return nil
	}

	// Authenticate every active V8 replacement completely (structural/CRC/index
	// + single-fd SHA-256 + binding capture) before touching any retired source.
	candidateRangeSet, candOK := newMergedTxRangeSet(candidates)
	if !candOK {
		return errors.New("snapshots: retired event-log candidates contain invalid range")
	}
	activeReplacements := candidateRangeSet.filterOverlapping(activeV8Refs)
	activeReplacementRangeSet, repOK := newMergedTxRangeSet(activeReplacements)
	if len(activeReplacements) == 0 || !repOK || !activeReplacementRangeSet.coversAll(candidates) {
		return errors.New("snapshots: active V8 replacements do not fully cover retired event-log candidates")
	}
	if err := verifyActiveEventLogsForRetiredInternal(ctx, dir, m, candidates, nil, true); err != nil {
		return fmt.Errorf("snapshots: verify active V8 replacements before retired cleanup: %w", err)
	}
	activeBindings := make([]verifiedActiveV8Binding, 0, len(activeReplacements))
	for _, activeRef := range activeReplacements {
		binding, bindErr := verifyEventLogSegmentFileAndCaptureBinding(ctx, dir, activeRef)
		if bindErr != nil {
			return fmt.Errorf("snapshots: verify active V8 replacement before retired cleanup: %w", bindErr)
		}
		activeBindings = append(activeBindings, binding)
	}

	// Strictly inspect EVERY candidate retired source file. Missing files marked
	// "pending" fail closed; present files must pass pre-consume SHA-256 + open
	// fd binding, 100% recoverability verification, AND post-consume identity
	// revalidation (P1-02) before being marked "verified_for_removal".
	var toDelete []SegmentRef
	var toMarkVerified []string
	verifiedSources := make(map[string]verifiedActiveV8Binding, len(candidates))
	trimCandidates := make(map[string]SegmentRef)
	for _, ref := range candidates {
		if err := ctx.Err(); err != nil {
			return err
		}
		normRel, _, physPath, pathErr := resolveValidatedSnapshotPath(canonRoot, ref.Path)
		if pathErr != nil {
			return fmt.Errorf("snapshots: validate retired event-log source %q: %w", ref.Path, pathErr)
		}
		st, statErr := os.Lstat(physPath)
		if os.IsNotExist(statErr) {
			if state, marked := markerStates[normRel]; marked && state != eventLogV8RetainedStateVerifiedForRemoval {
				return fmt.Errorf("snapshots: unverified-retained event-log source %q is missing on disk before txHash recoverability verification", ref.Path)
			}
			trimCandidates[ref.Path] = ref
			continue
		}
		if statErr != nil {
			return fmt.Errorf("snapshots: stat retired event-log source %q: %w", ref.Path, statErr)
		}
		if !st.Mode().IsRegular() {
			return fmt.Errorf("snapshots: retired event-log source %q is not a regular file", ref.Path)
		}
		// P1-03: Open -> authenticate SHA-256 & identity -> ONLY THEN parse
		// header directly from that same open descriptor.
		seg, proof, openErr := openAuthenticatedEventLogSegment(ctx, dir, ref)
		if openErr != nil {
			return fmt.Errorf("snapshots: open retired event-log source %q for V8 reconciliation: %w", ref.Path, openErr)
		}
		recErr := verifyEventLogSourceTxHashRecoverability(ctx, seg, resolver)
		var postErr error
		if recErr == nil {
			postErr = proof.verifyAfterConsume(ctx)
		}
		proof.close()
		if recErr != nil {
			return recErr
		}
		if postErr != nil {
			return postErr
		}
		toDelete = append(toDelete, ref)
		verifiedSources[ref.Path] = proof.binding()
		if state, marked := markerStates[normRel]; marked && state != eventLogV8RetainedStateVerifiedForRemoval {
			toMarkVerified = append(toMarkVerified, normRel)
		}
	}

	// P1-03a: Promote "pending" -> "verified_for_removal" INSIDE
	// deleteObsoleteEventLogCompactionFilesWithGuard's exclusive
	// historyReadLeaseGate + manifestPublicationMu section — strictly AFTER
	// authenticating expectedGen, expectedDigest, retired membership, active V8
	// bindings, and verified source identity, right BEFORE os.Remove.
	var promotePendingMarkers map[string]struct{}
	if len(toMarkVerified) > 0 {
		promotePendingMarkers = make(map[string]struct{}, len(toMarkVerified))
		for _, p := range toMarkVerified {
			promotePendingMarkers[p] = struct{}{}
		}
	}

	var deleteErr error
	if len(toDelete) > 0 {
		cleanupGuard := &eventLogCleanupGuard{
			expectedGen:                *expectedGen,
			expectedDigest:             expectedDigest,
			activeByRetired:            buildOverlappingActiveV8BindingsMap(toDelete, activeBindings),
			verifiedSources:            verifiedSources,
			promotePendingMarkers:      promotePendingMarkers,
			requireVerifiedMainSources: true,
		}
		deletedRefs, derr := deleteObsoleteEventLogCompactionFilesWithGuard(dir, toDelete, nil, activeReplacements, syncSnapshotOutputDirHook, cleanupGuard)
		res.DeletedFiles += len(deletedRefs)
		for p, r := range deletedRefs {
			trimCandidates[p] = r
		}
		deleteErr = derr
	}
	if len(trimCandidates) > 0 {
		trimPaths := make(map[string]struct{}, len(trimCandidates))
		for p := range trimCandidates {
			trimPaths[p] = struct{}{}
		}
		// P1-03: Trim manifest.Retired AND clear unreferenced marker entries
		// atomically inside manifestPublicationMu.
		trimmedManifest, trimmedNow, _, trimErr := trimUnlinkedEventLogRetiredManifestExpectedGenWithMarkerClear(dir, *expectedGen, trimPaths, trimCandidates)
		res.RetiredTrimmed += trimmedNow
		if trimmedManifest != nil {
			*currentManifest = trimmedManifest
			*expectedGen = trimmedManifest.Generation
			res.Generation = trimmedManifest.Generation
		}
		if trimErr != nil {
			if deleteErr != nil {
				return errors.Join(deleteErr, trimErr)
			}
			return trimErr
		}
	}
	return deleteErr
}

func publishEventLogV8UpgradeBatchManifest(dir string, oldRefs, newRefs []SegmentRef, expectedGen uint64) (*Manifest, error) {
	m, _, _, err := publishEventLogV8UpgradeBatchManifestWithAction(dir, oldRefs, newRefs, expectedGen, eventLogMarkerActionNone)
	return m, err
}

func publishEventLogV8UpgradeBatchManifestWithOptions(dir string, oldRefs, newRefs []SegmentRef, expectedGen uint64, markUnverifiedRetained bool) (*Manifest, error) {
	action := eventLogMarkerActionNone
	if markUnverifiedRetained {
		action = eventLogMarkerActionAddPending
	}
	m, _, _, err := publishEventLogV8UpgradeBatchManifestWithAction(dir, oldRefs, newRefs, expectedGen, action)
	return m, err
}

func publishEventLogV8UpgradeBatchManifestWithAction(dir string, oldRefs, newRefs []SegmentRef, expectedGen uint64, markerAction eventLogMarkerAction) (*Manifest, [32]byte, map[string]verifiedActiveV8Binding, error) {
	var zeroDigest [32]byte
	if len(oldRefs) != len(newRefs) || len(oldRefs) == 0 {
		return nil, zeroDigest, nil, errors.New("snapshots: invalid V8 event-log upgrade batch")
	}
	manifestPublicationMu.Lock()
	defer manifestPublicationMu.Unlock()

	guard, err := verifyAndSyncPhysicalSegmentRefsWithGuard(dir, newRefs, nil)
	if err != nil {
		return nil, zeroDigest, nil, err
	}
	canonRoot := guard.canonRoot
	if pending, jErr := hasPendingHistoryMigrationJournal(canonRoot); jErr != nil {
		return nil, zeroDigest, nil, jErr
	} else if pending {
		return nil, zeroDigest, nil, errPendingHistoryMigrationJournal
	}
	current, err := loadProductionManifestReadOnly(canonRoot)
	if err != nil {
		return nil, zeroDigest, nil, err
	}
	if current.Generation != expectedGen {
		return nil, zeroDigest, nil, fmt.Errorf("snapshots: V8 event-log upgrade manifest generation changed concurrently from %d to %d", expectedGen, current.Generation)
	}

	replacements := make(map[SegmentRef]SegmentRef, len(oldRefs))
	for i, oldRef := range oldRefs {
		replacements[oldRef] = newRefs[i]
	}
	matched := 0
	segments := make([]SegmentRef, 0, len(current.Segments))
	newlyRetired := make([]SegmentRef, 0, len(oldRefs))
	for _, ref := range current.Segments {
		if newRef, ok := replacements[ref]; ok {
			segments = append(segments, newRef)
			newlyRetired = append(newlyRetired, ref)
			matched++
			continue
		}
		segments = append(segments, ref)
	}
	if matched != len(oldRefs) {
		return nil, zeroDigest, nil, fmt.Errorf("snapshots: V8 event-log upgrade matched %d of %d source segments at manifest generation %d", matched, len(oldRefs), current.Generation)
	}

	retired := make([]SegmentRef, 0, len(current.Retired)+len(newlyRetired))
	existingRetired := make(map[SegmentRef]struct{}, len(current.Retired)+len(newlyRetired))
	for _, ref := range current.Retired {
		retired = append(retired, ref)
		existingRetired[ref] = struct{}{}
	}
	for _, ref := range newlyRetired {
		if _, exists := existingRetired[ref]; exists {
			continue
		}
		existingRetired[ref] = struct{}{}
		retired = append(retired, ref)
	}
	sortSegments(retired)

	next := &Manifest{
		Version:                  CurrentManifestVersion,
		CommitmentScheme:         current.CommitmentScheme,
		ElementVersion:           current.ElementVersion,
		Generation:               current.Generation + 1,
		PublishedUnix:            time.Now().Unix(),
		VisibleTxStart:           current.VisibleTxStart,
		VisibleTxEnd:             current.VisibleTxEnd,
		LatestStateTxNum:         current.LatestStateTxNum,
		HistoryStagingResetEpoch: current.HistoryStagingResetEpoch,
		PagedDelegationCertified: current.PagedDelegationCertified,
		SourceRows:               current.SourceRows,
		Chain:                    cloneChainIdentity(current.Chain),
		Progress:                 cloneProgress(current.Progress),
		Segments:                 segments,
		Retired:                  retired,
	}

	// Single-transaction ownership under manifestPublicationMu ->
	// eventLogV8UnverifiedRetainedMu (strictly acyclic leaf lock).
	var addedUnverifiedRetained []string
	if markerAction == eventLogMarkerActionAddPending {
		addedUnverifiedRetained, err = addEventLogV8UnverifiedRetained(canonRoot, newlyRetired)
		if err != nil {
			return nil, zeroDigest, nil, err
		}
	}
	publishedDigest, err := publishManifestLockedWithGuardAndDigest(dir, next, guard)
	if err != nil {
		if !isManifestPostRenameSyncError(err) && len(addedUnverifiedRetained) > 0 {
			rollbackEventLogV8UnverifiedRetainedIfNotRetired(canonRoot, addedUnverifiedRetained, current.Retired)
		}
		return nil, zeroDigest, nil, err
	}
	publishedBindings := activeV8BindingsFromPublicationGuard(newRefs, guard)
	// Post-rename marker cleanup runs WHILE STILL HOLDING
	// manifestPublicationMu so no concurrent publisher's marker can be clobbered.
	if markerAction == eventLogMarkerActionClearReplaced {
		if hook := testBeforePostRenameEventLogMarkerUpdateHook; hook != nil {
			if hErr := hook(canonRoot); hErr != nil {
				return next, publishedDigest, publishedBindings, hErr
			}
		}
		retiredPaths := make([]string, 0, len(newlyRetired))
		for _, r := range newlyRetired {
			if r.Path != "" {
				retiredPaths = append(retiredPaths, r.Path)
			}
		}
		if mErr := removeEventLogV8UnverifiedRetained(canonRoot, retiredPaths); mErr != nil {
			return next, publishedDigest, publishedBindings, mErr
		}
	}
	return next, publishedDigest, publishedBindings, nil
}
