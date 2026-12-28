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
	"strings"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	eventLogV8MaterializeBatchSize = 2048
	eventLogV8RowFrameRows         = 2048
	eventLogV8PayloadTarget        = 128 << 10
	eventLogV8PayloadTagRawData    = byte(0x52) // 'R' (non-zero anchor preserves Zstd repeat-offset matching across zero-padded ABI words)
	eventLogV8PayloadTagProtobuf   = byte(0x50) // 'P'
)

var (
	errEventLogV8RequiresResolver = errors.New("snapshots: V8 event-log segment requires a txHash resolver")

	testAfterVerifyV8MergeSourcesBeforeBuildHook func(dir string, sources []SegmentRef)
	testAfterCollectDisplacedEventLogSourcesHook func(dir string, displaced []SegmentRef)
)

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

type verifiedActiveV8Binding struct {
	ref      SegmentRef
	physPath string
	stat     os.FileInfo
	fp       verifiedSnapshotFileFingerprint
	version  uint32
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
// used for public queries.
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
	ref, _, _, err := buildEventLogCompactSegmentWithKeys(reader, dir, relPath, fromBlock, toBlock, eventLogPayloadWorkers())
	return ref, err
}

func buildEventLogV8PairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, workers, nil)
}

// encodeEventLogV8Payload encodes the stripped TransactionInfo_Log payload
// (Data + optional unknown fields; Address and Topics live in dictionaries).
// Empty Data with no unknown fields encodes to 0 bytes. Standard logs emit
// tag 'R' + raw log.Data directly so Zstd LZ77 repeat-offset matches crush
// leading zero runs across 128 KiB frames; logs with unknown fields fall back
// losslessly to tag 'P' + protobuf.
func encodeEventLogV8Payload(log *corepb.TransactionInfo_Log) ([]byte, error) {
	if log == nil {
		return nil, nil
	}
	if !eventLogPayloadProjectionKnownSchema || len(log.ProtoReflect().GetUnknown()) > 0 {
		raw, err := proto.Marshal(eventLogPayloadProjection(log))
		if err != nil {
			return nil, err
		}
		out := make([]byte, 1+len(raw))
		out[0] = eventLogV8PayloadTagProtobuf
		copy(out[1:], raw)
		return out, nil
	}
	data := log.GetData()
	if len(data) == 0 {
		return nil, nil
	}
	out := make([]byte, 1+len(data))
	out[0] = eventLogV8PayloadTagRawData
	copy(out[1:], data)
	return out, nil
}

// decodeEventLogV8Payload reconstructs TransactionInfo_Log (Data + unknown
// fields) from a V8 payload slice. Non-canonical or unknown tags fail closed.
func decodeEventLogV8Payload(raw []byte, dst *corepb.TransactionInfo_Log) error {
	return decodeEventLogV8PayloadWithArena(raw, dst, nil, 0, 0)
}

func decodeEventLogV8PayloadWithArena(raw []byte, dst *corepb.TransactionInfo_Log, dataArena *[]byte, chunkCap, maxArenaPayload int) error {
	if len(raw) == 0 {
		dst.Data = nil
		return nil
	}
	switch raw[0] {
	case eventLogV8PayloadTagRawData:
		if len(raw) == 1 {
			return errors.New("snapshots: non-canonical empty V8 raw-data payload")
		}
		payload := raw[1:]
		if dataArena != nil && chunkCap > 0 && len(payload) <= maxArenaPayload {
			if cap(*dataArena)-len(*dataArena) < len(payload) {
				*dataArena = make([]byte, 0, max(chunkCap, len(payload)))
			}
			off := len(*dataArena)
			*dataArena = append(*dataArena, payload...)
			dst.Data = (*dataArena)[off : off+len(payload) : off+len(payload)]
			return nil
		}
		dst.Data = append([]byte(nil), payload...)
		return nil
	case eventLogV8PayloadTagProtobuf:
		if err := proto.Unmarshal(raw[1:], dst); err != nil {
			return err
		}
		if len(dst.GetAddress()) != 0 || len(dst.GetTopics()) != 0 {
			return errors.New("snapshots: V8 fallback protobuf payload contains address or topics")
		}
		return nil
	default:
		return fmt.Errorf("snapshots: unsupported V8 payload tag 0x%02x", raw[0])
	}
}

// validateEventLogV8Payload validates canonical V8 payload framing without
// allocating or cloning log.Data on the common 'R'+Data path.
func validateEventLogV8Payload(raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	switch raw[0] {
	case eventLogV8PayloadTagRawData:
		if len(raw) == 1 {
			return errors.New("snapshots: non-canonical empty V8 raw-data payload")
		}
		return nil
	case eventLogV8PayloadTagProtobuf:
		var dst corepb.TransactionInfo_Log
		if err := proto.Unmarshal(raw[1:], &dst); err != nil {
			return err
		}
		if len(dst.GetAddress()) != 0 || len(dst.GetTopics()) != 0 {
			return errors.New("snapshots: V8 fallback protobuf payload contains address or topics")
		}
		return nil
	default:
		return fmt.Errorf("snapshots: unsupported V8 payload tag 0x%02x", raw[0])
	}
}

func zigzagEncodeDelta(cur, prev uint64) uint64 {
	if cur >= prev {
		return (cur - prev) << 1
	}
	return ((prev - cur) << 1) | 1
}

func zigzagDecodeDelta(encoded, prev uint64) (uint64, error) {
	delta := encoded >> 1
	if encoded&1 == 0 {
		if math.MaxUint64-prev < delta {
			return 0, errors.New("zigzag delta overflow")
		}
		return prev + delta, nil
	}
	if prev < delta {
		return 0, errors.New("zigzag delta underflow")
	}
	return prev - delta, nil
}

// encodeEventLogV8Rows encodes a V8 row frame in columnar layout without txID
// because V8 is txDict-free and resolves canonical txHash values from
// ancient/v2/bodies on read.
func encodeEventLogV8Rows(rows []eventLogV3Row) ([]byte, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	return appendEventLogV8Rows(make([]byte, 0, len(rows)*12), rows)
}

func appendEventLogV8Rows(dst []byte, rows []eventLogV3Row) ([]byte, error) {
	if len(rows) == 0 {
		return dst, nil
	}
	if cap(dst)-len(dst) < len(rows)*12 {
		grown := make([]byte, len(dst), len(dst)+len(rows)*12)
		copy(grown, dst)
		dst = grown
	}
	raw := dst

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
	rows, _, _, topicSlabBytes, err := decodeEventLogV8RowsInto(raw, count, nil, nil, nil)
	return rows, topicSlabBytes, err
}

func decodeEventLogV8RowsInto(raw []byte, count int, rowsBuf []eventLogV3Row, topicSlabBuf []uint64, topicCountsBuf []int) ([]eventLogV3Row, []uint64, []int, int, error) {
	if count == 0 {
		if len(raw) != 0 {
			return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 empty row frame has trailing bytes")
		}
		return nil, topicSlabBuf, topicCountsBuf, 0, nil
	}
	var rows []eventLogV3Row
	if cap(rowsBuf) >= count {
		rows = rowsBuf[:count]
		clear(rows)
	} else {
		rows = make([]eventLogV3Row, count)
	}
	reader := bytes.NewReader(raw)

	// Column 1: blockID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].blockID < v {
				return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 blockID overflow")
			}
			v += rows[i-1].blockID
		}
		rows[i].blockID = v
	}
	// Column 2: txIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID {
			if math.MaxUint64-rows[i-1].txIndex < v {
				return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 txIndex overflow")
			}
			v += rows[i-1].txIndex
		}
		rows[i].txIndex = v
	}
	// Column 3: logIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID && rows[i].txIndex == rows[i-1].txIndex {
			if math.MaxUint64-rows[i-1].logIndex < v {
				return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 logIndex overflow")
			}
			v += rows[i-1].logIndex
		}
		rows[i].logIndex = v
	}
	// Column 4 (V8): addressID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if i > 0 {
			var decErr error
			v, decErr = zigzagDecodeDelta(v, rows[i-1].addressID)
			if decErr != nil {
				return nil, topicSlabBuf, topicCountsBuf, 0, fmt.Errorf("V8 addressID: %w", decErr)
			}
		}
		rows[i].addressID = v
	}
	// Column 5 (V8): row 0 payloadOffset + payloadFrame deltas.
	firstPayloadOffset, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, topicSlabBuf, topicCountsBuf, 0, err
	}
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].payloadFrame < v {
				return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 payloadFrame overflow")
			}
			v += rows[i-1].payloadFrame
		}
		rows[i].payloadFrame = v
	}
	// Column 6 (V8): payloadLength + deterministic payloadOffset reconstruction.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		rows[i].payloadLength = v
		if i == 0 {
			rows[i].payloadOffset = firstPayloadOffset
		} else if rows[i].payloadFrame == rows[i-1].payloadFrame {
			nextOff, overflow := checkedAdd(rows[i-1].payloadOffset, rows[i-1].payloadLength)
			if overflow {
				return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 payloadOffset overflow")
			}
			rows[i].payloadOffset = nextOff
		} else {
			rows[i].payloadOffset = 0
		}
	}
	// Column 7 (V8): topic counts + per-position topicIDs.
	var (
		stackTopicCounts [4096]int
		topicCounts      []int
	)
	if cap(topicCountsBuf) >= count {
		topicCounts = topicCountsBuf[:count]
	} else if topicCountsBuf == nil && count <= len(stackTopicCounts) {
		topicCounts = stackTopicCounts[:count]
	} else {
		topicCountsBuf = make([]int, count)
		topicCounts = topicCountsBuf
	}
	var totalTopics uint64
	maxTopics := 0
	for i := 0; i < count; i++ {
		tc, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, topicSlabBuf, topicCountsBuf, 0, err
		}
		if tc > uint64(reader.Len()) || tc > uint64(math.MaxInt) {
			return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 topic dictionary id count exceeds row frame")
		}
		nextTotal, overflow := checkedAdd(totalTopics, tc)
		if overflow || nextTotal > uint64(reader.Len()) {
			return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 total topic ids exceed row frame")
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
		needTopics := int(totalTopics)
		if cap(topicSlabBuf) >= needTopics {
			topicSlab = topicSlabBuf[:needTopics]
		} else {
			topicSlab = make([]uint64, needTopics)
			topicSlabBuf = topicSlab
		}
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
					return nil, topicSlabBuf, topicCountsBuf, 0, err
				}
				if !havePrev {
					havePrev = true
				} else {
					var decErr error
					v, decErr = zigzagDecodeDelta(v, prevTopic)
					if decErr != nil {
						return nil, topicSlabBuf, topicCountsBuf, 0, fmt.Errorf("V8 topicID: %w", decErr)
					}
				}
				rows[i].topicIDs[pos] = v
				prevTopic = v
			}
		}
	}
	if reader.Len() != 0 {
		return nil, topicSlabBuf, topicCountsBuf, 0, errors.New("V8 row frame has trailing bytes")
	}
	return rows, topicSlabBuf, topicCountsBuf, cap(topicSlab) * 8, nil
}

type eventLogV8MatchedRow struct {
	row           eventLogV3Row
	blockNum      uint64
	blockHash     common.Hash
	address       common.Address
	topicStart    int
	topicCount    int
	topicBytesOff int
	topicBytesLen int
}

type eventLogV4TopicBlockGroup struct {
	blockIndex uint64
	start, end int
	hits       int
	slab       []byte
	count      uint32
	keySize    uint32
	cached     bool
}

type eventLogV4TopicCacheInsert struct {
	blockIndex uint64
	slab       []byte
	count      uint32
	keySize    uint32
}

// eventLogV8BatchScratch holds single-goroutine reusable scratch buffers across
// batches within one iterateEventLogV8FullScan / iterateEventLogV8ByLookup call.
// Emitted EventLog payloads always live in fresh, tightly bounded sub-chunk
// arenas (or per-row messages on public queries) so callers may safely retain
// or mutate returned EventLog values without cross-row aliasing or whole-batch
// memory pinning.
type eventLogV8BatchScratch struct {
	matched               []eventLogV8MatchedRow
	wantedIdx             map[uint64]int
	filterTopics          [][]byte
	topicLens             []int
	topicBytesScratch     []byte
	topicReqs             []eventLogV4TopicReq
	topicGroups           []eventLogV4TopicBlockGroup
	topicMissIndices      []int
	topicKeyBuf           []byte
	resolvedTopics        map[uint64][]byte
	resolvedTopicsCapHint int
	topicStoredScratch    []byte
	topicDecodedScratch   []byte
	topicSlabScratch      []byte
	topicInserts          []eventLogV4TopicCacheInsert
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
	var scratch eventLogV8BatchScratch
	if allowOmittedTxHash {
		// Streaming V8-to-V8 compaction and verification read row frames
		// strictly sequentially without revisiting old frames. Decode each
		// frame into reusable per-scan scratch buffers to bypass row-cache
		// churn, per-row cacheMu locking, and per-frame []eventLogV3Row /
		// topicSlab / zstd allocations. emitEventLogV8Batch copies all emitted
		// fields before returning, so reusing frameScratch across frames is safe.
		frameRows := s.v3.header.rowFrameRows
		var frameScratch eventLogV8RowFrameScratch
		for start := fromRow; start < toRow; {
			if err := ctx.Err(); err != nil {
				return err
			}
			frameIndex := start / frameRows
			frameFirstRow := frameIndex * frameRows
			rows, _, err := s.decodeEventLogV3RowFrameInto(frameIndex, frameRows, &frameScratch)
			if err != nil {
				return err
			}
			frameEndRow := min(frameFirstRow+uint64(len(rows)), toRow)
			for subStart := start; subStart < frameEndRow; {
				if err := ctx.Err(); err != nil {
					return err
				}
				subEnd := min(subStart+uint64(eventLogV8MaterializeBatchSize), frameEndRow)
				cont, err := s.emitEventLogV8Batch(ctx, rows[subStart-frameFirstRow:subEnd-frameFirstRow], nil, fromBlock, toBlock, filter, resolver, true, false, &scratch, fn)
				if err != nil || !cont {
					return err
				}
				subStart = subEnd
			}
			start = frameEndRow
		}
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
		cont, err := s.emitEventLogV8Batch(ctx, batchRows, nil, fromBlock, toBlock, filter, resolver, false, false, &scratch, fn)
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
	var scratch eventLogV8BatchScratch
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
		cont, err := s.emitEventLogV8Batch(ctx, batchRows, rows[start:start+len(batchRows)], fromBlock, toBlock, filter, resolver, allowOmittedTxHash, true, &scratch, fn)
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
//  1. Prefetch topic dictionary entries in parallel.
//  2. Filter by blockNum, address, and topics BEFORE requesting any txHash.
//  3. Resolve canonical txHashes for matched (blockNum, txIndex) pairs in one
//     batched call to resolver.ResolveBlockTxHashes (failing closed on nil
//     resolver or any missing hash).
//  4. Decode payloads, verify canonical payload invariants, and stream to fn.
func (s *EventLogSegment) emitEventLogV8Batch(
	ctx context.Context,
	batchRows []eventLogV3Row,
	rowIndices []uint64,
	fromBlock, toBlock uint64,
	filter EventLogFilter,
	resolver EventLogTxHashResolver,
	allowOmittedTxHash bool,
	strictLookupMatch bool,
	scratch *eventLogV8BatchScratch,
	fn func(EventLog) (bool, error),
) (bool, error) {
	if scratch == nil {
		scratch = &eventLogV8BatchScratch{}
	}
	resolvedTopics := s.prefetchEventLogV4TopicsForBatch(batchRows, scratch)
	defer func() {
		clear(scratch.matched)
		if cap(scratch.matched) > 4096 {
			scratch.matched = nil
		} else {
			scratch.matched = scratch.matched[:0]
		}
		clear(scratch.filterTopics)
		if cap(scratch.filterTopics) > 4096 {
			scratch.filterTopics = nil
		} else {
			scratch.filterTopics = scratch.filterTopics[:0]
		}
		if cap(scratch.topicLens) > 16384 {
			scratch.topicLens = nil
		} else {
			scratch.topicLens = scratch.topicLens[:0]
		}
		if cap(scratch.topicBytesScratch) > 4<<20 {
			scratch.topicBytesScratch = nil
		} else {
			scratch.topicBytesScratch = scratch.topicBytesScratch[:0]
		}
		if len(scratch.topicGroups) > 0 {
			clear(scratch.topicGroups)
			scratch.topicGroups = scratch.topicGroups[:0]
		}
		if len(scratch.wantedIdx) > 0 {
			if len(scratch.wantedIdx) > 4096 {
				scratch.wantedIdx = nil
			} else {
				clear(scratch.wantedIdx)
			}
		}
		if scratch.resolvedTopics != nil {
			if len(scratch.resolvedTopics) > 16384 || scratch.resolvedTopicsCapHint > 16384 {
				scratch.resolvedTopics = nil
				scratch.resolvedTopicsCapHint = 0
			} else if len(scratch.resolvedTopics) > 0 {
				clear(scratch.resolvedTopics)
			}
		}
	}()

	if cap(scratch.matched) < len(batchRows) {
		scratch.matched = make([]eventLogV8MatchedRow, 0, len(batchRows))
	} else {
		clear(scratch.matched)
		scratch.matched = scratch.matched[:0]
	}
	scratch.topicLens = scratch.topicLens[:0]
	scratch.topicBytesScratch = scratch.topicBytesScratch[:0]
	var (
		wantedReqs []EventLogBlockTxHashRequest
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
		clear(scratch.filterTopics)
		scratch.filterTopics = scratch.filterTopics[:0]
		topicErr := error(nil)
		for _, topicID := range row.topicIDs {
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
			scratch.filterTopics = append(scratch.filterTopics, key)
		}
		if topicErr != nil {
			preErr = topicErr
			break
		}
		if !eventLogTopicsMatch(filter.Topics, scratch.filterTopics) {
			if strictLookupMatch && !eventLogTopicsMismatchOnlyTrailingWildcards(filter.Topics, scratch.filterTopics) {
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
			if scratch.wantedIdx == nil {
				scratch.wantedIdx = make(map[uint64]int)
			}
			pos, exists := scratch.wantedIdx[blockNum]
			if !exists {
				pos = len(wantedReqs)
				scratch.wantedIdx[blockNum] = pos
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
		topicStart := len(scratch.topicLens)
		topicBytesOff := len(scratch.topicBytesScratch)
		for _, key := range scratch.filterTopics {
			scratch.topicBytesScratch = append(scratch.topicBytesScratch, key...)
			scratch.topicLens = append(scratch.topicLens, len(key))
		}
		scratch.matched = append(scratch.matched, eventLogV8MatchedRow{
			row:           row,
			blockNum:      blockNum,
			blockHash:     blockHash,
			address:       address,
			topicStart:    topicStart,
			topicCount:    len(scratch.filterTopics),
			topicBytesOff: topicBytesOff,
			topicBytesLen: len(scratch.topicBytesScratch) - topicBytesOff,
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

	if len(scratch.matched) > 0 {
		// Bound arena granularity so public callers retaining sparse EventLogs
		// never pin whole-batch payloads or message arrays, while internal
		// V8-to-V8 streaming rewrites (allowOmittedTxHash) still amortize
		// allocations across 64-row sub-chunks.
		subChunkRows := 16
		dataChunkCap := 4 << 10
		maxArenaPayload := 512
		if allowOmittedTxHash {
			subChunkRows = 64
			dataChunkCap = 64 << 10
			maxArenaPayload = 4096
		}

		for subStart := 0; subStart < len(scratch.matched); subStart += subChunkRows {
			subEnd := min(subStart+subChunkRows, len(scratch.matched))
			sub := scratch.matched[subStart:subEnd]

			subTopicCount := 0
			subTopicBytes := 0
			subDataBytes := 0
			for i := range sub {
				subTopicCount += sub[i].topicCount
				subTopicBytes += sub[i].topicBytesLen
				if pl := sub[i].row.payloadLength; pl > 1 && pl-1 <= uint64(maxArenaPayload) {
					subDataBytes += int(pl - 1)
				}
			}
			var (
				subTopicSliceArena [][]byte
				subTopicBytesArena []byte
			)
			if subTopicCount > 0 {
				subTopicSliceArena = make([][]byte, subTopicCount)
				if subTopicBytes > 0 {
					subTopicBytesArena = make([]byte, subTopicBytes)
					firstByteOff := sub[0].topicBytesOff
					copy(subTopicBytesArena, scratch.topicBytesScratch[firstByteOff:firstByteOff+subTopicBytes])
				}
				firstTopicIdx := sub[0].topicStart
				bOff := 0
				for ti := 0; ti < subTopicCount; ti++ {
					tLen := scratch.topicLens[firstTopicIdx+ti]
					if tLen == 0 {
						subTopicSliceArena[ti] = nil
					} else {
						subTopicSliceArena[ti] = subTopicBytesArena[bOff : bOff+tLen : bOff+tLen]
						bOff += tLen
					}
				}
			}

			addrArena := make([]byte, 0, len(sub)*common.AddressLength)
			var logsArena []corepb.TransactionInfo_Log
			if allowOmittedTxHash {
				logsArena = make([]corepb.TransactionInfo_Log, len(sub))
			}
			var dataArena []byte
			chunkDataCap := 0
			if (allowOmittedTxHash || len(sub) >= 4) && subDataBytes > 0 {
				chunkDataCap = min(dataChunkCap, subDataBytes)
			}
			subTopicCursor := 0

			for i, cand := range sub {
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
				var log *corepb.TransactionInfo_Log
				if allowOmittedTxHash {
					log = &logsArena[i]
				} else {
					log = new(corepb.TransactionInfo_Log)
				}
				if err := decodeEventLogV8PayloadWithArena(decoded[cand.row.payloadOffset:end], log, &dataArena, chunkDataCap, maxArenaPayload); err != nil {
					return false, err
				}
				if len(log.Topics) != 0 {
					return false, errors.New("snapshots: V8 payload unexpectedly contains topics")
				}
				rawAddr := cand.address[:]
				if cand.address[0] == 0 {
					rawAddr = rawAddr[1:]
				}
				aOff := len(addrArena)
				addrArena = append(addrArena, rawAddr...)
				log.Address = addrArena[aOff : aOff+len(rawAddr) : aOff+len(rawAddr)]
				if cand.topicCount == 0 {
					log.Topics = [][]byte{}
				} else {
					log.Topics = subTopicSliceArena[subTopicCursor : subTopicCursor+cand.topicCount : subTopicCursor+cand.topicCount]
					subTopicCursor += cand.topicCount
				}
				entry := eventLogIndexEntry{
					blockNum:  cand.blockNum,
					txIndex:   cand.row.txIndex,
					logIndex:  cand.row.logIndex,
					txHash:    txHash,
					blockHash: cand.blockHash,
					address:   cand.address,
				}
				if err := validateEventLogPayload(entry, log, "V8 event log read"); err != nil {
					return false, err
				}
				cont, err := fn(EventLog{
					BlockNum:  cand.blockNum,
					TxIndex:   cand.row.txIndex,
					LogIndex:  cand.row.logIndex,
					TxHash:    txHash,
					BlockHash: cand.blockHash,
					Address:   cand.address,
					Log:       log,
				})
				if err != nil || !cont {
					return false, err
				}
			}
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

func validateEventLogCanonicalRelPath(rel string) (string, error) {
	if rel == "" {
		return "", errors.New("snapshots: empty event-log relative path")
	}
	if strings.ContainsRune(rel, '\x00') {
		return "", fmt.Errorf("snapshots: invalid event-log relative path %q", rel)
	}
	cleaned := filepath.ToSlash(filepath.Clean(rel))
	if cleaned == "" || cleaned == "." || cleaned == ".." || filepath.IsAbs(cleaned) || strings.HasPrefix(cleaned, "/") || hasParentDir(cleaned) || cleaned != rel {
		return "", fmt.Errorf("snapshots: non-canonical event-log relative path %q", rel)
	}
	if !isCleanRelativeSlashPath(rel) && (filepath.IsAbs(rel) || filepath.Clean(rel) != rel || rel == "." || hasParentDir(rel)) {
		return "", fmt.Errorf("snapshots: non-canonical event-log relative path %q", rel)
	}
	return cleaned, nil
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
	if magic != eventLogMagicV8 {
		closeOnErr()
		return nil, unsupportedEventLogMagicError(magic, ref.Path)
	}
	return &eventLogSourceChecksumProof{
		ref:       ref,
		canonRoot: canonRoot,
		physPath:  physPath,
		file:      f,
		openStat:  openStat,
		openFP:    openFP,
		size:      size,
		version:   EventLogSegmentV8Version,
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
	f := p.file
	if f == nil {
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
	if magic != eventLogMagicV8 {
		return fmt.Errorf("snapshots: event-log source %q magic changed during consumption", p.ref.Path)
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

type eventLogMergeSourceProof struct {
	checksum *eventLogSourceChecksumProof
}

func closeEventLogMergeSourceProofs(proofs []*eventLogMergeSourceProof) {
	for _, p := range proofs {
		if p != nil && p.checksum != nil {
			p.checksum.close()
		}
	}
}

// openAuthenticatedEventLogSegment enforces strict open -> authenticate -> parse
// ordering: it opens the physical regular file once, validates path/inode
// identity and whole-file SHA-256 against ref.Checksum, and ONLY THEN parses
// the V8 segment header directly from that same open descriptor.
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
// V8 header format, and identity bindings for every main event-log source
// participating in a V8 merge/rewrite, closing each FD immediately to stay O(1)
// in file descriptors across large compaction runs.
func verifyEventLogSourcesBeforeV8Build(ctx context.Context, dir string, sources []SegmentRef) ([]*eventLogMergeSourceProof, error) {
	proofs := make([]*eventLogMergeSourceProof, 0, len(sources))
	for _, src := range sources {
		if err := ctx.Err(); err != nil {
			closeEventLogMergeSourceProofs(proofs)
			return nil, err
		}
		_, proof, err := openAuthenticatedEventLogSegment(ctx, dir, src)
		if err != nil {
			closeEventLogMergeSourceProofs(proofs)
			return nil, fmt.Errorf("snapshots: open authenticated event-log source %q before V8 merge: %w", src.Path, err)
		}
		proof.close()
		proofs = append(proofs, &eventLogMergeSourceProof{checksum: proof})
	}
	return proofs, nil
}

func verifyEventLogMergeSourcesAfterBuild(ctx context.Context, proofs []*eventLogMergeSourceProof) error {
	for _, p := range proofs {
		if err := p.checksum.verifyAfterConsume(ctx); err != nil {
			return err
		}
	}
	return nil
}
