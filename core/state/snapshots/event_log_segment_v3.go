package snapshots

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"
	"unsafe"

	"github.com/ethereum/go-ethereum/metrics"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	eventLogV3HeaderSize     = 176
	eventLogV5FrameStoredRaw = uint32(1 << 31)
	eventLogV3PayloadTarget  = eventLogV8PayloadTarget
	eventLogV3FrameDirEntry  = 32
)

var eventLogV3LookupV2Magic = [8]byte{'g', 't', 'e', 'v', 'l', 'i', '3', '\n'}

var eventLogPayloadProjectionKnownSchema = (&corepb.TransactionInfo_Log{}).ProtoReflect().Descriptor().Fields().Len() == 3

func eventLogPayloadProjection(log *corepb.TransactionInfo_Log) *corepb.TransactionInfo_Log {
	if !eventLogPayloadProjectionKnownSchema {
		out := proto.Clone(log).(*corepb.TransactionInfo_Log)
		out.Address, out.Topics = nil, nil
		return out
	}
	out := &corepb.TransactionInfo_Log{Data: log.GetData()}
	out.ProtoReflect().SetUnknown(log.ProtoReflect().GetUnknown())
	return out
}

var (
	eventLogV4ValidationRunsCounter        = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/runs", nil)
	eventLogV4ValidationRowsCounter        = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/rows", nil)
	eventLogV4ValidationBytesCounter       = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/bytes", nil)
	eventLogV4ValidationNanosCounter       = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/nanoseconds", nil)
	eventLogV4ValidationSemanticCounter    = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/semantic_nanoseconds", nil)
	eventLogV4ValidationPostingFillCounter = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/posting_fill_nanoseconds", nil)
	eventLogV4ValidationLookupCounter      = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/lookup_nanoseconds", nil)
	eventLogV4ValidationPostingReadCounter = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/posting_source_reads", nil)
	eventLogV4ValidationPostingByteCounter = metrics.NewRegisteredCounter(defaultColdSnapshotMetrics+"event_log_v4/validation/posting_source_bytes", nil)
)

type eventLogV3LookupKey struct {
	key          []byte
	firstFrame   uint64
	frameCount   uint32
	postingCount uint64
	checksum     uint32
}

type eventLogV3LookupFrame struct {
	dataOff  uint64
	dataLen  uint32
	count    uint32
	first    uint64
	checksum uint32
}

type eventLogV3Header struct {
	fromBlock, toBlock, rowCount           uint64
	rowFrameRows, payloadTarget            uint64
	blockDictOffset, blockDictLength       uint64
	txDictOffset, txDictLength             uint64
	rowDirOffset, rowDirLength             uint64
	rowDataOffset, rowDataLength           uint64
	payloadDirOffset, payloadDirLength     uint64
	payloadDataOffset, payloadDataLength   uint64
	addressIndexOffset, addressIndexLength uint64
	topicIndexOffset, topicIndexLength     uint64
}

const (
	eventLogV3RowCacheSlots     = 32
	eventLogV3PayloadCacheSlots = 32
	eventLogV3AddressCacheSlots = 32
	eventLogV3BlockCacheSlots   = 128
)

type eventLogV3RowCacheSlot struct {
	frameIndex uint64
	rows       []eventLogV3Row
	bytes      int
	used       bool
}

type eventLogV3RowInflight struct {
	done chan struct{}
	rows []eventLogV3Row
	err  error
}

type eventLogV3PayloadCacheSlot struct {
	frameIndex uint64
	data       []byte
	bytes      int
	used       bool
}

type eventLogV3PayloadInflight struct {
	done chan struct{}
	data []byte
	err  error
}

type eventLogV3AddressCacheSlot struct {
	blockIndex uint64
	slab       []byte
	count      uint32
	keySize    uint32
	bytes      int
	used       bool
}

type eventLogV3AddressInflight struct {
	done    chan struct{}
	slab    []byte
	count   uint32
	keySize uint32
	err     error
}

type eventLogV3BlockCacheSlot struct {
	blockID   uint64
	blockNum  uint64
	blockHash common.Hash
	valid     bool
}

type eventLogV3Reader struct {
	header            eventLogV3Header
	rowFrameCount     uint64
	payloadFrames     uint64
	blockCount        uint64
	addressCount      uint64
	topicCount        uint64
	cacheRowIndex     map[uint64]int
	cacheRowSlots     []eventLogV3RowCacheSlot
	cacheRowHand      int
	rowInflight       map[uint64]*eventLogV3RowInflight
	cachePayloadIndex map[uint64]int
	cachePayloadSlots []eventLogV3PayloadCacheSlot
	cachePayloadHand  int
	payloadInflight   map[uint64]*eventLogV3PayloadInflight
	cacheBlocks       [eventLogV3BlockCacheSlots]eventLogV3BlockCacheSlot
	cacheAddressIndex map[uint64]int
	cacheAddressSlots []eventLogV3AddressCacheSlot
	cacheAddressHand  int
	addressInflight   map[uint64]*eventLogV3AddressInflight
	addressLookupV5   eventLogLookupV5Header
	topicLookupV5     eventLogLookupV5Header
	topicBlockKeys    uint32
	cacheTopicIndex   map[uint64]int
	cacheTopicSlots   []eventLogV4TopicCacheSlot
	cacheTopicHand    int
}

type eventLogV4TopicCacheSlot struct {
	blockIndex uint64
	slab       []byte
	count      uint32
	keySize    uint32
	bytes      int
	used       bool
}

type eventLogV3Frame struct {
	firstRow uint64
	dataOff  uint64
	dataLen  uint32
	rowCount uint32
	checksum uint32
	rawLen   uint32
}

type eventLogV3Row struct {
	blockID, txIndex, logIndex, txID, addressID uint64
	payloadFrame, payloadOffset, payloadLength  uint64
	topicIDs                                    []uint64
}

type eventLogV3Block struct {
	number uint64
	hash   common.Hash
}

type eventLogV3ChainReader struct {
	ctx        context.Context
	chain      *rawdb.ChainDB
	identities *eventLogChainIdentityCache
}

func (r eventLogV3ChainReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if r.chain == nil {
		return false, errors.New("snapshots: nil V8 event-log chain database")
	}
	return toBlock >= fromBlock, nil
}

func (r eventLogV3ChainReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if r.chain == nil {
		return errors.New("snapshots: nil V8 event-log chain database")
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: V8 chain event-log range [%d,%d] is inverted", fromBlock, toBlock)
	}
	for blockNum := fromBlock; ; blockNum++ {
		if r.ctx != nil && (blockNum-fromBlock)&255 == 0 {
			if err := yieldForForegroundContext(r.ctx); err != nil {
				return err
			}
		}
		identity, infos, err := r.readBlock(blockNum)
		if err != nil {
			return err
		}
		logIndex := uint64(0)
		for txIndex, info := range infos {
			txHash := common.Hash{}
			if txIndex < len(identity.transactions) {
				txHash = identity.transactions[txIndex]
			} else if len(info.Id) == common.HashLength {
				copy(txHash[:], info.Id)
			}
			for _, log := range info.GetLog() {
				if log == nil {
					continue
				}
				address := eventLogAddress(log.GetAddress())
				row := EventLog{BlockNum: blockNum, TxIndex: uint64(txIndex), LogIndex: logIndex, TxHash: txHash, BlockHash: identity.blockHash, Address: address, Log: log}
				logIndex++
				if !eventLogAddressMatches(filter, address) || !eventLogTopicsMatch(filter.Topics, log.GetTopics()) {
					continue
				}
				cont, err := fn(row)
				if err != nil || !cont {
					return err
				}
			}
		}
		if blockNum == toBlock {
			return nil
		}
	}
}

func buildEventLogCompactPairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, workers, nil)
}

func buildEventLogCompactPairFromReaderWorkersWithScope(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int, ownerScope *pendingOutputScope) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersContextWithScope(context.Background(), reader, dir, fromBlock, toBlock, workers, ownerScope)
}

func buildEventLogCompactPairFromReaderWorkersContextWithScope(ctx context.Context, reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int, ownerScope *pendingOutputScope) (SegmentRef, SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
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
	eventRef, addressKeys, topicKeys, err := buildEventLogCompactSegmentWithKeysContextAndScope(ctx, reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, workers, installScope)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	if err := yieldForForegroundContext(ctx); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	indexRef, err := writeEventLogIndexV3SegmentWithScope(dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      EventLogIndexSegmentPath(fromBlock, toBlock),
	}, addressKeys, topicKeys, installScope)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	succeeded = true
	return eventRef, indexRef, nil
}

func buildEventLogCompactSegmentWithKeys(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, workers int) (SegmentRef, []string, []string, error) {
	return buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, workers, nil)
}

func buildEventLogCompactSegmentWithKeysAndScope(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, workers int, ownerScope *pendingOutputScope) (SegmentRef, []string, []string, error) {
	return buildEventLogCompactSegmentWithKeysContextAndScope(context.Background(), reader, dir, relPath, fromBlock, toBlock, workers, ownerScope)
}

func buildEventLogCompactSegmentWithKeysContextAndScope(ctx context.Context, reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, workers int, ownerScope *pendingOutputScope) (SegmentRef, []string, []string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SegmentRef{}, nil, nil, err
	}
	if reader == nil {
		return SegmentRef{}, nil, nil, errors.New("snapshots: nil event log reader")
	}
	if dir == "" {
		return SegmentRef{}, nil, nil, errors.New("snapshots: event log directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: event log range [%d,%d] is inverted", fromBlock, toBlock)
	}
	covered, err := reader.EventLogRangeCovered(fromBlock, toBlock)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	if !covered {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: event log reader does not cover [%d,%d]", fromBlock, toBlock)
	}
	if relPath == "" {
		relPath = EventLogSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: fromBlock, ToTxNum: toBlock, Path: filepath.ToSlash(relPath)}
	if err := validateSegmentRef(ref); err != nil {
		return SegmentRef{}, nil, nil, err
	}

	blocks, addressCounts, topicCounts, rowCount, err := scanEventLogV8Dictionaries(ctx, reader, fromBlock, toBlock)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	blockIDs := make(map[uint64]uint64, len(blocks))
	for i, block := range blocks {
		blockIDs[block.number] = uint64(i)
	}
	addressKeys := make([]string, 0, len(addressCounts))
	for addr := range addressCounts {
		addressKeys = append(addressKeys, string(addr[:]))
	}
	sort.Strings(addressKeys)
	addressIDByAddr := make(map[common.Address]uint64, len(addressKeys))
	for i, key := range addressKeys {
		var addr common.Address
		copy(addr[:], key)
		addressIDByAddr[addr] = uint64(i)
	}
	topicKeys := make([]string, 0, len(topicCounts))
	for tKey := range topicCounts {
		topicKeys = append(topicKeys, string(tKey[:]))
	}
	sort.Strings(topicKeys)
	topicPosIDByKey := make(map[eventLogTopicLookupKeyBytes]uint64, len(topicKeys))
	seenHashes := make(map[common.Hash]struct{}, len(topicKeys))
	topicValueKeys := make([]string, 0, len(topicKeys))
	for i, key := range topicKeys {
		var tKey eventLogTopicLookupKeyBytes
		copy(tKey[:], key)
		topicPosIDByKey[tKey] = uint64(i)
		var topicHash common.Hash
		copy(topicHash[:], tKey[8:])
		if _, ok := seenHashes[topicHash]; !ok {
			seenHashes[topicHash] = struct{}{}
			topicValueKeys = append(topicValueKeys, key[8:])
		}
	}
	sort.Strings(topicValueKeys)
	topicIDByHash := make(map[common.Hash]uint64, len(topicValueKeys))
	for i, hashKey := range topicValueKeys {
		var topicHash common.Hash
		copy(topicHash[:], hashKey)
		topicIDByHash[topicHash] = uint64(i)
	}

	leafDir := filepath.Join(dir, filepath.Dir(ref.Path))
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		return SegmentRef{}, nil, nil, err
	}
	rowData, rowName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-row")
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer func() { _ = rowData.Close(); _ = os.Remove(rowName) }()
	payloadData, payloadName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-payload")
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer func() { _ = payloadData.Close(); _ = os.Remove(payloadName) }()

	rowFrames, payloadFrames, addressPostings, topicPostings, err := writeEventLogV8Frames(ctx, reader, fromBlock, toBlock, rowCount, blocks, blockIDs, addressKeys, topicKeys, addressIDByAddr, topicIDByHash, topicPosIDByKey, addressCounts, topicCounts, rowData, payloadData, workers)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	addressLookup, err := buildEventLogLookupV5(leafDir, "event-log-v8-address", eventLogAddressLookupKeySize, addressPostings)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer addressLookup.close()
	topicLookup, err := buildEventLogLookupV5UnifiedTopics(leafDir, "event-log-v8-topic", topicValueKeys, topicPostings)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer topicLookup.close()

	blockDictLength := uint64(8 + len(blocks)*(8+common.HashLength))
	txDictLength := uint64(8) // V8 is txDict-free: 8-byte zero count
	rowDirLength := uint64(8 + len(rowFrames)*eventLogV3FrameDirEntry)
	payloadDirLength := uint64(8 + len(payloadFrames)*eventLogV3FrameDirEntry)
	rowStat, err := rowData.Stat()
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	payloadStat, err := payloadData.Stat()
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	h := eventLogV3Header{fromBlock: fromBlock, toBlock: toBlock, rowCount: rowCount, rowFrameRows: eventLogV8RowFrameRows, payloadTarget: eventLogV8PayloadTarget}
	h.blockDictOffset, h.blockDictLength = eventLogV3HeaderSize, blockDictLength
	h.txDictOffset, h.txDictLength = h.blockDictOffset+h.blockDictLength, txDictLength
	h.rowDirOffset, h.rowDirLength = h.txDictOffset+h.txDictLength, rowDirLength
	h.rowDataOffset, h.rowDataLength = h.rowDirOffset+h.rowDirLength, uint64(rowStat.Size())
	h.payloadDirOffset, h.payloadDirLength = h.rowDataOffset+h.rowDataLength, payloadDirLength
	h.payloadDataOffset, h.payloadDataLength = h.payloadDirOffset+h.payloadDirLength, uint64(payloadStat.Size())
	h.addressIndexOffset, h.addressIndexLength = h.payloadDataOffset+h.payloadDataLength, addressLookup.length()
	h.topicIndexOffset, h.topicIndexLength = h.addressIndexOffset+h.addressIndexLength, topicLookup.length()

	finalTmp, finalName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, filepath.Base(ref.Path))
	if err != nil {
		return SegmentRef{}, nil, nil, err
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
	if err := writeEventLogV8File(finalTmp, h, blocks, rowFrames, rowData, payloadFrames, payloadData, addressLookup, topicLookup); err != nil {
		return SegmentRef{}, nil, nil, err
	}
	size, checksum, err := closeAndHashStateDomainChangeBinaryTemp(finalTmp, finalName)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	finalTmp = nil
	finalRel := filepath.ToSlash(contentAddressedSnapshotPath(ref.Path, checksum))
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
	ref.Path, ref.Size, ref.Checksum = finalRel, size, checksum
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	if hook := testBeforeStandaloneEventLogCheckHook; hook != nil {
		if hookErr := hook(dir, ref.Path); hookErr != nil {
			return SegmentRef{}, nil, nil, hookErr
		}
	}
	if err := CheckEventLogSegment(dir, ref); err != nil {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: verify newly written V8 event log: %w", err)
	}
	validated = true
	return ref, addressKeys, topicKeys, nil
}

var testBeforeStandaloneEventLogCheckHook func(dir, relPath string) error

type eventLogTopicLookupKeyBytes [eventLogTopicLookupKeySize]byte

func makeEventLogTopicLookupKeyBytes(position uint64, topic common.Hash) eventLogTopicLookupKeyBytes {
	var key eventLogTopicLookupKeyBytes
	binary.BigEndian.PutUint64(key[0:8], position)
	copy(key[8:], topic[:])
	return key
}

func scanEventLogV8Dictionaries(ctx context.Context, reader rawdb.EventLogReader, fromBlock, toBlock uint64) ([]eventLogV3Block, map[common.Address]uint64, map[eventLogTopicLookupKeyBytes]uint64, uint64, error) {
	var blocks []eventLogV3Block
	addresses := make(map[common.Address]uint64)
	topics := make(map[eventLogTopicLookupKeyBytes]uint64)
	var count uint64
	var prev EventLog
	havePrev := false
	blockSeen := make(map[uint64]common.Hash)
	err := iterateEventLogBuildSource(reader, fromBlock, toBlock, true, func(row EventLog) (bool, error) {
		if count&2047 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return false, err
			}
		}
		if err := validateEventLogV3SourceRow(row, fromBlock, toBlock); err != nil {
			return false, err
		}
		if havePrev && compareEventLogEntries(eventLogIndexEntry{blockNum: prev.BlockNum, txIndex: prev.TxIndex, logIndex: prev.LogIndex}, eventLogIndexEntry{blockNum: row.BlockNum, txIndex: row.TxIndex, logIndex: row.LogIndex}) >= 0 {
			return false, fmt.Errorf("snapshots: V8 source rows are not strictly ordered at block=%d tx=%d log=%d", row.BlockNum, row.TxIndex, row.LogIndex)
		}
		if row.BlockHash == (common.Hash{}) {
			return false, fmt.Errorf("snapshots: V8 source block %d has zero block hash", row.BlockNum)
		}
		if hash, ok := blockSeen[row.BlockNum]; ok {
			if hash != row.BlockHash {
				return false, fmt.Errorf("snapshots: V8 source block %d has inconsistent hashes", row.BlockNum)
			}
		} else {
			blockSeen[row.BlockNum] = row.BlockHash
			blocks = append(blocks, eventLogV3Block{number: row.BlockNum, hash: row.BlockHash})
		}
		addresses[row.Address]++
		for position, rawTopic := range row.Log.GetTopics() {
			var topic common.Hash
			copy(topic[:], rawTopic)
			topics[makeEventLogTopicLookupKeyBytes(uint64(position), topic)]++
		}
		prev, havePrev = row, true
		count++
		return true, nil
	})
	return blocks, addresses, topics, count, err
}

func validateEventLogV3SourceRow(row EventLog, fromBlock, toBlock uint64) error {
	if row.BlockNum < fromBlock || row.BlockNum > toBlock {
		return fmt.Errorf("snapshots: V8 source row block %d outside [%d,%d]", row.BlockNum, fromBlock, toBlock)
	}
	if row.Log == nil {
		return fmt.Errorf("snapshots: V8 source row block=%d tx=%d log=%d has nil protobuf", row.BlockNum, row.TxIndex, row.LogIndex)
	}
	if eventLogAddress(row.Log.GetAddress()) != row.Address {
		return fmt.Errorf("snapshots: V8 source row block=%d tx=%d log=%d address mismatch", row.BlockNum, row.TxIndex, row.LogIndex)
	}
	for _, topic := range row.Log.GetTopics() {
		if len(topic) != common.HashLength {
			return fmt.Errorf("snapshots: V8 source row block=%d tx=%d log=%d topic length %d", row.BlockNum, row.TxIndex, row.LogIndex, len(topic))
		}
	}
	return nil
}

type eventLogV3PayloadWriter struct {
	ctx         context.Context
	file        *os.File
	buf         []byte
	target      int
	betterZstd  bool
	frames      []eventLogV3Frame
	rows        uint32
	workers     int
	pipeline    *cdcCompressionPipeline
	pending     []eventLogPayloadPending
	encode      cdcEncodeFunc
	compScratch []byte
}

func (w *eventLogV3PayloadWriter) add(firstRow uint64, raw []byte) (frame, offset uint64, err error) {
	if uint64(len(raw)) > math.MaxUint32 {
		return 0, 0, fmt.Errorf("snapshots: V8 payload length %d exceeds uint32 frame limit", len(raw))
	}
	target := w.target
	if target <= 0 {
		target = eventLogV8PayloadTarget
	}
	if w.rows > 0 && len(w.buf)+len(raw) > target {
		if err := w.flush(firstRow - uint64(w.rows)); err != nil {
			return 0, 0, err
		}
	}
	frame, offset = uint64(len(w.frames)), uint64(len(w.buf))
	w.buf = append(w.buf, raw...)
	w.rows++
	return frame, offset, nil
}

// addEventLogV8 encodes log's V8 payload directly into w.buf without allocating
// a transient per-log byte slice on the common 'R'+Data path, while preserving
// the lossless 'P'+protobuf fallback when unknown fields are present.
func (w *eventLogV3PayloadWriter) addEventLogV8(firstRow uint64, log *corepb.TransactionInfo_Log) (frame, offset, payloadLen uint64, err error) {
	if log == nil {
		frame, offset, err = w.add(firstRow, nil)
		return frame, offset, 0, err
	}
	if !eventLogPayloadProjectionKnownSchema || len(log.ProtoReflect().GetUnknown()) > 0 {
		raw, err := encodeEventLogV8Payload(log)
		if err != nil {
			return 0, 0, 0, err
		}
		frame, offset, err = w.add(firstRow, raw)
		return frame, offset, uint64(len(raw)), err
	}
	data := log.GetData()
	if len(data) == 0 {
		frame, offset, err = w.add(firstRow, nil)
		return frame, offset, 0, err
	}
	n := uint64(1) + uint64(len(data))
	if n > math.MaxUint32 {
		return 0, 0, 0, fmt.Errorf("snapshots: V8 payload length %d exceeds uint32 frame limit", n)
	}
	target := w.target
	if target <= 0 {
		target = eventLogV8PayloadTarget
	}
	if w.rows > 0 && uint64(len(w.buf))+n > uint64(target) {
		if err := w.flush(firstRow - uint64(w.rows)); err != nil {
			return 0, 0, 0, err
		}
	}
	frame, offset = uint64(len(w.frames)), uint64(len(w.buf))
	w.buf = append(w.buf, eventLogV8PayloadTagRawData)
	w.buf = append(w.buf, data...)
	w.rows++
	return frame, offset, n, nil
}

func (w *eventLogV3PayloadWriter) flush(firstRow uint64) error {
	if w.rows == 0 {
		return nil
	}
	return w.flushCompressed(firstRow)
}

func (w *eventLogV3PayloadWriter) flushSerial(firstRow uint64) error {
	var enc interface {
		EncodeAll([]byte, []byte) []byte
	}
	var err error
	if w.betterZstd {
		enc, _, err = cbBetterCodec()
	} else {
		enc, _, err = cbCodec()
	}
	if err != nil {
		return err
	}
	compressed := enc.EncodeAll(w.buf, w.compScratch[:0])
	w.compScratch = compressed
	if uint64(len(w.buf)) > math.MaxUint32 || uint64(len(compressed)) > math.MaxUint32 {
		return errors.New("snapshots: V8 payload frame exceeds uint32 length limit")
	}
	off, err := w.file.Seek(0, io.SeekCurrent)
	if err != nil {
		return err
	}
	if _, err := w.file.Write(compressed); err != nil {
		return err
	}
	w.frames = append(w.frames, eventLogV3Frame{firstRow: firstRow, dataOff: uint64(off), dataLen: uint32(len(compressed)), rowCount: w.rows, checksum: crc32.ChecksumIEEE(w.buf), rawLen: uint32(len(w.buf))})
	w.buf = w.buf[:0]
	maxRetained := max(w.target, eventLogV8PayloadTarget) * 4
	if cap(w.compScratch) > maxRetained {
		w.compScratch = nil
	}
	w.rows = 0
	return nil
}

func writeEventLogV8Frames(
	ctx context.Context,
	reader rawdb.EventLogReader,
	fromBlock, toBlock, wantRows uint64,
	blocks []eventLogV3Block,
	blockIDs map[uint64]uint64,
	addressKeys, topicKeys []string,
	addressIDByAddr map[common.Address]uint64,
	topicIDByHash map[common.Hash]uint64,
	topicPosIDByKey map[eventLogTopicLookupKeyBytes]uint64,
	addressCounts map[common.Address]uint64,
	topicCounts map[eventLogTopicLookupKeyBytes]uint64,
	rowData, payloadData *os.File,
	workers int,
) ([]eventLogV3Frame, []eventLogV3Frame, map[string][]uint64, map[string][]uint64, error) {
	var rowFrames []eventLogV3Frame
	rowBuf := make([]eventLogV3Row, 0, eventLogV8RowFrameRows)
	var topicArena []uint64
	var rowRawScratch, rowCompScratch []byte
	payload := newEventLogV3PayloadWriterWithContextOptions(ctx, payloadData, workers, eventLogV8PayloadTarget, true)
	defer payload.close()
	addressPostingsSlice := make([][]uint64, len(addressKeys))
	topicPostingsSlice := make([][]uint64, len(topicKeys))
	var rowIndex uint64
	flushRows := func() error {
		if len(rowBuf) == 0 {
			return nil
		}
		raw, err := appendEventLogV8Rows(rowRawScratch[:0], rowBuf)
		if err != nil {
			return err
		}
		rowRawScratch = raw
		if uint64(len(raw)) >= uint64(eventLogV5FrameStoredRaw) {
			return errors.New("snapshots: V8 row frame exceeds uint32 length limit")
		}
		enc, _, err := cbBetterCodec()
		if err != nil {
			return err
		}
		stored := raw
		storedLen := uint32(len(raw)) | eventLogV5FrameStoredRaw
		compressed := enc.EncodeAll(raw, rowCompScratch[:0])
		rowCompScratch = compressed
		if len(compressed) < len(raw) && uint64(len(compressed)) < uint64(eventLogV5FrameStoredRaw) {
			stored = compressed
			storedLen = uint32(len(compressed))
		}
		off, err := rowData.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if _, err := rowData.Write(stored); err != nil {
			return err
		}
		rowFrames = append(rowFrames, eventLogV3Frame{firstRow: rowIndex - uint64(len(rowBuf)), dataOff: uint64(off), dataLen: storedLen, rowCount: uint32(len(rowBuf)), checksum: crc32.ChecksumIEEE(raw), rawLen: uint32(len(raw))})
		const maxRetainedRowScratch = 2 << 20
		if cap(rowRawScratch) > maxRetainedRowScratch {
			rowRawScratch = nil
		}
		if cap(rowCompScratch) > maxRetainedRowScratch {
			rowCompScratch = nil
		}
		rowBuf = rowBuf[:0]
		topicArena = topicArena[:0]
		return nil
	}
	err := iterateEventLogBuildSource(reader, fromBlock, toBlock, true, func(row EventLog) (bool, error) {
		if err := validateEventLogV3SourceRow(row, fromBlock, toBlock); err != nil {
			return false, err
		}
		blockID, ok := blockIDs[row.BlockNum]
		if !ok {
			return false, fmt.Errorf("snapshots: missing V8 block dictionary entry %d", row.BlockNum)
		}
		if blockID >= uint64(len(blocks)) || blocks[blockID].hash != row.BlockHash {
			return false, fmt.Errorf("snapshots: V8 block dictionary changed at row %d (block=%d)", rowIndex, row.BlockNum)
		}
		addressID, ok := addressIDByAddr[row.Address]
		if !ok {
			return false, fmt.Errorf("snapshots: missing V8 address dictionary entry %x", row.Address)
		}
		frame, offset, payloadLen, err := payload.addEventLogV8(rowIndex, row.Log)
		if err != nil {
			return false, err
		}
		rowTopics := row.Log.GetTopics()
		if len(rowTopics) > 0 && topicArena == nil {
			arenaRows := min(wantRows, uint64(eventLogV8RowFrameRows))
			topicArena = make([]uint64, 0, int(arenaRows)*min(len(rowTopics), 8))
		}
		topicStart := len(topicArena)
		addressRows := addressPostingsSlice[addressID]
		if addressRows == nil {
			count := addressCounts[row.Address]
			if count > math.MaxInt {
				return false, errors.New("snapshots: V8 address posting count exceeds platform limits")
			}
			addressRows = make([]uint64, 0, int(count))
		}
		addressPostingsSlice[addressID] = append(addressRows, rowIndex)
		for position, rawTopic := range rowTopics {
			var topic common.Hash
			copy(topic[:], rawTopic)
			topicID, ok := topicIDByHash[topic]
			if !ok {
				return false, fmt.Errorf("snapshots: missing V8 topic dictionary entry position=%d topic=%x", position, topic)
			}
			tKey := makeEventLogTopicLookupKeyBytes(uint64(position), topic)
			topicPosID, ok := topicPosIDByKey[tKey]
			if !ok {
				return false, fmt.Errorf("snapshots: missing V8 topic lookup dictionary entry position=%d topic=%x", position, topic)
			}
			topicArena = append(topicArena, topicID)
			topicRows := topicPostingsSlice[topicPosID]
			if topicRows == nil {
				count := topicCounts[tKey]
				if count > math.MaxInt {
					return false, errors.New("snapshots: V8 topic posting count exceeds platform limits")
				}
				topicRows = make([]uint64, 0, int(count))
			}
			topicPostingsSlice[topicPosID] = append(topicRows, rowIndex)
		}
		rowBuf = append(rowBuf, eventLogV3Row{blockID: blockID, txIndex: row.TxIndex, logIndex: row.LogIndex, addressID: addressID, payloadFrame: frame, payloadOffset: offset, payloadLength: payloadLen, topicIDs: topicArena[topicStart:len(topicArena)]})
		rowIndex++
		if uint64(len(rowBuf)) == eventLogV8RowFrameRows {
			if err := flushRows(); err != nil {
				return false, err
			}
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if foregroundShouldYield(ctx) {
					// Drain in-flight Zstd compression workers before yielding so
					// background payload encoders stay 100% idle during tip blocks.
					if err := payload.drain(); err != nil {
						return false, err
					}
					if err := yieldForForegroundContext(ctx); err != nil {
						return false, err
					}
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if rowIndex != wantRows {
		return nil, nil, nil, nil, fmt.Errorf("snapshots: V8 source changed between passes: got %d rows, want %d", rowIndex, wantRows)
	}
	if err := flushRows(); err != nil {
		return nil, nil, nil, nil, err
	}
	if err := payload.flush(rowIndex - uint64(payload.rows)); err != nil {
		return nil, nil, nil, nil, err
	}
	if err := payload.drain(); err != nil {
		return nil, nil, nil, nil, err
	}
	addressPostings := make(map[string][]uint64, len(addressKeys))
	for i, key := range addressKeys {
		if rows := addressPostingsSlice[i]; len(rows) > 0 {
			addressPostings[key] = rows
		}
	}
	topicPostings := make(map[string][]uint64, len(topicKeys))
	for i, key := range topicKeys {
		if rows := topicPostingsSlice[i]; len(rows) > 0 {
			topicPostings[key] = rows
		}
	}
	return rowFrames, payload.frames, addressPostings, topicPostings, nil
}

func commonPrefixLength(a, b []byte) int {
	limit := min(len(a), len(b))
	for i := 0; i < limit; i++ {
		if a[i] != b[i] {
			return i
		}
	}
	return limit
}

func writeEventLogV8File(dst *os.File, h eventLogV3Header, blocks []eventLogV3Block, rowFrames []eventLogV3Frame, rowData *os.File, payloadFrames []eventLogV3Frame, payloadData *os.File, address, topic *eventLogLookupV5Build) error {
	if err := writeEventLogV8Header(dst, h); err != nil {
		return err
	}
	if err := binary.Write(dst, binary.BigEndian, uint64(len(blocks))); err != nil {
		return err
	}
	for _, block := range blocks {
		if err := binary.Write(dst, binary.BigEndian, block.number); err != nil {
			return err
		}
		if _, err := dst.Write(block.hash[:]); err != nil {
			return err
		}
	}
	if err := binary.Write(dst, binary.BigEndian, uint64(0)); err != nil {
		return err
	}
	if err := writeEventLogV3FrameDir(dst, rowFrames, h.rowDataOffset); err != nil {
		return err
	}
	if err := copyEventLogV3Temp(dst, rowData); err != nil {
		return err
	}
	if err := writeEventLogV3FrameDir(dst, payloadFrames, h.payloadDataOffset); err != nil {
		return err
	}
	if err := copyEventLogV3Temp(dst, payloadData); err != nil {
		return err
	}
	if err := writeEventLogLookupV5(dst, h.addressIndexOffset, address); err != nil {
		return err
	}
	return writeEventLogLookupV5(dst, h.topicIndexOffset, topic)
}

func copyEventLogV3Temp(dst *os.File, src *os.File) error {
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := io.Copy(dst, src)
	return err
}

func writeEventLogV3FrameDir(w io.Writer, frames []eventLogV3Frame, dataBase uint64) error {
	if err := binary.Write(w, binary.BigEndian, uint64(len(frames))); err != nil {
		return err
	}
	var raw [eventLogV3FrameDirEntry]byte
	for _, frame := range frames {
		binary.BigEndian.PutUint64(raw[0:8], frame.firstRow)
		binary.BigEndian.PutUint64(raw[8:16], dataBase+frame.dataOff)
		binary.BigEndian.PutUint32(raw[16:20], frame.dataLen)
		binary.BigEndian.PutUint32(raw[20:24], frame.rowCount)
		binary.BigEndian.PutUint32(raw[24:28], frame.checksum)
		binary.BigEndian.PutUint32(raw[28:32], frame.rawLen)
		if _, err := w.Write(raw[:]); err != nil {
			return err
		}
	}
	return nil
}

func writeEventLogV8Header(w io.Writer, h eventLogV3Header) error {
	var raw [eventLogV3HeaderSize]byte
	copy(raw[:8], eventLogMagicV8[:])
	values := []uint64{h.fromBlock, h.toBlock, h.rowCount, h.rowFrameRows, h.payloadTarget, h.blockDictOffset, h.blockDictLength, h.txDictOffset, h.txDictLength, h.rowDirOffset, h.rowDirLength, h.rowDataOffset, h.rowDataLength, h.payloadDirOffset, h.payloadDirLength, h.payloadDataOffset, h.payloadDataLength, h.addressIndexOffset, h.addressIndexLength, h.topicIndexOffset, h.topicIndexLength}
	for i, value := range values {
		binary.BigEndian.PutUint64(raw[8+i*8:16+i*8], value)
	}
	_, err := w.Write(raw[:])
	return err
}

func readEventLogV3HeaderRest(r io.Reader) (eventLogV3Header, error) {
	var raw [eventLogV3HeaderSize - 8]byte
	if _, err := io.ReadFull(r, raw[:]); err != nil {
		return eventLogV3Header{}, err
	}
	values := make([]uint64, 21)
	for i := range values {
		values[i] = binary.BigEndian.Uint64(raw[i*8 : i*8+8])
	}
	return eventLogV3Header{fromBlock: values[0], toBlock: values[1], rowCount: values[2], rowFrameRows: values[3], payloadTarget: values[4], blockDictOffset: values[5], blockDictLength: values[6], txDictOffset: values[7], txDictLength: values[8], rowDirOffset: values[9], rowDirLength: values[10], rowDataOffset: values[11], rowDataLength: values[12], payloadDirOffset: values[13], payloadDirLength: values[14], payloadDataOffset: values[15], payloadDataLength: values[16], addressIndexOffset: values[17], addressIndexLength: values[18], topicIndexOffset: values[19], topicIndexLength: values[20]}, nil
}

func validateEventLogV3Header(ref SegmentRef, h eventLogV3Header, fileSize uint64) error {
	if h.fromBlock != ref.FromTxNum || h.toBlock != ref.ToTxNum {
		return fmt.Errorf("snapshots: V8 event log %q range [%d,%d], want [%d,%d]", ref.Path, h.fromBlock, h.toBlock, ref.FromTxNum, ref.ToTxNum)
	}
	if h.toBlock < h.fromBlock || h.rowFrameRows != eventLogV8RowFrameRows || h.payloadTarget != eventLogV8PayloadTarget {
		return fmt.Errorf("snapshots: V8 event log %q has unsupported framing", ref.Path)
	}
	if h.txDictLength != 8 {
		return fmt.Errorf("snapshots: V8 event log %q txDictLength %d, want 8", ref.Path, h.txDictLength)
	}
	sections := [][2]uint64{{h.blockDictOffset, h.blockDictLength}, {h.txDictOffset, h.txDictLength}, {h.rowDirOffset, h.rowDirLength}, {h.rowDataOffset, h.rowDataLength}, {h.payloadDirOffset, h.payloadDirLength}, {h.payloadDataOffset, h.payloadDataLength}, {h.addressIndexOffset, h.addressIndexLength}, {h.topicIndexOffset, h.topicIndexLength}}
	next := uint64(eventLogV3HeaderSize)
	for i, section := range sections {
		if section[0] != next {
			return fmt.Errorf("snapshots: V8 event log %q section %d offset %d, want %d", ref.Path, i, section[0], next)
		}
		end, overflow := checkedAdd(section[0], section[1])
		if overflow || end > fileSize {
			return fmt.Errorf("snapshots: V8 event log %q section %d outside file", ref.Path, i)
		}
		next = end
	}
	if next != fileSize {
		return fmt.Errorf("snapshots: V8 event log %q ends at %d, file size %d", ref.Path, next, fileSize)
	}
	return nil
}

func openEventLogV3Reader(file io.ReaderAt, h eventLogV3Header, size uint64) (*eventLogV3Reader, error) {
	blockCount, err := readEventLogUint64At(file, h.blockDictOffset)
	if err != nil {
		return nil, err
	}
	blockBytes, overflow := checkedMul(blockCount, 8+common.HashLength)
	blockLength, addOverflow := checkedAdd(8, blockBytes)
	if overflow || addOverflow || h.blockDictLength != blockLength {
		return nil, errors.New("snapshots: invalid V8 block dictionary length")
	}
	txCount, err := readEventLogUint64At(file, h.txDictOffset)
	if err != nil {
		return nil, err
	}
	if h.txDictLength != 8 || txCount != 0 {
		return nil, fmt.Errorf("snapshots: V8 event log requires empty transaction dictionary (len=%d count=%d)", h.txDictLength, txCount)
	}
	rowFrames, err := readEventLogUint64At(file, h.rowDirOffset)
	if err != nil {
		return nil, err
	}
	rowDirBytes, overflow := checkedMul(rowFrames, eventLogV3FrameDirEntry)
	rowDirLength, addOverflow := checkedAdd(8, rowDirBytes)
	if overflow || addOverflow || h.rowDirLength != rowDirLength {
		return nil, errors.New("snapshots: invalid V8 row directory length")
	}
	if rowFrames != ceilDiv(h.rowCount, h.rowFrameRows) {
		return nil, errors.New("snapshots: invalid V8 row frame count")
	}
	payloadFrames, err := readEventLogUint64At(file, h.payloadDirOffset)
	if err != nil {
		return nil, err
	}
	payloadDirBytes, overflow := checkedMul(payloadFrames, eventLogV3FrameDirEntry)
	payloadDirLength, addOverflow := checkedAdd(8, payloadDirBytes)
	if overflow || addOverflow || h.payloadDirLength != payloadDirLength {
		return nil, errors.New("snapshots: invalid V8 payload directory length")
	}
	if (h.rowCount == 0 && payloadFrames != 0) || (h.rowCount != 0 && payloadFrames == 0) {
		return nil, errors.New("snapshots: invalid V8 payload frame count")
	}
	addrFormat, err := detectEventLogCompactLookupFormat(file, h.addressIndexOffset, h.addressIndexLength, size)
	if err != nil {
		return nil, err
	}
	if addrFormat != eventLogLookupV5Format {
		return nil, fmt.Errorf("snapshots: V8 event-log address lookup format %d, want %d", addrFormat, eventLogLookupV5Format)
	}
	topFormat, err := detectEventLogCompactLookupFormat(file, h.topicIndexOffset, h.topicIndexLength, size)
	if err != nil {
		return nil, err
	}
	if topFormat != eventLogLookupV5Format {
		return nil, fmt.Errorf("snapshots: V8 event-log topic lookup format %d, want %d", topFormat, eventLogLookupV5Format)
	}
	addrHdr, err := readEventLogLookupV5Header(file, h.addressIndexOffset, h.addressIndexLength, size, eventLogAddressLookupKeySize, false)
	if err != nil {
		return nil, err
	}
	topHdr, err := readEventLogLookupV5Header(file, h.topicIndexOffset, h.topicIndexLength, size, 32, true)
	if err != nil {
		return nil, err
	}
	return &eventLogV3Reader{
		header:          h,
		rowFrameCount:   rowFrames,
		payloadFrames:   payloadFrames,
		blockCount:      blockCount,
		addressCount:    addrHdr.keyCount,
		addressLookupV5: addrHdr,
		topicCount:      topHdr.keyCount,
		topicLookupV5:   topHdr,
		topicBlockKeys:  topHdr.blockKeys,
		cacheTopicIndex: make(map[uint64]int),
	}, nil
}

func readEventLogV3FrameAt(file io.ReaderAt, dirOffset, index, count uint64) (eventLogV3Frame, error) {
	if index >= count {
		return eventLogV3Frame{}, fmt.Errorf("snapshots: V8 frame %d outside count %d", index, count)
	}
	var raw [eventLogV3FrameDirEntry]byte
	if _, err := file.ReadAt(raw[:], int64(dirOffset+8+index*eventLogV3FrameDirEntry)); err != nil {
		return eventLogV3Frame{}, err
	}
	return eventLogV3Frame{firstRow: binary.BigEndian.Uint64(raw[0:8]), dataOff: binary.BigEndian.Uint64(raw[8:16]), dataLen: binary.BigEndian.Uint32(raw[16:20]), rowCount: binary.BigEndian.Uint32(raw[20:24]), checksum: binary.BigEndian.Uint32(raw[24:28]), rawLen: binary.BigEndian.Uint32(raw[28:32])}, nil
}

func (s *EventLogSegment) insertEventLogV3RowSlotLocked(frameIndex uint64, rows []eventLogV3Row, slotBytes int) {
	if s.v3.cacheRowIndex == nil {
		s.v3.cacheRowIndex = make(map[uint64]int, eventLogV3RowCacheSlots)
	}
	if slotIdx, exists := s.v3.cacheRowIndex[frameIndex]; exists {
		s.v3.cacheRowSlots[slotIdx].used = true
		return
	}
	if len(s.v3.cacheRowSlots) < eventLogV3RowCacheSlots {
		slotIdx := len(s.v3.cacheRowSlots)
		s.v3.cacheRowSlots = append(s.v3.cacheRowSlots, eventLogV3RowCacheSlot{
			frameIndex: frameIndex,
			rows:       rows,
			bytes:      slotBytes,
			used:       true,
		})
		s.v3.cacheRowIndex[frameIndex] = slotIdx
		s.cachedBytes.Add(int64(slotBytes))
		return
	}
	for {
		slot := &s.v3.cacheRowSlots[s.v3.cacheRowHand]
		if !slot.used {
			prevBytes := slot.bytes
			delete(s.v3.cacheRowIndex, slot.frameIndex)
			*slot = eventLogV3RowCacheSlot{
				frameIndex: frameIndex,
				rows:       rows,
				bytes:      slotBytes,
				used:       true,
			}
			s.v3.cacheRowIndex[frameIndex] = s.v3.cacheRowHand
			s.v3.cacheRowHand = (s.v3.cacheRowHand + 1) % eventLogV3RowCacheSlots
			s.cachedBytes.Add(int64(slotBytes - prevBytes))
			return
		}
		slot.used = false
		s.v3.cacheRowHand = (s.v3.cacheRowHand + 1) % eventLogV3RowCacheSlots
	}
}

const eventLogV8RowScratchMaxBytes = 4 << 20

type eventLogV8RowFrameScratch struct {
	stored      []byte
	raw         []byte
	rows        []eventLogV3Row
	topicSlab   []uint64
	topicCounts []int
}

func (s *EventLogSegment) decodeEventLogV3RowFrameOffLock(frameIndex, frameRows uint64) ([]eventLogV3Row, int, error) {
	return s.decodeEventLogV3RowFrameInto(frameIndex, frameRows, nil)
}

func (s *EventLogSegment) decodeEventLogV3RowFrameInto(frameIndex, frameRows uint64, scratch *eventLogV8RowFrameScratch) ([]eventLogV3Row, int, error) {
	frame, err := readEventLogV3FrameAt(s.file, s.v3.header.rowDirOffset, frameIndex, s.v3.rowFrameCount)
	if err != nil {
		return nil, 0, err
	}
	expectedRows := uint32(frameRows)
	if remaining := s.header.rowCount - frameIndex*frameRows; remaining < uint64(expectedRows) {
		expectedRows = uint32(remaining)
	}
	if frame.firstRow != frameIndex*frameRows || frame.rowCount != expectedRows || frame.dataOff < s.v3.header.rowDataOffset {
		return nil, 0, fmt.Errorf("snapshots: V8 row frame %d metadata mismatch", frameIndex)
	}
	storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
	isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
	if isRaw && storedLen != frame.rawLen {
		return nil, 0, fmt.Errorf("snapshots: V8 raw row frame %d length mismatch", frameIndex)
	}
	var storedDst []byte
	if scratch != nil {
		storedDst = scratch.stored
	}
	stored, err := readEventLogPayloadInto(s.file, frame.dataOff, uint64(storedLen), s.v3.header.rowDataOffset+s.v3.header.rowDataLength, storedDst)
	if err != nil {
		return nil, 0, err
	}
	if scratch != nil {
		if cap(stored) <= eventLogV8RowScratchMaxBytes {
			scratch.stored = stored[:0]
		} else {
			scratch.stored = nil
		}
	}
	raw := stored
	if !isRaw {
		_, dec, err := cbCodec()
		if err != nil {
			return nil, 0, err
		}
		rawLen := int(frame.rawLen)
		if uint64(rawLen) != uint64(frame.rawLen) || rawLen < 0 {
			return nil, 0, fmt.Errorf("snapshots: V8 row frame %d raw length overflows int", frameIndex)
		}
		var rawDst []byte
		if scratch != nil {
			if cap(scratch.raw) > eventLogV8RowScratchMaxBytes {
				scratch.raw = nil
			}
			if rawLen > 0 {
				if cap(scratch.raw) < rawLen {
					if rawLen <= eventLogV8RowScratchMaxBytes {
						scratch.raw = make([]byte, 0, rawLen)
						rawDst = scratch.raw[:0:rawLen]
					} else {
						rawDst = make([]byte, 0, rawLen)
					}
				} else {
					// Preserve scratch.raw's full owning capacity while capping DecodeAll's target.
					rawDst = scratch.raw[:0:rawLen]
				}
			}
		} else if rawLen > 0 {
			rawDst = make([]byte, 0, rawLen)
		}
		raw, err = dec.DecodeAll(stored, rawDst)
		if err != nil {
			return nil, 0, err
		}
		if scratch != nil && cap(raw) > eventLogV8RowScratchMaxBytes {
			scratch.raw = nil
		}
	}
	if uint32(len(raw)) != frame.rawLen {
		return nil, 0, fmt.Errorf("snapshots: V8 row frame %d decoded length mismatch", frameIndex)
	}
	if crc32.ChecksumIEEE(raw) != frame.checksum {
		return nil, 0, fmt.Errorf("snapshots: V8 row frame %d checksum mismatch", frameIndex)
	}
	var (
		rowsBuf        []eventLogV3Row
		topicSlabBuf   []uint64
		topicCountsBuf []int
	)
	if scratch != nil {
		if cap(scratch.rows)*int(unsafe.Sizeof(eventLogV3Row{})) > eventLogV8RowScratchMaxBytes ||
			cap(scratch.topicSlab)*int(unsafe.Sizeof(uint64(0))) > eventLogV8RowScratchMaxBytes {
			scratch.rows = nil
			scratch.topicSlab = nil
		}
		if cap(scratch.topicCounts)*int(unsafe.Sizeof(int(0))) > eventLogV8RowScratchMaxBytes {
			scratch.topicCounts = nil
		}
		rowsBuf = scratch.rows
		topicSlabBuf = scratch.topicSlab
		topicCountsBuf = scratch.topicCounts
	}
	rows, topicSlab, topicCounts, topicSlabBytes, err := decodeEventLogV8RowsInto(raw, int(frame.rowCount), rowsBuf, topicSlabBuf, topicCountsBuf)
	if err != nil {
		if scratch != nil {
			// Clear reused row/topicSlab references so a failed decode cannot pin an oversized slab.
			scratch.rows = nil
			scratch.topicSlab = nil
		}
		return nil, 0, fmt.Errorf("snapshots: V8 row frame %d: %w", frameIndex, err)
	}
	if scratch != nil {
		if cap(rows)*int(unsafe.Sizeof(eventLogV3Row{})) <= eventLogV8RowScratchMaxBytes &&
			cap(topicSlab)*int(unsafe.Sizeof(uint64(0))) <= eventLogV8RowScratchMaxBytes {
			scratch.rows = rows
			scratch.topicSlab = topicSlab
		} else {
			// rows[i].topicIDs aliases topicSlab; drop both together when oversized.
			scratch.rows = nil
			scratch.topicSlab = nil
		}
		if cap(topicCounts)*int(unsafe.Sizeof(int(0))) <= eventLogV8RowScratchMaxBytes {
			scratch.topicCounts = topicCounts
		} else {
			scratch.topicCounts = nil
		}
	}
	slotBytes := cap(rows)*int(unsafe.Sizeof(eventLogV3Row{})) + topicSlabBytes
	return rows, slotBytes, nil
}

func (s *EventLogSegment) readEventLogV3Row(rowIndex uint64) (eventLogV3Row, error) {
	if rowIndex >= s.header.rowCount {
		return eventLogV3Row{}, fmt.Errorf("snapshots: V8 row %d outside count %d", rowIndex, s.header.rowCount)
	}
	frameRows := s.v3.header.rowFrameRows
	frameIndex := rowIndex / frameRows
	within := rowIndex % frameRows

	s.cacheMu.Lock()
	if slotIdx, ok := s.v3.cacheRowIndex[frameIndex]; ok {
		slot := &s.v3.cacheRowSlots[slotIdx]
		slot.used = true
		rows := slot.rows
		s.cacheMu.Unlock()
		return rows[within], nil
	}
	if call, ok := s.v3.rowInflight[frameIndex]; ok {
		s.cacheMu.Unlock()
		<-call.done
		if call.err != nil {
			return eventLogV3Row{}, call.err
		}
		return call.rows[within], nil
	}
	call := &eventLogV3RowInflight{done: make(chan struct{})}
	if s.v3.rowInflight == nil {
		s.v3.rowInflight = make(map[uint64]*eventLogV3RowInflight)
	}
	s.v3.rowInflight[frameIndex] = call
	s.cacheMu.Unlock()

	var (
		rows      []eventLogV3Row
		slotBytes int
		err       error
		finished  bool
	)
	func() {
		defer func() {
			s.cacheMu.Lock()
			delete(s.v3.rowInflight, frameIndex)
			if finished && err == nil {
				s.insertEventLogV3RowSlotLocked(frameIndex, rows, slotBytes)
				call.rows = rows
			} else if err != nil {
				call.err = err
			} else {
				call.err = errors.New("snapshots: row frame decode aborted")
			}
			close(call.done)
			s.cacheMu.Unlock()
		}()
		rows, slotBytes, err = s.decodeEventLogV3RowFrameOffLock(frameIndex, frameRows)
		finished = true
	}()
	if err != nil {
		return eventLogV3Row{}, err
	}
	return rows[within], nil
}

func (s *EventLogSegment) eventLogV4BlockIDLowerBound(target uint64) (uint64, error) {
	lo, hi := uint64(0), s.v3.blockCount
	var raw [8]byte
	for lo < hi {
		mid := lo + (hi-lo)/2
		offset := s.v3.header.blockDictOffset + 8 + mid*uint64(8+common.HashLength)
		if _, err := s.file.ReadAt(raw[:], int64(offset)); err != nil {
			return 0, err
		}
		if binary.BigEndian.Uint64(raw[:]) < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (s *EventLogSegment) eventLogV4RowLowerBound(target uint64) (uint64, error) {
	lo, hi := uint64(0), s.header.rowCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		row, err := s.readEventLogV3Row(mid)
		if err != nil {
			return 0, err
		}
		if row.blockID < target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo, nil
}

func (s *EventLogSegment) eventLogV4QueryRowRange(fromBlock, toBlock uint64) (uint64, uint64, error) {
	if fromBlock <= s.header.fromBlock && toBlock >= s.header.toBlock {
		return 0, s.header.rowCount, nil
	}
	return s.eventLogV4RowRange(fromBlock, toBlock)
}

func (s *EventLogSegment) eventLogV4RowRange(fromBlock, toBlock uint64) (uint64, uint64, error) {
	if toBlock < fromBlock || s.header.rowCount == 0 || s.v3.blockCount == 0 {
		return 0, 0, nil
	}
	fromID, err := s.eventLogV4BlockIDLowerBound(fromBlock)
	if err != nil || fromID == s.v3.blockCount {
		return 0, 0, err
	}
	toID := s.v3.blockCount
	if toBlock != math.MaxUint64 {
		toID, err = s.eventLogV4BlockIDLowerBound(toBlock + 1)
		if err != nil {
			return 0, 0, err
		}
	}
	fromRow, err := s.eventLogV4RowLowerBound(fromID)
	if err != nil {
		return 0, 0, err
	}
	toRow, err := s.eventLogV4RowLowerBound(toID)
	if err != nil {
		return 0, 0, err
	}
	return fromRow, toRow, nil
}

func (s *EventLogSegment) insertEventLogV3PayloadSlotLocked(frameIndex uint64, data []byte) {
	if s.v3.cachePayloadIndex == nil {
		s.v3.cachePayloadIndex = make(map[uint64]int, eventLogV3PayloadCacheSlots)
	}
	if slotIdx, exists := s.v3.cachePayloadIndex[frameIndex]; exists {
		s.v3.cachePayloadSlots[slotIdx].used = true
		return
	}
	slotBytes := cap(data)
	if len(s.v3.cachePayloadSlots) < eventLogV3PayloadCacheSlots {
		slotIdx := len(s.v3.cachePayloadSlots)
		s.v3.cachePayloadSlots = append(s.v3.cachePayloadSlots, eventLogV3PayloadCacheSlot{
			frameIndex: frameIndex,
			data:       data,
			bytes:      slotBytes,
			used:       true,
		})
		s.v3.cachePayloadIndex[frameIndex] = slotIdx
		s.cachedBytes.Add(int64(slotBytes))
		return
	}
	for {
		slot := &s.v3.cachePayloadSlots[s.v3.cachePayloadHand]
		if !slot.used {
			prevBytes := slot.bytes
			delete(s.v3.cachePayloadIndex, slot.frameIndex)
			*slot = eventLogV3PayloadCacheSlot{
				frameIndex: frameIndex,
				data:       data,
				bytes:      slotBytes,
				used:       true,
			}
			s.v3.cachePayloadIndex[frameIndex] = s.v3.cachePayloadHand
			s.v3.cachePayloadHand = (s.v3.cachePayloadHand + 1) % eventLogV3PayloadCacheSlots
			s.cachedBytes.Add(int64(slotBytes - prevBytes))
			return
		}
		slot.used = false
		s.v3.cachePayloadHand = (s.v3.cachePayloadHand + 1) % eventLogV3PayloadCacheSlots
	}
}

func (s *EventLogSegment) decodeEventLogV3PayloadFrameOffLock(frameIndex uint64) ([]byte, error) {
	payloadFrame, err := readEventLogV3FrameAt(s.file, s.v3.header.payloadDirOffset, frameIndex, s.v3.payloadFrames)
	if err != nil {
		return nil, err
	}
	compressed, err := readEventLogPayloadAt(s.file, payloadFrame.dataOff, uint64(payloadFrame.dataLen), s.v3.header.payloadDataOffset+s.v3.header.payloadDataLength)
	if err != nil {
		return nil, err
	}
	_, dec, err := cbCodec()
	if err != nil {
		return nil, err
	}
	decoded, err := dec.DecodeAll(compressed, make([]byte, 0, int(payloadFrame.rawLen)))
	if err != nil {
		return nil, err
	}
	if len(decoded) != int(payloadFrame.rawLen) {
		return nil, errors.New("snapshots: V8 payload frame decoded length mismatch")
	}
	if crc32.ChecksumIEEE(decoded) != payloadFrame.checksum {
		return nil, errors.New("snapshots: V8 payload frame checksum mismatch")
	}
	return decoded, nil
}

func (s *EventLogSegment) readEventLogV3PayloadFrame(frameIndex uint64) ([]byte, error) {
	s.cacheMu.Lock()
	if slotIdx, ok := s.v3.cachePayloadIndex[frameIndex]; ok {
		slot := &s.v3.cachePayloadSlots[slotIdx]
		slot.used = true
		data := slot.data
		s.cacheMu.Unlock()
		return data, nil
	}
	if call, ok := s.v3.payloadInflight[frameIndex]; ok {
		s.cacheMu.Unlock()
		<-call.done
		return call.data, call.err
	}
	call := &eventLogV3PayloadInflight{done: make(chan struct{})}
	if s.v3.payloadInflight == nil {
		s.v3.payloadInflight = make(map[uint64]*eventLogV3PayloadInflight)
	}
	s.v3.payloadInflight[frameIndex] = call
	s.cacheMu.Unlock()

	var (
		decoded  []byte
		err      error
		finished bool
	)
	func() {
		defer func() {
			s.cacheMu.Lock()
			delete(s.v3.payloadInflight, frameIndex)
			if finished && err == nil {
				s.insertEventLogV3PayloadSlotLocked(frameIndex, decoded)
				call.data = decoded
			} else if err != nil {
				call.err = err
			} else {
				call.err = errors.New("snapshots: payload frame decode aborted")
			}
			close(call.done)
			s.cacheMu.Unlock()
		}()
		decoded, err = s.decodeEventLogV3PayloadFrameOffLock(frameIndex)
		finished = true
	}()
	return decoded, err
}

func (s *EventLogSegment) readEventLogV3Block(blockID uint64) (uint64, common.Hash, error) {
	slotIdx := blockID & (eventLogV3BlockCacheSlots - 1)
	s.cacheMu.Lock()
	if ent := s.v3.cacheBlocks[slotIdx]; ent.valid && ent.blockID == blockID {
		s.cacheMu.Unlock()
		return ent.blockNum, ent.blockHash, nil
	}
	s.cacheMu.Unlock()

	var blockRaw [8 + common.HashLength]byte
	if _, err := s.file.ReadAt(blockRaw[:], int64(s.v3.header.blockDictOffset+8+blockID*uint64(len(blockRaw)))); err != nil {
		return 0, common.Hash{}, err
	}
	blockNum := binary.BigEndian.Uint64(blockRaw[:8])
	var blockHash common.Hash
	copy(blockHash[:], blockRaw[8:])

	s.cacheMu.Lock()
	s.v3.cacheBlocks[slotIdx] = eventLogV3BlockCacheSlot{
		blockID:   blockID,
		blockNum:  blockNum,
		blockHash: blockHash,
		valid:     true,
	}
	s.cacheMu.Unlock()
	return blockNum, blockHash, nil
}

const (
	eventLogV4TopicCacheBlocks     = 512
	eventLogV4TopicPrefetchMinRows = 8
)

type eventLogV4TopicReq struct {
	blockIndex uint64
	topicID    uint64
}

func (s *EventLogSegment) readEventLogV4TopicBlockRaw(blockIndex uint64, storedScratch, decodedScratch, slabScratch *[]byte) ([]byte, uint32, uint32, error) {
	block, err := readEventLogLookupV5Block(s.file, s.v3.header.topicIndexOffset, s.v3.topicLookupV5, blockIndex)
	if err != nil {
		return nil, 0, 0, err
	}
	slab, count, _, err := readEventLogLookupV5KeySlabWithScratch(s.file, s.v3.header.topicIndexOffset, s.v3.header.topicIndexLength, s.v3.topicLookupV5, block, storedScratch, decodedScratch, slabScratch)
	return slab, count, s.v3.topicLookupV5.keySize, err
}

func (s *EventLogSegment) insertEventLogV4TopicSlotLocked(blockIndex uint64, slab []byte, count, keySize uint32) int {
	if s.v3.cacheTopicIndex == nil {
		s.v3.cacheTopicIndex = make(map[uint64]int)
	}
	if slotIdx, exists := s.v3.cacheTopicIndex[blockIndex]; exists {
		s.v3.cacheTopicSlots[slotIdx].used = true
		return slotIdx
	}
	slotBytes := cap(slab)
	if len(s.v3.cacheTopicSlots) < eventLogV4TopicCacheBlocks {
		slotIdx := len(s.v3.cacheTopicSlots)
		s.v3.cacheTopicSlots = append(s.v3.cacheTopicSlots, eventLogV4TopicCacheSlot{
			blockIndex: blockIndex,
			slab:       slab,
			count:      count,
			keySize:    keySize,
			bytes:      slotBytes,
			used:       true,
		})
		s.v3.cacheTopicIndex[blockIndex] = slotIdx
		s.cachedBytes.Add(int64(slotBytes))
		return slotIdx
	}
	for {
		slot := &s.v3.cacheTopicSlots[s.v3.cacheTopicHand]
		if !slot.used {
			prevBytes := slot.bytes
			delete(s.v3.cacheTopicIndex, slot.blockIndex)
			*slot = eventLogV4TopicCacheSlot{
				blockIndex: blockIndex,
				slab:       slab,
				count:      count,
				keySize:    keySize,
				bytes:      slotBytes,
				used:       true,
			}
			slotIdx := s.v3.cacheTopicHand
			s.v3.cacheTopicIndex[blockIndex] = slotIdx
			s.v3.cacheTopicHand = (s.v3.cacheTopicHand + 1) % eventLogV4TopicCacheBlocks
			s.cachedBytes.Add(int64(slotBytes - prevBytes))
			return slotIdx
		}
		slot.used = false
		s.v3.cacheTopicHand = (s.v3.cacheTopicHand + 1) % eventLogV4TopicCacheBlocks
	}
}

func (s *EventLogSegment) prefetchEventLogV4TopicsForBatch(rows []eventLogV3Row, scratch *eventLogV8BatchScratch) map[uint64][]byte {
	if len(rows) <= eventLogV4TopicPrefetchMinRows || s.v3.topicCount == 0 || s.v3.topicBlockKeys == 0 {
		return nil
	}
	keySize := int(s.v3.topicLookupV5.keySize)
	if keySize <= 8 {
		return nil
	}
	if scratch == nil {
		scratch = &eventLogV8BatchScratch{}
	}
	reqs := scratch.topicReqs[:0]
	if cap(reqs) < len(rows)*2 {
		reqs = make([]eventLogV4TopicReq, 0, len(rows)*2)
	}
	blockKeys := uint64(s.v3.topicBlockKeys)
	for i := range rows {
		for _, tid := range rows[i].topicIDs {
			if tid < s.v3.topicCount {
				reqs = append(reqs, eventLogV4TopicReq{blockIndex: tid / blockKeys, topicID: tid})
			}
		}
	}
	if cap(reqs) <= 64<<10 {
		scratch.topicReqs = reqs
	} else {
		scratch.topicReqs = nil
	}
	if len(reqs) <= eventLogV4TopicPrefetchMinRows {
		return nil
	}
	sort.Slice(reqs, func(i, j int) bool {
		if reqs[i].blockIndex != reqs[j].blockIndex {
			return reqs[i].blockIndex < reqs[j].blockIndex
		}
		return reqs[i].topicID < reqs[j].topicID
	})
	const (
		parallelTopicPrefetchMinMisses = 16
		parallelTopicPrefetchMaxWorker = 4
	)
	clear(scratch.topicGroups)
	groups := scratch.topicGroups[:0]
	if wantCap := min(len(reqs), 512); cap(groups) < wantCap {
		groups = make([]eventLogV4TopicBlockGroup, 0, wantCap)
	}
	for start := 0; start < len(reqs); {
		blockIndex := reqs[start].blockIndex
		end := start + 1
		for end < len(reqs) && reqs[end].blockIndex == blockIndex {
			end++
		}
		groups = append(groups, eventLogV4TopicBlockGroup{
			blockIndex: blockIndex,
			start:      start,
			end:        end,
			hits:       end - start,
		})
		start = end
	}
	defer func() {
		clear(groups)
		if cap(groups) <= 16<<10 {
			scratch.topicGroups = groups[:0]
		} else {
			scratch.topicGroups = nil
		}
	}()

	missIndices := scratch.topicMissIndices[:0]
	cacheHasRoom := false
	s.cacheMu.Lock()
	cacheHasRoom = len(s.v3.cacheTopicSlots) < eventLogV4TopicCacheBlocks
	for i := range groups {
		if slotIdx, ok := s.v3.cacheTopicIndex[groups[i].blockIndex]; ok {
			slot := &s.v3.cacheTopicSlots[slotIdx]
			slot.used = true
			groups[i].slab = slot.slab
			groups[i].count = slot.count
			groups[i].keySize = slot.keySize
			groups[i].cached = true
		} else {
			missIndices = append(missIndices, i)
		}
	}
	s.cacheMu.Unlock()
	if cap(missIndices) <= 16<<10 {
		scratch.topicMissIndices = missIndices
	} else {
		scratch.topicMissIndices = nil
	}

	keyBuf := scratch.topicKeyBuf[:0]
	if cap(keyBuf) < len(reqs)*keySize {
		keyBuf = make([]byte, 0, len(reqs)*keySize)
	}
	resolved := scratch.resolvedTopics
	if resolved == nil {
		resolved = make(map[uint64][]byte, len(reqs))
		scratch.resolvedTopics = resolved
		scratch.resolvedTopicsCapHint = len(reqs)
	} else {
		clear(resolved)
	}
	appendGroupKeys := func(dstBuf *[]byte, dstMap map[uint64][]byte, start, end int, slab []byte, count, gotKeySize uint32) {
		prevID := ^uint64(0)
		for i := start; i < end; i++ {
			tid := reqs[i].topicID
			if tid == prevID {
				continue
			}
			prevID = tid
			within := tid % blockKeys
			if within >= uint64(count) {
				continue
			}
			srcOff := int(within) * int(gotKeySize)
			dstOff := len(*dstBuf)
			*dstBuf = append(*dstBuf, slab[srcOff:srcOff+int(gotKeySize)]...)
			dstMap[tid] = (*dstBuf)[dstOff : dstOff+int(gotKeySize) : dstOff+int(gotKeySize)]
		}
	}

	for i := range groups {
		if groups[i].cached {
			appendGroupKeys(&keyBuf, resolved, groups[i].start, groups[i].end, groups[i].slab, groups[i].count, groups[i].keySize)
		}
	}
	if len(missIndices) == 0 {
		if cap(keyBuf) <= 4<<20 {
			scratch.topicKeyBuf = keyBuf
		} else {
			scratch.topicKeyBuf = nil
		}
		return resolved
	}

	workers := 1
	if len(missIndices) >= parallelTopicPrefetchMinMisses {
		workers = min(parallelTopicPrefetchMaxWorker, runtime.GOMAXPROCS(0))
		if workers < 1 {
			workers = 1
		}
		if workers > len(missIndices) {
			workers = len(missIndices)
		}
	}

	if workers == 1 {
		clear(scratch.topicInserts)
		inserts := scratch.topicInserts[:0]
		for _, gi := range missIndices {
			g := groups[gi]
			slab, count, gotKeySize, err := s.readEventLogV4TopicBlockRaw(g.blockIndex, &scratch.topicStoredScratch, &scratch.topicDecodedScratch, &scratch.topicSlabScratch)
			if err != nil {
				continue
			}
			appendGroupKeys(&keyBuf, resolved, g.start, g.end, slab, count, gotKeySize)
			if cacheHasRoom || g.hits >= 2 {
				slabCopy := append([]byte(nil), slab[:int(count)*int(gotKeySize)]...)
				inserts = append(inserts, eventLogV4TopicCacheInsert{
					blockIndex: g.blockIndex,
					slab:       slabCopy,
					count:      count,
					keySize:    gotKeySize,
				})
			}
		}
		if cap(scratch.topicStoredScratch) > 4<<20 {
			scratch.topicStoredScratch = nil
		}
		if cap(scratch.topicDecodedScratch) > 4<<20 {
			scratch.topicDecodedScratch = nil
		}
		if cap(scratch.topicSlabScratch) > 4<<20 {
			scratch.topicSlabScratch = nil
		}
		if len(inserts) > 0 {
			s.cacheMu.Lock()
			for _, ins := range inserts {
				if _, ok := s.v3.cacheTopicIndex[ins.blockIndex]; !ok {
					s.insertEventLogV4TopicSlotLocked(ins.blockIndex, ins.slab, ins.count, ins.keySize)
				}
			}
			s.cacheMu.Unlock()
		}
		clear(inserts)
		if cap(inserts) <= 4096 {
			scratch.topicInserts = inserts[:0]
		} else {
			scratch.topicInserts = nil
		}
		if cap(keyBuf) <= 4<<20 {
			scratch.topicKeyBuf = keyBuf
		} else {
			scratch.topicKeyBuf = nil
		}
		return resolved
	}

	if cap(keyBuf) <= 4<<20 {
		scratch.topicKeyBuf = keyBuf
	} else {
		scratch.topicKeyBuf = nil
	}

	type topicWorkerResult struct {
		keyBuf  []byte
		entries []struct {
			tid    uint64
			off    int
			length int
		}
		inserts []eventLogV4TopicCacheInsert
	}
	workerResults := make([]topicWorkerResult, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		lo := (w * len(missIndices)) / workers
		hi := ((w + 1) * len(missIndices)) / workers
		go func() {
			defer wg.Done()
			var storedScratch, decodedScratch, slabScratch []byte
			res := &workerResults[w]
			for _, gi := range missIndices[lo:hi] {
				g := groups[gi]
				slab, count, gotKeySize, err := s.readEventLogV4TopicBlockRaw(g.blockIndex, &storedScratch, &decodedScratch, &slabScratch)
				if err != nil {
					continue
				}
				prevID := ^uint64(0)
				ks := int(gotKeySize)
				for i := g.start; i < g.end; i++ {
					tid := reqs[i].topicID
					if tid == prevID {
						continue
					}
					prevID = tid
					within := tid % blockKeys
					if within >= uint64(count) {
						continue
					}
					srcOff := int(within) * ks
					dstOff := len(res.keyBuf)
					res.keyBuf = append(res.keyBuf, slab[srcOff:srcOff+ks]...)
					res.entries = append(res.entries, struct {
						tid    uint64
						off    int
						length int
					}{tid: tid, off: dstOff, length: ks})
				}
				if cacheHasRoom || g.hits >= 2 {
					slabCopy := append([]byte(nil), slab[:int(count)*ks]...)
					res.inserts = append(res.inserts, eventLogV4TopicCacheInsert{
						blockIndex: g.blockIndex,
						slab:       slabCopy,
						count:      count,
						keySize:    gotKeySize,
					})
				}
			}
		}()
	}
	wg.Wait()

	hasInserts := false
	for w := range workerResults {
		res := &workerResults[w]
		for _, e := range res.entries {
			resolved[e.tid] = res.keyBuf[e.off : e.off+e.length : e.off+e.length]
		}
		if len(res.inserts) > 0 {
			hasInserts = true
		}
	}
	if hasInserts {
		s.cacheMu.Lock()
		for w := range workerResults {
			for _, ins := range workerResults[w].inserts {
				if _, ok := s.v3.cacheTopicIndex[ins.blockIndex]; !ok {
					s.insertEventLogV4TopicSlotLocked(ins.blockIndex, ins.slab, ins.count, ins.keySize)
				}
			}
		}
		s.cacheMu.Unlock()
	}
	return resolved
}

func (s *EventLogSegment) readEventLogV4Topic(index uint64) ([]byte, error) {
	if index >= s.v3.topicCount {
		return nil, errors.New("snapshots: V8 topic index outside dictionary")
	}
	blockIndex := index / uint64(s.v3.topicBlockKeys)
	within := index % uint64(s.v3.topicBlockKeys)

	s.cacheMu.Lock()
	if slotIdx, ok := s.v3.cacheTopicIndex[blockIndex]; ok {
		slot := &s.v3.cacheTopicSlots[slotIdx]
		slot.used = true
		slab, count, keySize := slot.slab, slot.count, slot.keySize
		s.cacheMu.Unlock()
		if within >= uint64(count) {
			return nil, errors.New("snapshots: V8 topic index outside dictionary block")
		}
		off := int(within) * int(keySize)
		return slab[off : off+int(keySize)], nil
	}
	s.cacheMu.Unlock()

	slab, count, keySize, err := s.readEventLogV4TopicBlockRaw(blockIndex, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	s.cacheMu.Lock()
	s.insertEventLogV4TopicSlotLocked(blockIndex, slab, count, keySize)
	s.cacheMu.Unlock()
	if within >= uint64(count) {
		return nil, errors.New("snapshots: V8 topic index outside dictionary block")
	}
	off := int(within) * int(keySize)
	return slab[off : off+int(keySize)], nil
}

func eventLogV3PayloadAddress(address common.Address) []byte {
	raw := address[:]
	if address[0] == 0 {
		raw = raw[1:]
	}
	return append([]byte(nil), raw...)
}

func (s *EventLogSegment) insertEventLogV3AddressSlotLocked(blockIndex uint64, slab []byte, count, keySize uint32) {
	if s.v3.cacheAddressIndex == nil {
		s.v3.cacheAddressIndex = make(map[uint64]int, eventLogV3AddressCacheSlots)
	}
	if slotIdx, exists := s.v3.cacheAddressIndex[blockIndex]; exists {
		s.v3.cacheAddressSlots[slotIdx].used = true
		return
	}
	slotBytes := cap(slab)
	if len(s.v3.cacheAddressSlots) < eventLogV3AddressCacheSlots {
		slotIdx := len(s.v3.cacheAddressSlots)
		s.v3.cacheAddressSlots = append(s.v3.cacheAddressSlots, eventLogV3AddressCacheSlot{
			blockIndex: blockIndex,
			slab:       slab,
			count:      count,
			keySize:    keySize,
			bytes:      slotBytes,
			used:       true,
		})
		s.v3.cacheAddressIndex[blockIndex] = slotIdx
		s.cachedBytes.Add(int64(slotBytes))
		return
	}
	for {
		slot := &s.v3.cacheAddressSlots[s.v3.cacheAddressHand]
		if !slot.used {
			prevBytes := slot.bytes
			delete(s.v3.cacheAddressIndex, slot.blockIndex)
			*slot = eventLogV3AddressCacheSlot{
				blockIndex: blockIndex,
				slab:       slab,
				count:      count,
				keySize:    keySize,
				bytes:      slotBytes,
				used:       true,
			}
			s.v3.cacheAddressIndex[blockIndex] = s.v3.cacheAddressHand
			s.v3.cacheAddressHand = (s.v3.cacheAddressHand + 1) % eventLogV3AddressCacheSlots
			s.cachedBytes.Add(int64(slotBytes - prevBytes))
			return
		}
		slot.used = false
		s.v3.cacheAddressHand = (s.v3.cacheAddressHand + 1) % eventLogV3AddressCacheSlots
	}
}

func (s *EventLogSegment) readEventLogV3AddressBlockOffLock(blockIndex uint64) ([]byte, uint32, uint32, error) {
	offset, length := s.v3.header.addressIndexOffset, s.v3.header.addressIndexLength
	h := s.v3.addressLookupV5
	block, err := readEventLogLookupV5Block(s.file, offset, h, blockIndex)
	if err != nil {
		return nil, 0, 0, err
	}
	slab, count, _, err := readEventLogLookupV5KeySlabWithScratch(s.file, offset, length, h, block, nil, nil, nil)
	if err != nil {
		return nil, 0, 0, err
	}
	return slab, count, h.keySize, nil
}

func (s *EventLogSegment) readEventLogV3Address(index uint64) ([]byte, error) {
	keyCount := s.v3.addressLookupV5.keyCount
	blockKeys := uint64(s.v3.addressLookupV5.blockKeys)
	if index >= keyCount {
		return nil, errors.New("snapshots: V8 compact lookup key index outside directory")
	}
	blockIndex := index / blockKeys
	within := index % blockKeys

	s.cacheMu.Lock()
	if slotIdx, ok := s.v3.cacheAddressIndex[blockIndex]; ok {
		slot := &s.v3.cacheAddressSlots[slotIdx]
		slot.used = true
		slab, count, keySize := slot.slab, slot.count, slot.keySize
		s.cacheMu.Unlock()
		if within >= uint64(count) {
			return nil, errors.New("snapshots: V8 compact lookup address index outside block")
		}
		off := int(within) * int(keySize)
		return slab[off : off+int(keySize)], nil
	}
	if call, ok := s.v3.addressInflight[blockIndex]; ok {
		s.cacheMu.Unlock()
		<-call.done
		if call.err != nil {
			return nil, call.err
		}
		if within >= uint64(call.count) {
			return nil, errors.New("snapshots: V8 compact lookup address index outside block")
		}
		off := int(within) * int(call.keySize)
		return call.slab[off : off+int(call.keySize)], nil
	}
	call := &eventLogV3AddressInflight{done: make(chan struct{})}
	if s.v3.addressInflight == nil {
		s.v3.addressInflight = make(map[uint64]*eventLogV3AddressInflight)
	}
	s.v3.addressInflight[blockIndex] = call
	s.cacheMu.Unlock()

	var (
		slab     []byte
		count    uint32
		keySize  uint32
		err      error
		finished bool
	)
	func() {
		defer func() {
			s.cacheMu.Lock()
			delete(s.v3.addressInflight, blockIndex)
			if finished && err == nil {
				s.insertEventLogV3AddressSlotLocked(blockIndex, slab, count, keySize)
				call.slab, call.count, call.keySize = slab, count, keySize
			} else if err != nil {
				call.err = err
			} else {
				call.err = errors.New("snapshots: address lookup decode aborted")
			}
			close(call.done)
			s.cacheMu.Unlock()
		}()
		slab, count, keySize, err = s.readEventLogV3AddressBlockOffLock(blockIndex)
		finished = true
	}()
	if err != nil {
		return nil, err
	}
	if within >= uint64(count) {
		return nil, errors.New("snapshots: V8 compact lookup address index outside block")
	}
	off := int(within) * int(keySize)
	return slab[off : off+int(keySize)], nil
}

func eventLogFilterHasLookupConstraint(filter EventLogFilter) bool {
	if len(filter.Addresses) > 0 {
		return true
	}
	for _, required := range filter.Topics {
		if len(required) > 0 {
			return true
		}
	}
	return false
}

func (s *EventLogSegment) lookupEventLogV3CandidateRowsInRange(filter EventLogFilter, fromRow, toRow uint64) ([]uint64, bool, error) {
	maxWindow := 0
	if toRow > fromRow {
		maxWindow = int(min(toRow-fromRow, uint64(math.MaxInt)))
	}
	var candidates []uint64
	have := false
	if len(filter.Addresses) > 0 {
		addrs := eventLogFilterLookupAddresses(filter.Addresses)
		acc := eventLogPostingUnionAccumulator{maxCap: maxWindow}
		for _, address := range addrs {
			rows, err := readEventLogV3LookupRowsInRange(s.file, s.v3.header.addressIndexOffset, s.v3.header.addressIndexLength, s.size, eventLogAddressLookupKeySize, eventLogAddressLookupKey(address), s.header.rowCount, fromRow, toRow)
			if err != nil {
				return nil, true, err
			}
			acc.add(rows)
		}
		candidates, have = acc.finish(), true
	}
	for position, required := range filter.Topics {
		if len(required) == 0 {
			continue
		}
		topics := eventLogFilterLookupTopics(required)
		acc := eventLogPostingUnionAccumulator{maxCap: maxWindow}
		for _, topic := range topics {
			rows, err := readEventLogV3LookupRowsInRange(s.file, s.v3.header.topicIndexOffset, s.v3.header.topicIndexLength, s.size, eventLogTopicLookupKeySize, eventLogTopicLookupKey(uint64(position), topic), s.header.rowCount, fromRow, toRow)
			if err != nil {
				return nil, true, err
			}
			acc.add(rows)
		}
		union := acc.finish()
		if have {
			candidates = intersectSortedUint64(candidates, union)
		} else {
			candidates, have = union, true
		}
		if len(candidates) == 0 {
			return candidates, true, nil
		}
	}
	return candidates, have, nil
}

const (
	// eventLogSparseRangeInitialCap bounds speculative preallocation during
	// range-filtered posting decodes so sparse subrange queries do not allocate
	// large backing arrays per alternative before knowing how many rows fall
	// inside [fromRow, toRow).
	eventLogSparseRangeInitialCap = 64
	eventLogSparseCompactMinSlack = 32
)

func eventLogPostingRangeInitialCap(postingCount, maxRows, fromRow, toRow uint64) uint64 {
	if fromRow >= toRow || postingCount == 0 {
		return 0
	}
	capRows := min(postingCount, toRow-fromRow)
	// Full-segment decodes keep every posting, so exact preallocation avoids
	// slice growth copies. Proper subrange queries start bounded and grow on demand.
	if (fromRow > 0 || toRow < maxRows) && capRows > eventLogSparseRangeInitialCap {
		capRows = eventLogSparseRangeInitialCap
	}
	return capRows
}

func compactSparseUint64Slice(rows []uint64) []uint64 {
	if len(rows) == 0 {
		return nil
	}
	if cap(rows) > len(rows)*4 && cap(rows)-len(rows) >= eventLogSparseCompactMinSlack {
		return append([]uint64(nil), rows...)
	}
	return rows
}

func readEventLogV3LookupRows(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows uint64) ([]uint64, error) {
	return readEventLogV3LookupRowsInRange(file, offset, length, size, keySize, want, maxRows, 0, maxRows)
}

func readEventLogV3LookupRowsInRange(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return nil, err
	}
	switch format {
	case eventLogLookupV5Format:
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readEventLogLookupV5RowsInRange(file, offset, length, size, physKeySize, unified, want, maxRows, fromRow, toRow)
	case eventLogLookupV4Format:
		return readEventLogLookupV4RowsInRange(file, offset, length, size, keySize, want, maxRows, fromRow, toRow)
	default:
		return nil, fmt.Errorf("snapshots: unsupported event-log lookup format %d", format)
	}
}

var testOnEventLogV3CheckRowHook func(pass int, row uint64)

func checkEventLogV3Segment(file *os.File, ref SegmentRef, header eventLogHeader, size uint64) error {
	return checkEventLogV3SegmentContext(context.Background(), file, ref, header, size)
}

func checkEventLogV3SegmentContext(ctx context.Context, file *os.File, ref SegmentRef, header eventLogHeader, size uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	validationStarted := time.Now()
	reader, err := openEventLogV3Reader(file, *header.v3, size)
	if err != nil {
		return err
	}
	seg := &EventLogSegment{ref: ref, file: file, header: header, size: size, v3: reader}
	nextRow, nextRowOffset := uint64(0), reader.header.rowDataOffset
	for i := uint64(0); i < reader.rowFrameCount; i++ {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		frame, err := readEventLogV3FrameAt(file, reader.header.rowDirOffset, i, reader.rowFrameCount)
		if err != nil {
			return err
		}
		expectedRows := uint32(reader.header.rowFrameRows)
		if remaining := header.rowCount - nextRow; remaining < uint64(expectedRows) {
			expectedRows = uint32(remaining)
		}
		storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
		isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
		if frame.firstRow != nextRow || frame.rowCount != expectedRows || frame.dataOff != nextRowOffset || (isRaw && storedLen != frame.rawLen) {
			return fmt.Errorf("snapshots: V8 row frame %d metadata mismatch", i)
		}
		nextRow += uint64(frame.rowCount)
		nextRowOffset += uint64(storedLen)
	}
	if nextRow != header.rowCount || nextRowOffset != reader.header.rowDataOffset+reader.header.rowDataLength {
		return errors.New("snapshots: V8 row frames do not cover row section")
	}
	nextPayloadRow, nextPayloadOffset := uint64(0), reader.header.payloadDataOffset
	for i := uint64(0); i < reader.payloadFrames; i++ {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		frame, err := readEventLogV3FrameAt(file, reader.header.payloadDirOffset, i, reader.payloadFrames)
		if err != nil {
			return err
		}
		if frame.firstRow != nextPayloadRow || frame.rowCount == 0 || frame.dataOff != nextPayloadOffset {
			return fmt.Errorf("snapshots: V8 payload frame %d metadata mismatch", i)
		}
		nextPayloadRow += uint64(frame.rowCount)
		nextPayloadOffset += uint64(frame.dataLen)
	}
	if nextPayloadRow != header.rowCount || nextPayloadOffset != reader.header.payloadDataOffset+reader.header.payloadDataLength {
		return errors.New("snapshots: V8 payload frames do not cover payload section")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	blockNumbers, err := readEventLogV4BlockNumbers(file, reader, ref)
	if err != nil {
		return err
	}
	if reader.addressCount > uint64(math.MaxInt) || reader.topicCount > uint64(math.MaxInt) {
		return errors.New("snapshots: V8 lookup dictionary exceeds platform limits")
	}
	addressCounts := make([]uint64, int(reader.addressCount))
	topicCounts4 := make([][4]uint64, int(reader.topicCount))
	var topicExtraCounts map[eventLogV6UnifiedTopicPosKey]uint64
	payloads := eventLogV4PayloadVerifier{file: file, reader: reader}
	var previous eventLogIndexEntry
	var previousBlockID uint64
	havePrevious := false
	// Small segments (<= 32 row frames) stay wholly resident in the 32-slot row
	// cache across both passes so pass 2 avoids a second Zstd decode. Larger
	// segments would thrash the 32-slot cache on every frame, so stream frames
	// sequentially through one reusable scratch workspace with zero per-frame
	// heap churn.
	var rowScratch eventLogV8RowFrameScratch
	forEachRow := func(fn func(i uint64, row eventLogV3Row) error) error {
		if reader.rowFrameCount <= eventLogV3RowCacheSlots {
			for i := uint64(0); i < header.rowCount; i++ {
				if i&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				row, err := seg.readEventLogV3Row(i)
				if err != nil {
					return err
				}
				if err := fn(i, row); err != nil {
					return err
				}
			}
			return nil
		}
		var rowIdx uint64
		for frameIdx := uint64(0); frameIdx < reader.rowFrameCount; frameIdx++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			rows, _, err := seg.decodeEventLogV3RowFrameInto(frameIdx, reader.header.rowFrameRows, &rowScratch)
			if err != nil {
				return err
			}
			for _, row := range rows {
				if rowIdx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return err
					}
				}
				if err := fn(rowIdx, row); err != nil {
					return err
				}
				rowIdx++
			}
		}
		if rowIdx != header.rowCount {
			return errors.New("snapshots: V8 row frames do not cover row section")
		}
		return nil
	}
	if err := forEachRow(func(i uint64, row eventLogV3Row) error {
		if payloads.loaded && row.payloadFrame != payloads.frameIndex {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if row.blockID >= reader.blockCount ||
			row.txID != 0 ||
			row.addressID >= reader.addressCount ||
			row.payloadFrame >= reader.payloadFrames {
			return fmt.Errorf("snapshots: V8 event log %q row %d dictionary id outside bounds", ref.Path, i)
		}
		entry := eventLogIndexEntry{blockNum: blockNumbers[row.blockID], txIndex: row.txIndex, logIndex: row.logIndex}
		if havePrevious && compareEventLogEntries(previous, entry) >= 0 {
			return errors.New("snapshots: V8 rows not strictly ordered")
		}
		if !havePrevious {
			if row.blockID != 0 {
				return errors.New("snapshots: V8 first row does not start at dictionary id zero")
			}
		} else if row.blockID > previousBlockID+1 {
			return errors.New("snapshots: V8 row dictionary ids contain a gap")
		}
		havePrevious, previous = true, entry
		previousBlockID = row.blockID
		if addressCounts[row.addressID] == math.MaxUint64 {
			return errors.New("snapshots: V8 address posting count overflow")
		}
		addressCounts[row.addressID]++
		for position, topicID := range row.topicIDs {
			if topicID >= reader.topicCount {
				return fmt.Errorf("snapshots: V8 event log %q row %d topic dictionary id outside bounds", ref.Path, i)
			}
			if position < 4 {
				if topicCounts4[topicID][position] == math.MaxUint64 {
					return errors.New("snapshots: V8 topic posting count overflow")
				}
				topicCounts4[topicID][position]++
			} else {
				if topicExtraCounts == nil {
					topicExtraCounts = make(map[eventLogV6UnifiedTopicPosKey]uint64)
				}
				k := eventLogV6UnifiedTopicPosKey{topicID: topicID, pos: uint64(position)}
				if topicExtraCounts[k] == math.MaxUint64 {
					return errors.New("snapshots: V8 topic posting count overflow")
				}
				topicExtraCounts[k]++
			}
		}
		if err := payloads.verify(i, row); err != nil {
			return fmt.Errorf("snapshots: V8 event log %q row %d: %w", ref.Path, i, err)
		}
		if hook := testOnEventLogV3CheckRowHook; hook != nil {
			hook(1, i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := payloads.finish(); err != nil {
		return fmt.Errorf("snapshots: V8 event log %q payload coverage: %w", ref.Path, err)
	}
	if header.rowCount == 0 {
		if reader.blockCount != 0 || reader.addressCount != 0 || reader.topicCount != 0 {
			return errors.New("snapshots: V8 empty event-log segment has non-empty dictionaries")
		}
	} else if previousBlockID+1 != reader.blockCount {
		return errors.New("snapshots: V8 row dictionary ids do not cover block dictionary")
	}
	semanticDuration := time.Since(validationStarted)
	postingFillStarted := time.Now()
	if err := ctx.Err(); err != nil {
		return err
	}
	expectedAddress, err := allocateEventLogV4Postings(addressCounts)
	if err != nil {
		return err
	}
	expectedUnifiedTopics, err := allocateEventLogV6UnifiedTopics(topicCounts4, topicExtraCounts)
	if err != nil {
		return err
	}
	unifiedTopicCursors4 := make([][4]uint64, len(expectedUnifiedTopics.offsets4))
	copy(unifiedTopicCursors4, expectedUnifiedTopics.offsets4)
	var unifiedTopicExtraCursors map[eventLogV6UnifiedTopicPosKey]uint64
	if len(expectedUnifiedTopics.extraRanges) > 0 {
		unifiedTopicExtraCursors = make(map[eventLogV6UnifiedTopicPosKey]uint64, len(expectedUnifiedTopics.extraRanges))
		for k, rng := range expectedUnifiedTopics.extraRanges {
			unifiedTopicExtraCursors[k] = rng[0]
		}
	}
	if err := forEachRow(func(i uint64, row eventLogV3Row) error {
		if row.addressID >= expectedAddress.keyCount() {
			return errors.New("snapshots: V8 address dictionary changed between validation passes")
		}
		addressCursor := addressCounts[row.addressID]
		if addressCursor >= expectedAddress.offsets[row.addressID+1] {
			return errors.New("snapshots: V8 address posting count changed between validation passes")
		}
		expectedAddress.rows[addressCursor] = i
		addressCounts[row.addressID]++
		for position, topicID := range row.topicIDs {
			if topicID >= expectedUnifiedTopics.keyCount {
				return errors.New("snapshots: V8 topic dictionary changed between validation passes")
			}
			if position < 4 {
				c := unifiedTopicCursors4[topicID][position]
				if c >= expectedUnifiedTopics.ends4[topicID][position] {
					return errors.New("snapshots: V8 topic posting count changed between validation passes")
				}
				expectedUnifiedTopics.rows[c] = i
				unifiedTopicCursors4[topicID][position]++
			} else {
				k := eventLogV6UnifiedTopicPosKey{topicID: topicID, pos: uint64(position)}
				rng, ok := expectedUnifiedTopics.extraRanges[k]
				c := unifiedTopicExtraCursors[k]
				if !ok || c >= rng[1] {
					return errors.New("snapshots: V8 topic extra posting count changed between validation passes")
				}
				expectedUnifiedTopics.rows[c] = i
				unifiedTopicExtraCursors[k] = c + 1
			}
		}
		if hook := testOnEventLogV3CheckRowHook; hook != nil {
			hook(2, i)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !expectedAddress.filled(addressCounts) {
		return errors.New("snapshots: V8 posting counts changed between validation passes")
	}
	for id := range unifiedTopicCursors4 {
		if unifiedTopicCursors4[id] != expectedUnifiedTopics.ends4[id] {
			return errors.New("snapshots: V8 topic posting counts changed between validation passes")
		}
	}
	for k, rng := range expectedUnifiedTopics.extraRanges {
		if unifiedTopicExtraCursors[k] != rng[1] {
			return errors.New("snapshots: V8 topic extra posting counts changed between validation passes")
		}
	}
	postingFillDuration := time.Since(postingFillStarted)
	lookupStarted := time.Now()
	if err := checkEventLogLookupV5AddressPostingsContext(ctx, file, header.v3.addressIndexOffset, header.v3.addressIndexLength, size, header.rowCount, expectedAddress); err != nil {
		return fmt.Errorf("snapshots: V8 event log %q: %w", ref.Path, err)
	}
	if err := checkEventLogLookupV5UnifiedTopicPostingsContext(ctx, file, header.v3.topicIndexOffset, header.v3.topicIndexLength, size, header.rowCount, expectedUnifiedTopics); err != nil {
		return fmt.Errorf("snapshots: V8 event log %q: %w", ref.Path, err)
	}
	recordEventLogV4Validation(header.rowCount, size, time.Since(validationStarted), semanticDuration, postingFillDuration, time.Since(lookupStarted))
	return nil
}

func recordEventLogV4Validation(rows, bytes uint64, total, semantic, postingFill, lookup time.Duration) {
	eventLogV4ValidationRunsCounter.Inc(1)
	eventLogV4ValidationRowsCounter.Inc(coldSnapshotUintGauge(rows))
	eventLogV4ValidationBytesCounter.Inc(coldSnapshotUintGauge(bytes))
	eventLogV4ValidationNanosCounter.Inc(total.Nanoseconds())
	eventLogV4ValidationSemanticCounter.Inc(semantic.Nanoseconds())
	eventLogV4ValidationPostingFillCounter.Inc(postingFill.Nanoseconds())
	eventLogV4ValidationLookupCounter.Inc(lookup.Nanoseconds())
}

func readEventLogV4BlockNumbers(file io.ReaderAt, reader *eventLogV3Reader, ref SegmentRef) ([]uint64, error) {
	if reader.blockCount > uint64(math.MaxInt) {
		return nil, errors.New("snapshots: V8 block dictionary exceeds platform limits")
	}
	rawLength, overflow := checkedMul(reader.blockCount, 8+common.HashLength)
	if overflow || rawLength > uint64(math.MaxInt) {
		return nil, errors.New("snapshots: V8 block dictionary length overflow")
	}
	raw, err := readEventLogPayloadAt(file, reader.header.blockDictOffset+8, rawLength, reader.header.blockDictOffset+reader.header.blockDictLength)
	if err != nil {
		return nil, err
	}
	numbers := make([]uint64, int(reader.blockCount))
	entrySize := 8 + common.HashLength
	var zeroHash common.Hash
	for i := range numbers {
		numbers[i] = binary.BigEndian.Uint64(raw[i*entrySize : i*entrySize+8])
		if numbers[i] < ref.FromTxNum || numbers[i] > ref.ToTxNum {
			return nil, errors.New("snapshots: V8 block dictionary entry outside segment")
		}
		if i > 0 && numbers[i] <= numbers[i-1] {
			return nil, errors.New("snapshots: V8 block dictionary is not strictly ordered")
		}
		if bytes.Equal(raw[i*entrySize+8:(i+1)*entrySize], zeroHash[:]) {
			return nil, fmt.Errorf("snapshots: V8 block dictionary entry %d (block %d) has zero block hash", i, numbers[i])
		}
	}
	return numbers, nil
}

type eventLogV4PayloadVerifier struct {
	file       io.ReaderAt
	reader     *eventLogV3Reader
	loaded     bool
	frameIndex uint64
	frame      eventLogV3Frame
	compBuf    []byte
	decodedBuf []byte
	decoded    []byte
	nextOffset uint64
	rows       uint64
}

func readEventLogPayloadInto(file io.ReaderAt, offset, length, maxEnd uint64, dst []byte) ([]byte, error) {
	end, overflow := checkedAdd(offset, length)
	if overflow || end > maxEnd {
		return nil, fmt.Errorf("snapshots: event log payload [%d,%d] exceeds segment bound %d", offset, end, maxEnd)
	}
	if length > math.MaxInt {
		return nil, fmt.Errorf("snapshots: event log payload length %d overflows int", length)
	}
	n := int(length)
	var raw []byte
	if cap(dst) >= n {
		raw = dst[:n]
	} else {
		raw = make([]byte, n)
	}
	if _, err := file.ReadAt(raw, int64(offset)); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return raw, nil
}

func (v *eventLogV4PayloadVerifier) verify(rowIndex uint64, row eventLogV3Row) error {
	if !v.loaded || row.payloadFrame != v.frameIndex {
		if err := v.finishFrame(); err != nil {
			return err
		}
		if cap(v.decodedBuf) > 4<<20 {
			v.decodedBuf = nil
		}
		v.decoded = nil
		expectedFrame := uint64(0)
		if v.loaded {
			expectedFrame = v.frameIndex + 1
		}
		if row.payloadFrame != expectedFrame {
			return errors.New("snapshots: V8 payload frame sequence is not contiguous")
		}
		frame, err := readEventLogV3FrameAt(v.file, v.reader.header.payloadDirOffset, row.payloadFrame, v.reader.payloadFrames)
		if err != nil {
			return err
		}
		compressed, err := readEventLogPayloadInto(v.file, frame.dataOff, uint64(frame.dataLen), v.reader.header.payloadDataOffset+v.reader.header.payloadDataLength, v.compBuf)
		if err != nil {
			return err
		}
		if cap(compressed) <= 4<<20 {
			v.compBuf = compressed
		} else {
			v.compBuf = nil
		}
		_, decoder, err := cbCodec()
		if err != nil {
			return err
		}
		rawLen := int(frame.rawLen)
		if uint64(rawLen) != uint64(frame.rawLen) || rawLen < 0 {
			return errors.New("snapshots: V8 payload frame raw length overflows int")
		}
		var decDst []byte
		if rawLen > 0 {
			if cap(v.decodedBuf) < rawLen {
				v.decodedBuf = make([]byte, 0, rawLen)
			}
			// Enforce exact rawLen cap while preserving v.decodedBuf's full owning capacity.
			decDst = v.decodedBuf[:0:rawLen]
		}
		decoded, err := decoder.DecodeAll(compressed, decDst)
		if err != nil {
			return err
		}
		if len(decoded) != rawLen || crc32.ChecksumIEEE(decoded) != frame.checksum {
			return errors.New("snapshots: V8 payload frame content mismatch")
		}
		if frame.firstRow != rowIndex {
			return errors.New("snapshots: V8 payload frame first row mismatch")
		}
		v.loaded, v.frameIndex, v.frame, v.decoded = true, row.payloadFrame, frame, decoded
		v.nextOffset, v.rows = 0, 0
	}
	if rowIndex != v.frame.firstRow+v.rows || v.rows >= uint64(v.frame.rowCount) {
		return errors.New("snapshots: V8 payload frame row coverage mismatch")
	}
	if row.payloadOffset != v.nextOffset {
		return errors.New("snapshots: V8 payload slices are not contiguous")
	}
	end, overflow := checkedAdd(row.payloadOffset, row.payloadLength)
	if overflow || end > uint64(len(v.decoded)) {
		return errors.New("snapshots: V8 payload slice outside frame")
	}
	if err := validateEventLogV8Payload(v.decoded[row.payloadOffset:end]); err != nil {
		return err
	}
	v.nextOffset, v.rows = end, v.rows+1
	return nil
}

func (v *eventLogV4PayloadVerifier) finishFrame() error {
	if !v.loaded {
		return nil
	}
	if v.rows != uint64(v.frame.rowCount) || v.nextOffset != uint64(len(v.decoded)) {
		return errors.New("snapshots: V8 payload frame is not exactly covered by rows")
	}
	return nil
}

func (v *eventLogV4PayloadVerifier) finish() error {
	if err := v.finishFrame(); err != nil {
		return err
	}
	if v.reader.header.rowCount == 0 {
		if v.loaded {
			return errors.New("snapshots: V8 empty segment has payload data")
		}
		return nil
	}
	if !v.loaded || v.frameIndex+1 != v.reader.payloadFrames {
		return errors.New("snapshots: V8 payload frames are not exactly covered")
	}
	return nil
}

type eventLogV4ExpectedPostings struct {
	offsets []uint64
	rows    []uint64
}

func (p eventLogV4ExpectedPostings) keyCount() uint64 {
	if len(p.offsets) == 0 {
		return 0
	}
	return uint64(len(p.offsets) - 1)
}

func (p eventLogV4ExpectedPostings) rowsFor(id uint64) []uint64 {
	return p.rows[p.offsets[id]:p.offsets[id+1]]
}

func (p eventLogV4ExpectedPostings) filled(cursors []uint64) bool {
	if uint64(len(cursors)) != p.keyCount() {
		return false
	}
	for i, cursor := range cursors {
		if cursor != p.offsets[i+1] {
			return false
		}
	}
	return true
}

func allocateEventLogV4Postings(counts []uint64) (eventLogV4ExpectedPostings, error) {
	var total uint64
	offsets := make([]uint64, len(counts)+1)
	for i, count := range counts {
		offsets[i] = total
		var overflow bool
		total, overflow = checkedAdd(total, count)
		if overflow {
			return eventLogV4ExpectedPostings{}, errors.New("snapshots: V8 posting count overflow")
		}
		counts[i] = offsets[i]
	}
	offsets[len(counts)] = total
	if total > uint64(math.MaxInt) {
		return eventLogV4ExpectedPostings{}, errors.New("snapshots: V8 postings exceed platform limits")
	}
	return eventLogV4ExpectedPostings{offsets: offsets, rows: make([]uint64, int(total))}, nil
}

type eventLogV4ValidationPostingSource struct {
	source io.Reader
}

func (r *eventLogV4ValidationPostingSource) Read(p []byte) (int, error) {
	n, err := r.source.Read(p)
	eventLogV4ValidationPostingReadCounter.Inc(1)
	if n > 0 {
		eventLogV4ValidationPostingByteCounter.Inc(int64(n))
	}
	return n, err
}

func consumeEventLogV4LookupUvarint(raw []byte, cursor *int) (uint64, error) {
	if *cursor >= len(raw) {
		return 0, io.ErrUnexpectedEOF
	}
	value, width := binary.Uvarint(raw[*cursor:])
	if width == 0 {
		return 0, io.ErrUnexpectedEOF
	}
	if width < 0 {
		return 0, errors.New("snapshots: event-log compact lookup uvarint overflows")
	}
	*cursor += width
	return value, nil
}

func checkEventLogV4PostingRows(reader io.Reader, postingLen uint64, checksum uint32, maxRows uint64, want []uint64, scratch *[]byte) error {
	return checkEventLogV4PostingRowsContext(context.Background(), reader, postingLen, checksum, maxRows, want, scratch)
}

func checkEventLogV4PostingRowsContext(ctx context.Context, reader io.Reader, postingLen uint64, checksum uint32, maxRows uint64, want []uint64, scratch *[]byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if postingLen > uint64(math.MaxInt) {
		return errors.New("posting stream exceeds platform limits")
	}
	if cap(*scratch) < int(postingLen) {
		*scratch = make([]byte, int(postingLen))
	}
	raw := (*scratch)[:int(postingLen)]
	if _, err := io.ReadFull(contextReader{ctx: ctx, r: reader}, raw); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if crc32.ChecksumIEEE(raw) != checksum {
		return errors.New("posting checksum mismatch")
	}
	cursor := 0
	var previous uint64
	for i, expectedRow := range want {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		value, err := consumeEventLogV4LookupUvarint(raw, &cursor)
		if err != nil {
			return err
		}
		if i > 0 {
			if value == 0 || math.MaxUint64-previous < value {
				return errors.New("posting delta invalid")
			}
			value += previous
		}
		if value >= maxRows {
			return errors.New("posting row outside segment")
		}
		if value != expectedRow {
			return fmt.Errorf("posting row %d is %d, want %d", i, value, expectedRow)
		}
		previous = value
	}
	if cursor != len(raw) {
		return errors.New("posting stream has trailing bytes")
	}
	return nil
}

func readAllEventLogV3Lookup(file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64) (map[string][]uint64, error) {
	return readAllEventLogV3LookupContext(context.Background(), file, offset, length, size, keySize, maxRows)
}

func readAllEventLogV3LookupContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64) (map[string][]uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return nil, err
	}
	switch format {
	case eventLogLookupV5Format:
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readAllEventLogLookupV5Context(ctx, file, offset, length, size, physKeySize, unified, maxRows)
	case eventLogLookupV4Format:
		return readAllEventLogLookupV4Context(ctx, file, offset, length, size, keySize, maxRows)
	default:
		return nil, fmt.Errorf("snapshots: unsupported event-log lookup format %d", format)
	}
}

func readEventLogV3LookupKeys(file io.ReaderAt, offset, length, size uint64, keySize int) ([][]byte, error) {
	return readEventLogV3LookupKeysContext(context.Background(), file, offset, length, size, keySize)
}

func readEventLogV3LookupKeysContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, keySize int) ([][]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return nil, err
	}
	switch format {
	case eventLogLookupV5Format:
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readEventLogLookupV5KeysContext(ctx, file, offset, length, size, physKeySize, unified)
	case eventLogLookupV4Format:
		return readEventLogLookupV4KeysContext(ctx, file, offset, length, size, keySize)
	default:
		return nil, fmt.Errorf("snapshots: unsupported event-log lookup format %d", format)
	}
}
