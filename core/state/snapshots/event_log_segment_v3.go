package snapshots

import (
	"bufio"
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

// V4 removes address and topic bytes from each protobuf payload. The row keeps
// ordered topic dictionary IDs, while the compact lookup doubles as the topic
// dictionary. The external event-log-index uses the same checksummed compact
// lookup encoding.
const (
	eventLogV3HeaderSize       = 176
	eventLogV3RowFrameRows     = 256
	eventLogV5RowFrameRows     = 512
	eventLogV5FrameStoredRaw   = uint32(1 << 31)
	eventLogV3PayloadTarget    = 32 << 10
	eventLogV3FrameDirEntry    = 32
	eventLogV3LookupHeaderSize = 16
	eventLogV3LookupFrameRows  = 1024
	eventLogV3LookupFrameEntry = 32
	eventLogV3LookupKeyTail    = 28

	// The compact lookup keeps the V3 outer segment format while replacing the
	// fixed key and per-1024-posting directories with front-coded key blocks and
	// one delta-varint stream per key. Fresh-genesis readers require the v3
	// marker, whose header and directory entries are checksummed.
	eventLogV3LookupV2HeaderSize = 64
	eventLogV3LookupV2BlockKeys  = 128
	eventLogV3LookupV2BlockTail  = 28
	eventLogV3LookupV2StoredRaw  = uint32(1 << 31)
)

var eventLogV3LookupV2Magic = [8]byte{'g', 't', 'e', 'v', 'l', 'i', '3', '\n'}

// A regenerated protobuf with new known fields must keep those fields. The
// current three-field schema can project without cloning dictionary/payload
// bytes; otherwise retain the original generic projection as the oracle.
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
	eventLogV3TxCacheSlots      = 256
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

type eventLogV3TxCacheSlot struct {
	txID   uint64
	txHash common.Hash
	valid  bool
}

type eventLogV3Reader struct {
	version              uint32
	header               eventLogV3Header
	rowFrameCount        uint64
	payloadFrames        uint64
	blockCount           uint64
	txCount              uint64
	addressCount         uint64
	topicCount           uint64
	cacheRowIndex        map[uint64]int
	cacheRowSlots        []eventLogV3RowCacheSlot
	cacheRowHand         int
	rowInflight          map[uint64]*eventLogV3RowInflight
	cachePayloadIndex    map[uint64]int
	cachePayloadSlots    []eventLogV3PayloadCacheSlot
	cachePayloadHand     int
	payloadInflight      map[uint64]*eventLogV3PayloadInflight
	cacheBlocks          [eventLogV3BlockCacheSlots]eventLogV3BlockCacheSlot
	cacheTxs             [eventLogV3TxCacheSlots]eventLogV3TxCacheSlot
	cacheAddressIndex    map[uint64]int
	cacheAddressSlots    []eventLogV3AddressCacheSlot
	cacheAddressHand     int
	addressInflight      map[uint64]*eventLogV3AddressInflight
	addressLookupVersion int
	addressLookupV3      eventLogV3LookupV2Header
	addressLookupV4      eventLogLookupV4Header
	addressLookupV5      eventLogLookupV5Header
	topicLookupVersion   int
	topicLookup          eventLogV3LookupV2Header
	topicLookupV4        eventLogLookupV4Header
	topicLookupV5        eventLogLookupV5Header
	topicBlockKeys       uint32
	cacheTopicIndex      map[uint64]int
	cacheTopicSlots      []eventLogV4TopicCacheSlot
	cacheTopicHand       int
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

type eventLogV3LookupBuild struct {
	keySize uint64
	keys    []eventLogV3LookupKey
	frames  []eventLogV3LookupFrame
	data    *os.File
	name    string
	dataLen uint64
	keyData *os.File
	keyName string
	keyLen  uint64
	blocks  []eventLogV3LookupV2Block
}

type eventLogV3LookupV2Block struct {
	firstKey []byte
	dataOff  uint64
	dataLen  uint32
	rawLen   uint32
	checksum uint32
	keyCount uint32
	entryCRC uint32
}

type eventLogV3LookupV2Header struct {
	keySize, blockKeys      uint32
	keyCount, blockCount    uint64
	blockDirLen, keyDataLen uint64
	postingDataLen          uint64
}

type eventLogV3LookupV2Record struct {
	key          []byte
	postingOff   uint64
	postingLen   uint64
	postingCount uint64
	checksum     uint32
}

type eventLogV3ChainReader struct {
	chain      *rawdb.ChainDB
	identities *eventLogChainIdentityCache
}

func (r eventLogV3ChainReader) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if r.chain == nil {
		return false, errors.New("snapshots: nil V3 event-log chain database")
	}
	return toBlock >= fromBlock, nil
}

func (r eventLogV3ChainReader) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if r.chain == nil {
		return errors.New("snapshots: nil V3 event-log chain database")
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: V4 chain event-log range [%d,%d] is inverted", fromBlock, toBlock)
	}
	for blockNum := fromBlock; ; blockNum++ {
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

func BuildEventLogV4SegmentFromChain(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return buildEventLogVersionSegmentFromChainWithScope(chain, dir, relPath, fromBlock, toBlock, EventLogSegmentV4Version, nil)
}

func buildEventLogV4SegmentFromChainWithScope(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64, ownerScope *pendingOutputScope) (SegmentRef, error) {
	return buildEventLogVersionSegmentFromChainWithScope(chain, dir, relPath, fromBlock, toBlock, EventLogSegmentV4Version, ownerScope)
}

func BuildEventLogV5SegmentFromChain(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return buildEventLogVersionSegmentFromChainWithScope(chain, dir, relPath, fromBlock, toBlock, EventLogSegmentV5Version, nil)
}

func BuildEventLogV6SegmentFromChain(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return buildEventLogVersionSegmentFromChainWithScope(chain, dir, relPath, fromBlock, toBlock, EventLogSegmentV6Version, nil)
}

// buildEventLogVersionSegmentFromChainWithScope owns a temporary
// pendingOutputScope at the outer chain-builder boundary whenever ownerScope is
// nil so newly created content-addressed segments remain pinned and slot-backed
// through CheckEventLogSegment, DB snapshot close, AND final terminal source-hash
// revalidation, reclaiming newly created outputs on every unsuccessful return.
func buildEventLogVersionSegmentFromChainWithScope(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64, version uint32, ownerScope *pendingOutputScope) (SegmentRef, error) {
	if chain == nil {
		return SegmentRef{}, errors.New("snapshots: nil chain database")
	}
	installScope := ownerScope
	var tempScope *pendingOutputScope
	succeeded := false
	if installScope == nil {
		tempScope = newPendingOutputScope(dir)
		installScope = tempScope
		defer func() {
			if succeeded {
				tempScope.Release()
				return
			}
			reclaimUnreferencedBuiltOutputs(dir, nil, tempScope.ReleaseForCleanup()...)
		}()
	}
	ref, err := buildAnchoredEventLogFromChain(chain, toBlock, func() (SegmentRef, error) {
		return buildEventLogVersionChainReplayWithScope(chain, dir, relPath, fromBlock, toBlock, version, installScope)
	})
	if err != nil {
		return SegmentRef{}, err
	}
	succeeded = true
	return ref, nil
}

type EventLogV4PhysicalStats struct {
	HeaderBytes             uint64 `json:"headerBytes"`
	BlockDictionaryBytes    uint64 `json:"blockDictionaryBytes"`
	TxDictionaryBytes       uint64 `json:"txDictionaryBytes"`
	RowDirectoryBytes       uint64 `json:"rowDirectoryBytes"`
	RowDeltaBytes           uint64 `json:"rowDeltaBytes"`
	PayloadDirectoryBytes   uint64 `json:"payloadDirectoryBytes"`
	PayloadCompressedBytes  uint64 `json:"payloadCompressedBytes"`
	AddressLookupBytes      uint64 `json:"addressLookupBytes"`
	TopicLookupBytes        uint64 `json:"topicLookupBytes"`
	TotalBytes              uint64 `json:"totalBytes"`
	MaxRowFrameReadBytes    uint64 `json:"maxRowFrameReadBytes"`
	MaxPayloadFrameRead     uint64 `json:"maxPayloadFrameReadBytes"`
	MaxPointReadBytes       uint64 `json:"maxPointReadBytes"`
	MaxPointDecompressBytes uint64 `json:"maxPointDecompressBytes"`
	MaxAddressLookupRead    uint64 `json:"maxAddressLookupReadBytes"`
	MaxTopicLookupRead      uint64 `json:"maxTopicLookupReadBytes"`
	MaxFilterLookupRead     uint64 `json:"maxFilterLookupReadBytes"`
}

func InspectEventLogV4Physical(dir string, ref SegmentRef) (EventLogV4PhysicalStats, error) {
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		return EventLogV4PhysicalStats{}, err
	}
	defer seg.Close()
	if !isEventLogCompactSegmentVersion(seg.header.version) {
		return EventLogV4PhysicalStats{}, fmt.Errorf("snapshots: event log %q is version %d, want V4 or V5", ref.Path, seg.header.version)
	}
	h := seg.v3.header
	out := EventLogV4PhysicalStats{
		HeaderBytes: eventLogV3HeaderSize, BlockDictionaryBytes: h.blockDictLength, TxDictionaryBytes: h.txDictLength,
		RowDirectoryBytes: h.rowDirLength, RowDeltaBytes: h.rowDataLength, PayloadDirectoryBytes: h.payloadDirLength,
		PayloadCompressedBytes: h.payloadDataLength, AddressLookupBytes: h.addressIndexLength, TopicLookupBytes: h.topicIndexLength, TotalBytes: seg.size,
	}
	for i := uint64(0); i < seg.v3.rowFrameCount; i++ {
		frame, err := readEventLogV3FrameAt(seg.file, h.rowDirOffset, i, seg.v3.rowFrameCount)
		if err != nil {
			return EventLogV4PhysicalStats{}, err
		}
		storedLen := frame.dataLen
		if seg.header.version >= EventLogSegmentV5Version {
			storedLen &^= eventLogV5FrameStoredRaw
		}
		out.MaxRowFrameReadBytes = max(out.MaxRowFrameReadBytes, uint64(storedLen))
	}
	for i := uint64(0); i < seg.v3.payloadFrames; i++ {
		frame, err := readEventLogV3FrameAt(seg.file, h.payloadDirOffset, i, seg.v3.payloadFrames)
		if err != nil {
			return EventLogV4PhysicalStats{}, err
		}
		out.MaxPayloadFrameRead = max(out.MaxPayloadFrameRead, uint64(frame.dataLen))
		out.MaxPointDecompressBytes = max(out.MaxPointDecompressBytes, uint64(frame.rawLen))
	}
	// One row frame and one payload frame plus their directory entries and
	// direct block/tx/address dictionary reads. Filesystem block amplification
	// is intentionally not guessed here.
	addressDictionaryRead, err := maxEventLogV3LookupKeyAtRead(seg.file, h.addressIndexOffset, h.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	if err != nil {
		return EventLogV4PhysicalStats{}, err
	}
	txDictRead := uint64(common.HashLength)
	if seg.header.version == EventLogSegmentV8Version {
		txDictRead = 0
	}
	out.MaxPointReadBytes = eventLogV3FrameDirEntry + out.MaxRowFrameReadBytes + (8 + common.HashLength) + txDictRead + addressDictionaryRead + eventLogV3FrameDirEntry + out.MaxPayloadFrameRead
	out.MaxAddressLookupRead, err = maxEventLogV3LookupRead(seg.file, h.addressIndexOffset, h.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	if err != nil {
		return EventLogV4PhysicalStats{}, err
	}
	out.MaxTopicLookupRead, err = maxEventLogV3LookupRead(seg.file, h.topicIndexOffset, h.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
	if err != nil {
		return EventLogV4PhysicalStats{}, err
	}
	out.MaxFilterLookupRead = max(out.MaxAddressLookupRead, out.MaxTopicLookupRead)
	return out, nil
}

func maxEventLogV3LookupKeyAtRead(file io.ReaderAt, offset, length, size uint64, keySize int) (uint64, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return 0, err
	}
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return maxEventLogLookupV5KeyAtRead(file, offset, length, size, physKeySize, unified)
	}
	if format == eventLogLookupV4Format {
		return maxEventLogLookupV4KeyAtRead(file, offset, length, size, keySize)
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return 0, err
	}
	entrySize := uint64(keySize + eventLogV3LookupV2BlockTail)
	var maximum uint64
	for i := uint64(0); i < h.blockCount; i++ {
		block, err := readEventLogV3LookupV2Block(file, offset, h, i)
		if err != nil {
			return 0, err
		}
		maximum = max(maximum, entrySize+uint64(block.dataLen&^eventLogV3LookupV2StoredRaw))
	}
	return maximum, nil
}

func maxEventLogV3LookupRead(file io.ReaderAt, offset, length, size uint64, keySize int) (uint64, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return 0, err
	}
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return maxEventLogLookupV5Read(file, offset, length, size, physKeySize, unified)
	}
	if format == eventLogLookupV4Format {
		return maxEventLogLookupV4Read(file, offset, length, size, keySize)
	}
	return maxEventLogV3LookupV2Read(file, offset, length, size, keySize)
}

func maxEventLogV3LookupV2Read(file io.ReaderAt, offset, length, size uint64, keySize int) (uint64, error) {
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return 0, err
	}
	entrySize := uint64(keySize + eventLogV3LookupV2BlockTail)
	var searchReads uint64
	for n := h.blockCount; n > 0; n >>= 1 {
		searchReads += entrySize
	}
	var maximum uint64
	for i := uint64(0); i < h.blockCount; i++ {
		block, err := readEventLogV3LookupV2Block(file, offset, h, i)
		if err != nil {
			return 0, err
		}
		records, storedBytes, err := readEventLogV3LookupV2Records(file, offset, length, h, block)
		if err != nil {
			return 0, err
		}
		for _, record := range records {
			maximum = max(maximum, searchReads+entrySize+storedBytes+record.postingLen)
		}
	}
	return maximum, nil
}

func (b *eventLogV3LookupBuild) close() {
	if b == nil {
		return
	}
	if b.data != nil {
		_ = b.data.Close()
	}
	if b.name != "" {
		_ = os.Remove(b.name)
	}
	if b.keyData != nil {
		_ = b.keyData.Close()
	}
	if b.keyName != "" {
		_ = os.Remove(b.keyName)
	}
}

func (b *eventLogV3LookupBuild) length() uint64 {
	if b.keyData != nil {
		return eventLogV3LookupV2HeaderSize + uint64(len(b.blocks))*(b.keySize+eventLogV3LookupV2BlockTail) + b.keyLen + b.dataLen
	}
	return eventLogV3LookupHeaderSize + uint64(len(b.keys))*(b.keySize+eventLogV3LookupKeyTail) + uint64(len(b.frames))*eventLogV3LookupFrameEntry + b.dataLen
}

type eventLogLookupAny interface {
	close()
	length() uint64
}

func buildEventLogV5PairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, EventLogSegmentV5Version, workers, nil)
}

func buildEventLogV6PairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, EventLogSegmentV6Version, workers, nil)
}

func buildEventLogCompactPairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, version uint32, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, version, workers, nil)
}

func buildEventLogCompactPairFromReaderWorkersWithScope(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, version uint32, workers int, ownerScope *pendingOutputScope) (SegmentRef, SegmentRef, error) {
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
	eventRef, addressKeys, topicKeys, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, EventLogSegmentPath(fromBlock, toBlock), fromBlock, toBlock, version, workers, installScope)
	if err != nil {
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

// BuildEventLogV4SegmentFromReader rewrites a continuously covered immutable
// range without opening chaindata. It performs two passes over the pinned
// reader so large protobuf payloads are never retained in memory.
func BuildEventLogV4SegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return buildEventLogV4SegmentFromReaderWorkers(reader, dir, relPath, fromBlock, toBlock, eventLogPayloadWorkers())
}

// BuildEventLogV5SegmentFromReader writes a compressed-row, compact-lookup V5
// segment without opening chaindata.
func BuildEventLogV5SegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeys(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV5Version, eventLogPayloadWorkers())
	return ref, err
}

// BuildEventLogV6SegmentFromReader writes a V6 event-log segment with Lookup V5
// (unified 32-byte topic dictionary + Zstd-framed/chunked postings).
func BuildEventLogV6SegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeys(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV6Version, eventLogPayloadWorkers())
	return ref, err
}

func buildEventLogVersionFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, version uint32) (SegmentRef, error) {
	return buildEventLogVersionFromReaderWithScope(reader, dir, relPath, fromBlock, toBlock, version, nil)
}

func buildEventLogVersionFromReaderWithScope(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, version uint32, ownerScope *pendingOutputScope) (SegmentRef, error) {
	switch version {
	case EventLogSegmentV8Version:
		ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV8Version, eventLogPayloadWorkers(), ownerScope)
		return ref, err
	case EventLogSegmentV7Version:
		ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV7Version, eventLogPayloadWorkers(), ownerScope)
		return ref, err
	case EventLogSegmentV6Version:
		ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV6Version, eventLogPayloadWorkers(), ownerScope)
		return ref, err
	case EventLogSegmentV5Version:
		ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV5Version, eventLogPayloadWorkers(), ownerScope)
		return ref, err
	default:
		ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV4Version, eventLogPayloadWorkers(), ownerScope)
		return ref, err
	}
}

func buildEventLogV4SegmentFromReaderWithScope(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, ownerScope *pendingOutputScope) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV4Version, eventLogPayloadWorkers(), ownerScope)
	return ref, err
}

func buildEventLogV4SegmentFromReaderWorkers(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, workers int) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV4Version, workers, nil)
	return ref, err
}

func buildEventLogCompactSegmentWithKeys(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, version uint32, workers int) (SegmentRef, []string, []string, error) {
	return buildEventLogCompactSegmentWithKeysAndScope(reader, dir, relPath, fromBlock, toBlock, version, workers, nil)
}

func buildEventLogCompactSegmentWithKeysAndScope(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, version uint32, workers int, ownerScope *pendingOutputScope) (SegmentRef, []string, []string, error) {
	if !isEventLogCompactSegmentVersion(version) {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: unsupported compact event-log version %d", version)
	}
	if reader == nil {
		return SegmentRef{}, nil, nil, errors.New("snapshots: nil V3 event log reader")
	}
	if dir == "" {
		return SegmentRef{}, nil, nil, errors.New("snapshots: V4 event log directory is empty")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: V4 event log range [%d,%d] is inverted", fromBlock, toBlock)
	}
	covered, err := reader.EventLogRangeCovered(fromBlock, toBlock)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	if !covered {
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: V4 event log reader does not cover [%d,%d]", fromBlock, toBlock)
	}
	if relPath == "" {
		relPath = EventLogSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLog, FromTxNum: fromBlock, ToTxNum: toBlock, Path: filepath.ToSlash(relPath)}
	if err := validateSegmentRef(ref); err != nil {
		return SegmentRef{}, nil, nil, err
	}

	blocks, txHashes, addresses, topics, rowCount, err := scanEventLogV3DictionariesWithVersion(reader, fromBlock, toBlock, version)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	blockIDs := make(map[uint64]uint64, len(blocks))
	for i, block := range blocks {
		blockIDs[block.number] = uint64(i)
	}
	addressKeys := make([]string, 0, len(addresses))
	for key := range addresses {
		addressKeys = append(addressKeys, key)
	}
	sort.Strings(addressKeys)
	addressIDs := make(map[string]uint64, len(addressKeys))
	for i, key := range addressKeys {
		addressIDs[key] = uint64(i)
	}
	topicKeys := make([]string, 0, len(topics))
	for key := range topics {
		topicKeys = append(topicKeys, key)
	}
	sort.Strings(topicKeys)
	var topicIDs map[string]uint64
	var topicValueKeys []string
	if version >= EventLogSegmentV6Version {
		seenHashes := make(map[string]struct{}, len(topicKeys))
		topicValueKeys = make([]string, 0, len(topicKeys))
		for _, key := range topicKeys {
			hashKey := key[8:]
			if _, ok := seenHashes[hashKey]; !ok {
				seenHashes[hashKey] = struct{}{}
				topicValueKeys = append(topicValueKeys, hashKey)
			}
		}
		sort.Strings(topicValueKeys)
		topicIDs = make(map[string]uint64, len(topicValueKeys))
		for i, hashKey := range topicValueKeys {
			topicIDs[hashKey] = uint64(i)
		}
	} else {
		topicIDs = make(map[string]uint64, len(topicKeys))
		for i, key := range topicKeys {
			topicIDs[key] = uint64(i)
		}
	}

	leafDir := filepath.Join(dir, filepath.Dir(ref.Path))
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		return SegmentRef{}, nil, nil, err
	}
	rowData, rowName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v3-row")
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer func() { _ = rowData.Close(); _ = os.Remove(rowName) }()
	payloadData, payloadName, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v3-payload")
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	defer func() { _ = payloadData.Close(); _ = os.Remove(payloadName) }()

	rowFrameRows := uint64(eventLogV3RowFrameRows)
	payloadTarget := uint64(eventLogV3PayloadTarget)
	switch {
	case version == EventLogSegmentV7Version || version == EventLogSegmentV8Version:
		rowFrameRows = eventLogV7RowFrameRows
		payloadTarget = eventLogV7PayloadTarget
	case version >= EventLogSegmentV5Version:
		rowFrameRows = eventLogV5RowFrameRows
	}
	rowFrames, payloadFrames, addressPostings, topicPostings, err := writeEventLogV3FramesWithVersion(reader, fromBlock, toBlock, rowCount, version, rowFrameRows, blocks, blockIDs, txHashes, addressIDs, topicIDs, addresses, topics, rowData, payloadData, workers)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	var addressLookup, topicLookup eventLogLookupAny
	switch version {
	case EventLogSegmentV6Version, EventLogSegmentV7Version, EventLogSegmentV8Version:
		addressLookup, err = buildEventLogLookupV5(leafDir, "event-log-v6-address", eventLogAddressLookupKeySize, addressPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer addressLookup.close()
		topicLookup, err = buildEventLogLookupV5UnifiedTopics(leafDir, "event-log-v6-topic", topicValueKeys, topicPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer topicLookup.close()
	case EventLogSegmentV5Version:
		addressLookup, err = buildEventLogLookupV4(leafDir, "event-log-v5-address", eventLogAddressLookupKeySize, addressPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer addressLookup.close()
		topicLookup, err = buildEventLogLookupV4(leafDir, "event-log-v5-topic", eventLogTopicLookupKeySize, topicPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer topicLookup.close()
	default:
		addressLookup, err = buildEventLogV3Lookup(leafDir, "event-log-v3-address", eventLogAddressLookupKeySize, addressPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer addressLookup.close()
		topicLookup, err = buildEventLogV3Lookup(leafDir, "event-log-v3-topic", eventLogTopicLookupKeySize, topicPostings)
		if err != nil {
			return SegmentRef{}, nil, nil, err
		}
		defer topicLookup.close()
	}

	blockDictLength := uint64(8 + len(blocks)*(8+common.HashLength))
	txDictLength := uint64(8 + len(txHashes)*common.HashLength)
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
	h := eventLogV3Header{fromBlock: fromBlock, toBlock: toBlock, rowCount: rowCount, rowFrameRows: rowFrameRows, payloadTarget: payloadTarget}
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
	if err := writeEventLogV3FileWithVersion(finalTmp, version, h, blocks, txHashes, rowFrames, rowData, payloadFrames, payloadData, addressLookup, topicLookup); err != nil {
		return SegmentRef{}, nil, nil, err
	}
	size, checksum, err := closeAndHashStateDomainChangeBinaryTemp(finalTmp, finalName)
	if err != nil {
		return SegmentRef{}, nil, nil, err
	}
	finalTmp = nil
	finalRel := filepath.ToSlash(contentAddressedSnapshotPath(ref.Path, checksum))
	// Keep standalone construction under a temporary pendingOutputScope through
	// CheckEventLogSegment so its abandoned-output slot reservation and
	// ownership pin transfer atomically into cleanup on any post-install
	// validation failure without opening a capacity or eviction gap.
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
		return SegmentRef{}, nil, nil, fmt.Errorf("snapshots: verify newly written V%d event log: %w", version, err)
	}
	validated = true
	return ref, addressKeys, topicKeys, nil
}

var testBeforeStandaloneEventLogCheckHook func(dir, relPath string) error

func scanEventLogV3Dictionaries(reader rawdb.EventLogReader, fromBlock, toBlock uint64) ([]eventLogV3Block, []common.Hash, map[string]uint64, map[string]uint64, uint64, error) {
	return scanEventLogV3DictionariesWithVersion(reader, fromBlock, toBlock, EventLogSegmentV4Version)
}

func scanEventLogV3DictionariesWithVersion(reader rawdb.EventLogReader, fromBlock, toBlock uint64, version uint32) ([]eventLogV3Block, []common.Hash, map[string]uint64, map[string]uint64, uint64, error) {
	var blocks []eventLogV3Block
	var txHashes []common.Hash
	addresses := make(map[string]uint64)
	topics := make(map[string]uint64)
	var count uint64
	var prev EventLog
	havePrev := false
	blockSeen := make(map[uint64]common.Hash)
	err := iterateEventLogBuildSource(reader, fromBlock, toBlock, version == EventLogSegmentV8Version, func(row EventLog) (bool, error) {
		if err := validateEventLogV3SourceRow(row, fromBlock, toBlock); err != nil {
			return false, err
		}
		if havePrev && compareEventLogEntries(eventLogIndexEntry{blockNum: prev.BlockNum, txIndex: prev.TxIndex, logIndex: prev.LogIndex}, eventLogIndexEntry{blockNum: row.BlockNum, txIndex: row.TxIndex, logIndex: row.LogIndex}) >= 0 {
			return false, fmt.Errorf("snapshots: V4 source rows are not strictly ordered at block=%d tx=%d log=%d", row.BlockNum, row.TxIndex, row.LogIndex)
		}
		if version == EventLogSegmentV8Version && row.BlockHash == (common.Hash{}) {
			return false, fmt.Errorf("snapshots: V8 source block %d has zero block hash", row.BlockNum)
		}
		if hash, ok := blockSeen[row.BlockNum]; ok {
			if hash != row.BlockHash {
				return false, fmt.Errorf("snapshots: V4 source block %d has inconsistent hashes", row.BlockNum)
			}
		} else {
			blockSeen[row.BlockNum] = row.BlockHash
			blocks = append(blocks, eventLogV3Block{number: row.BlockNum, hash: row.BlockHash})
		}
		if version != EventLogSegmentV8Version && (!havePrev || prev.TxHash != row.TxHash) {
			txHashes = append(txHashes, row.TxHash)
		}
		addresses[string(row.Address[:])]++
		for position, rawTopic := range row.Log.GetTopics() {
			var topic common.Hash
			copy(topic[:], rawTopic)
			topics[string(eventLogTopicLookupKey(uint64(position), topic))]++
		}
		prev, havePrev = row, true
		count++
		return true, nil
	})
	return blocks, txHashes, addresses, topics, count, err
}

func validateEventLogV3SourceRow(row EventLog, fromBlock, toBlock uint64) error {
	if row.BlockNum < fromBlock || row.BlockNum > toBlock {
		return fmt.Errorf("snapshots: V4 source row block %d outside [%d,%d]", row.BlockNum, fromBlock, toBlock)
	}
	if row.Log == nil {
		return fmt.Errorf("snapshots: V4 source row block=%d tx=%d log=%d has nil protobuf", row.BlockNum, row.TxIndex, row.LogIndex)
	}
	if eventLogAddress(row.Log.GetAddress()) != row.Address {
		return fmt.Errorf("snapshots: V4 source row block=%d tx=%d log=%d address mismatch", row.BlockNum, row.TxIndex, row.LogIndex)
	}
	for _, topic := range row.Log.GetTopics() {
		if len(topic) != common.HashLength {
			return fmt.Errorf("snapshots: V4 source row block=%d tx=%d log=%d topic length %d", row.BlockNum, row.TxIndex, row.LogIndex, len(topic))
		}
	}
	return nil
}

type eventLogV3PayloadWriter struct {
	file       *os.File
	buf        []byte
	target     int
	betterZstd bool
	frames     []eventLogV3Frame
	rows       uint32
	workers    int
	pipeline   *cdcCompressionPipeline
	pending    []eventLogPayloadPending
	encode     cdcEncodeFunc
}

func (w *eventLogV3PayloadWriter) add(firstRow uint64, raw []byte) (frame, offset uint64, err error) {
	if uint64(len(raw)) > math.MaxUint32 {
		return 0, 0, fmt.Errorf("snapshots: V4 protobuf payload length %d exceeds uint32 frame limit", len(raw))
	}
	target := w.target
	if target <= 0 {
		target = eventLogV3PayloadTarget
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
	compressed := enc.EncodeAll(w.buf, nil)
	if uint64(len(w.buf)) > math.MaxUint32 || uint64(len(compressed)) > math.MaxUint32 {
		return errors.New("snapshots: V4 payload frame exceeds uint32 length limit")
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
	w.rows = 0
	return nil
}

func writeEventLogV3FramesWithVersion(reader rawdb.EventLogReader, fromBlock, toBlock, wantRows uint64, version uint32, rowFrameRows uint64, blocks []eventLogV3Block, blockIDs map[uint64]uint64, txHashes []common.Hash, addressIDs, topicIDs, addressCounts, topicCounts map[string]uint64, rowData, payloadData *os.File, workers int) ([]eventLogV3Frame, []eventLogV3Frame, map[string][]uint64, map[string][]uint64, error) {
	var rowFrames []eventLogV3Frame
	rowBuf := make([]eventLogV3Row, 0, int(rowFrameRows))
	var topicArena []uint64
	payloadTarget := eventLogV3PayloadTarget
	betterZstd := false
	if version == EventLogSegmentV7Version || version == EventLogSegmentV8Version {
		payloadTarget = eventLogV7PayloadTarget
		betterZstd = true
	}
	payload := newEventLogV3PayloadWriterWithOptions(payloadData, workers, payloadTarget, betterZstd)
	defer payload.close()
	addressPostings := make(map[string][]uint64, len(addressCounts))
	topicPostings := make(map[string][]uint64, len(topicCounts))
	// The first pass counts every posting. Allocate a key's exact capacity
	// only when the second pass actually sees it: a changing source may omit
	// a formerly present key, and the old writer omitted it from the lookup.
	var rowIndex uint64
	var txID uint64
	var previousTx common.Hash
	haveTx := false
	flushRows := func() error {
		if len(rowBuf) == 0 {
			return nil
		}
		var raw []byte
		switch version {
		case EventLogSegmentV8Version:
			var encErr error
			raw, encErr = encodeEventLogV8Rows(rowBuf)
			if encErr != nil {
				return encErr
			}
		case EventLogSegmentV7Version:
			var encErr error
			raw, encErr = encodeEventLogV7Rows(rowBuf)
			if encErr != nil {
				return encErr
			}
		default:
			raw = encodeEventLogV3Rows(rowBuf)
		}
		if version >= EventLogSegmentV5Version {
			if len(raw) >= int(eventLogV5FrameStoredRaw) {
				return errors.New("snapshots: V5 row frame exceeds uint32 length limit")
			}
			var enc interface {
				EncodeAll([]byte, []byte) []byte
			}
			var err error
			if version == EventLogSegmentV7Version || version == EventLogSegmentV8Version {
				enc, _, err = cbBetterCodec()
			} else {
				enc, _, err = cbCodec()
			}
			if err != nil {
				return err
			}
			stored := raw
			storedLen := uint32(len(raw)) | eventLogV5FrameStoredRaw
			compressed := enc.EncodeAll(raw, nil)
			if len(compressed) < len(raw) && len(compressed) < int(eventLogV5FrameStoredRaw) {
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
		} else {
			off, err := rowData.Seek(0, io.SeekCurrent)
			if err != nil {
				return err
			}
			if _, err := rowData.Write(raw); err != nil {
				return err
			}
			rowFrames = append(rowFrames, eventLogV3Frame{firstRow: rowIndex - uint64(len(rowBuf)), dataOff: uint64(off), dataLen: uint32(len(raw)), rowCount: uint32(len(rowBuf)), checksum: crc32.ChecksumIEEE(raw), rawLen: uint32(len(raw))})
		}
		rowBuf = rowBuf[:0]
		topicArena = topicArena[:0]
		return nil
	}
	err := iterateEventLogBuildSource(reader, fromBlock, toBlock, version == EventLogSegmentV8Version, func(row EventLog) (bool, error) {
		if err := validateEventLogV3SourceRow(row, fromBlock, toBlock); err != nil {
			return false, err
		}
		blockID, ok := blockIDs[row.BlockNum]
		if !ok {
			return false, fmt.Errorf("snapshots: missing V3 block dictionary entry %d", row.BlockNum)
		}
		if blockID >= uint64(len(blocks)) || blocks[blockID].hash != row.BlockHash {
			return false, fmt.Errorf("snapshots: V%d block dictionary changed at row %d (block=%d)", version, rowIndex, row.BlockNum)
		}
		rowTxID := uint64(0)
		if version != EventLogSegmentV8Version {
			if !haveTx || previousTx != row.TxHash {
				if haveTx {
					txID++
				}
				if txID >= uint64(len(txHashes)) || txHashes[txID] != row.TxHash {
					return false, fmt.Errorf("snapshots: V4 transaction dictionary changed at row %d", rowIndex)
				}
				previousTx, haveTx = row.TxHash, true
			}
			rowTxID = txID
		}
		addressID, ok := addressIDs[string(row.Address[:])]
		if !ok {
			return false, fmt.Errorf("snapshots: missing V3 address dictionary entry %x", row.Address)
		}
		var raw []byte
		var err error
		if version == EventLogSegmentV7Version || version == EventLogSegmentV8Version {
			raw, err = encodeEventLogV7Payload(row.Log)
		} else {
			// The payload projection keeps data and unknown fields. Copying address,
			// topics and data through proto.Clone only to discard the dictionaries
			// wastes allocation and CPU for every log. Marshal does not mutate them.
			logCopy := eventLogPayloadProjection(row.Log)
			raw, err = proto.Marshal(logCopy)
		}
		if err != nil {
			return false, err
		}
		frame, offset, err := payload.add(rowIndex, raw)
		if err != nil {
			return false, err
		}
		rowTopics := row.Log.GetTopics()
		if len(rowTopics) > 0 && topicArena == nil {
			// Only one row frame holds these IDs. Small and empty builds do
			// not reserve a full frame.
			arenaRows := min(wantRows, rowFrameRows)
			topicArena = make([]uint64, 0, int(arenaRows)*min(len(rowTopics), 8))
		}
		topicStart := len(topicArena)
		addressKey := string(eventLogAddressLookupKey(row.Address))
		addressRows, seenAddress := addressPostings[addressKey]
		if !seenAddress {
			count := addressCounts[addressKey]
			if count > math.MaxInt {
				return false, errors.New("snapshots: V4 address posting count exceeds platform limits")
			}
			addressRows = make([]uint64, 0, int(count))
		}
		addressPostings[addressKey] = append(addressRows, rowIndex)
		for position, rawTopic := range rowTopics {
			var topic common.Hash
			copy(topic[:], rawTopic)
			key := string(eventLogTopicLookupKey(uint64(position), topic))
			dictKey := key
			if version >= EventLogSegmentV6Version {
				dictKey = string(topic[:])
			}
			topicID, ok := topicIDs[dictKey]
			if !ok {
				return false, fmt.Errorf("snapshots: missing V%d topic dictionary entry position=%d topic=%x", version, position, topic)
			}
			topicArena = append(topicArena, topicID)
			topicRows, seenTopic := topicPostings[key]
			if !seenTopic {
				count := topicCounts[key]
				if count > math.MaxInt {
					return false, errors.New("snapshots: V4 topic posting count exceeds platform limits")
				}
				topicRows = make([]uint64, 0, int(count))
			}
			topicPostings[key] = append(topicRows, rowIndex)
		}
		rowBuf = append(rowBuf, eventLogV3Row{blockID: blockID, txIndex: row.TxIndex, logIndex: row.LogIndex, txID: rowTxID, addressID: addressID, payloadFrame: frame, payloadOffset: offset, payloadLength: uint64(len(raw)), topicIDs: topicArena[topicStart:len(topicArena)]})
		rowIndex++
		if uint64(len(rowBuf)) == rowFrameRows {
			if err := flushRows(); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	if err != nil {
		return nil, nil, nil, nil, err
	}
	if rowIndex != wantRows {
		return nil, nil, nil, nil, fmt.Errorf("snapshots: V4 source changed between passes: got %d rows, want %d", rowIndex, wantRows)
	}
	if version != EventLogSegmentV8Version && ((haveTx && txID+1 != uint64(len(txHashes))) || (!haveTx && len(txHashes) != 0)) {
		return nil, nil, nil, nil, errors.New("snapshots: V4 transaction dictionary changed between passes")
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
	return rowFrames, payload.frames, addressPostings, topicPostings, nil
}

func encodeEventLogV3Rows(rows []eventLogV3Row) []byte {
	raw := make([]byte, 0, len(rows)*16)
	var prev eventLogV3Row
	for i, row := range rows {
		blockDelta, txValue, logValue := row.blockID, row.txIndex, row.logIndex
		txIDDelta, payloadFrameDelta, payloadOffsetValue := row.txID, row.payloadFrame, row.payloadOffset
		if i > 0 {
			blockDelta = row.blockID - prev.blockID
			if blockDelta == 0 {
				txValue = row.txIndex - prev.txIndex
				logValue = row.logIndex - prev.logIndex
			}
			txIDDelta = row.txID - prev.txID
			payloadFrameDelta = row.payloadFrame - prev.payloadFrame
			if payloadFrameDelta == 0 {
				payloadOffsetValue = row.payloadOffset - prev.payloadOffset
			}
		}
		for _, value := range []uint64{blockDelta, txValue, logValue, txIDDelta, row.addressID, payloadFrameDelta, payloadOffsetValue, row.payloadLength} {
			raw = binary.AppendUvarint(raw, value)
		}
		raw = binary.AppendUvarint(raw, uint64(len(row.topicIDs)))
		for position, topicID := range row.topicIDs {
			encoded := topicID
			if i > 0 && position < len(prev.topicIDs) {
				if topicID >= prev.topicIDs[position] {
					encoded = (topicID - prev.topicIDs[position]) << 1
				} else {
					encoded = ((prev.topicIDs[position] - topicID) << 1) | 1
				}
			}
			raw = binary.AppendUvarint(raw, encoded)
		}
		prev = row
	}
	return raw
}

func buildEventLogV3Lookup(dir, base string, keySize int, postings map[string][]uint64) (*eventLogV3LookupBuild, error) {
	data, name, err := createStateDomainChangeBinaryTempFileInDir(dir, base)
	if err != nil {
		return nil, err
	}
	keyData, keyName, err := createStateDomainChangeBinaryTempFileInDir(dir, base+"-keys")
	if err != nil {
		_ = data.Close()
		_ = os.Remove(name)
		return nil, err
	}
	b := &eventLogV3LookupBuild{keySize: uint64(keySize), data: data, name: name, keyData: keyData, keyName: keyName}
	postingWriter := bufio.NewWriterSize(data, 1<<20)
	var postingOffset uint64
	keys := make([]string, 0, len(postings))
	for key := range postings {
		if len(key) != keySize {
			b.close()
			return nil, fmt.Errorf("snapshots: V4 lookup key length %d, want %d", len(key), keySize)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		values := postings[key]
		raw := make([]byte, 0, len(values)*2)
		for i, value := range values {
			if i == 0 {
				raw = binary.AppendUvarint(raw, value)
			} else {
				if value <= values[i-1] {
					b.close()
					return nil, fmt.Errorf("snapshots: V4 lookup postings for %x are not strictly ordered", []byte(key))
				}
				raw = binary.AppendUvarint(raw, value-values[i-1])
			}
		}
		if uint64(len(raw)) > math.MaxUint32 {
			b.close()
			return nil, errors.New("snapshots: V4 lookup posting stream exceeds uint32 length limit")
		}
		if _, err := postingWriter.Write(raw); err != nil {
			b.close()
			return nil, err
		}
		b.keys = append(b.keys, eventLogV3LookupKey{key: []byte(key), firstFrame: postingOffset, frameCount: uint32(len(raw)), postingCount: uint64(len(values)), checksum: crc32.ChecksumIEEE(raw)})
		postingOffset += uint64(len(raw))
	}
	if err := postingWriter.Flush(); err != nil {
		b.close()
		return nil, err
	}
	stat, err := data.Stat()
	if err != nil {
		b.close()
		return nil, err
	}
	b.dataLen = uint64(stat.Size())
	if b.dataLen != postingOffset {
		b.close()
		return nil, errors.New("snapshots: V4 compact lookup posting length mismatch")
	}
	for start := 0; start < len(b.keys); start += eventLogV3LookupV2BlockKeys {
		end := min(start+eventLogV3LookupV2BlockKeys, len(b.keys))
		raw := encodeEventLogV3LookupV2KeyBlock(b.keys[start:end])
		if len(raw) >= int(eventLogV3LookupV2StoredRaw) {
			b.close()
			return nil, errors.New("snapshots: V4 compact lookup key block exceeds uint32 length limit")
		}
		stored, storedLen, err := compressEventLogLookupKeyBlock(raw, b.keys[start:end])
		if err != nil {
			b.close()
			return nil, err
		}
		off, err := keyData.Seek(0, io.SeekCurrent)
		if err != nil {
			b.close()
			return nil, err
		}
		if _, err := keyData.Write(stored); err != nil {
			b.close()
			return nil, err
		}
		b.blocks = append(b.blocks, eventLogV3LookupV2Block{firstKey: append([]byte(nil), b.keys[start].key...), dataOff: uint64(off), dataLen: storedLen, rawLen: uint32(len(raw)), checksum: crc32.ChecksumIEEE(raw), keyCount: uint32(end - start)})
	}
	keyStat, err := keyData.Stat()
	if err != nil {
		b.close()
		return nil, err
	}
	b.keyLen = uint64(keyStat.Size())
	return b, nil
}

// Repeated posting checksums are common in sidecars: many keys point to the
// same segment. Random row postings do not offer this redundancy after front
// coding, so avoid spending a compression attempt on those blocks.
func compressEventLogLookupKeyBlock(raw []byte, keys []eventLogV3LookupKey) ([]byte, uint32, error) {
	rawLength := uint32(len(raw)) | eventLogV3LookupV2StoredRaw
	if len(keys) < 32 {
		return raw, rawLength, nil
	}
	count := 0
	for _, key := range keys {
		if key.checksum == keys[0].checksum {
			count++
		}
	}
	repeated := count >= 16
	if !repeated {
		return raw, rawLength, nil
	}
	enc, _, err := cbCodec()
	if err != nil {
		return nil, 0, err
	}
	compressed := enc.EncodeAll(raw, nil)
	// Keep raw unless the measured block saves at least ten percent. CRCs and
	// the independently decoded 128-key point-read bound remain unchanged.
	if len(compressed)*10 > len(raw)*9 {
		return raw, rawLength, nil
	}
	return compressed, uint32(len(compressed)), nil
}

func encodeEventLogV3LookupV2KeyBlock(keys []eventLogV3LookupKey) []byte {
	var raw []byte
	var previous []byte
	for _, key := range keys {
		prefix := commonPrefixLength(previous, key.key)
		raw = binary.AppendUvarint(raw, uint64(prefix))
		raw = append(raw, key.key[prefix:]...)
		raw = binary.AppendUvarint(raw, key.firstFrame)
		raw = binary.AppendUvarint(raw, uint64(key.frameCount))
		raw = binary.AppendUvarint(raw, key.postingCount)
		raw = binary.BigEndian.AppendUint32(raw, key.checksum)
		previous = key.key
	}
	return raw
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

func writeEventLogV3FileWithVersion(dst *os.File, version uint32, h eventLogV3Header, blocks []eventLogV3Block, txHashes []common.Hash, rowFrames []eventLogV3Frame, rowData *os.File, payloadFrames []eventLogV3Frame, payloadData *os.File, address, topic eventLogLookupAny) error {
	if err := writeEventLogV3HeaderWithVersion(dst, version, h); err != nil {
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
	if err := binary.Write(dst, binary.BigEndian, uint64(len(txHashes))); err != nil {
		return err
	}
	for _, hash := range txHashes {
		if _, err := dst.Write(hash[:]); err != nil {
			return err
		}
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
	if err := writeEventLogAnyLookup(dst, h.addressIndexOffset, address); err != nil {
		return err
	}
	return writeEventLogAnyLookup(dst, h.topicIndexOffset, topic)
}

func writeEventLogAnyLookup(w *os.File, sectionOffset uint64, lookup eventLogLookupAny) error {
	switch b := lookup.(type) {
	case *eventLogV3LookupBuild:
		return writeEventLogV3Lookup(w, sectionOffset, b)
	case *eventLogLookupV4Build:
		return writeEventLogLookupV4(w, sectionOffset, b)
	case *eventLogLookupV5Build:
		return writeEventLogLookupV5(w, sectionOffset, b)
	default:
		return fmt.Errorf("snapshots: unsupported lookup builder %T", lookup)
	}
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

func writeEventLogV3Lookup(w *os.File, sectionOffset uint64, b *eventLogV3LookupBuild) error {
	if b.keyData != nil {
		return writeEventLogV3LookupV2(w, sectionOffset, b)
	}
	if err := binary.Write(w, binary.BigEndian, uint64(len(b.keys))); err != nil {
		return err
	}
	if err := binary.Write(w, binary.BigEndian, uint64(len(b.frames))); err != nil {
		return err
	}
	for _, key := range b.keys {
		if _, err := w.Write(key.key); err != nil {
			return err
		}
		var tail [eventLogV3LookupKeyTail]byte
		binary.BigEndian.PutUint64(tail[0:8], key.firstFrame)
		binary.BigEndian.PutUint32(tail[8:12], key.frameCount)
		binary.BigEndian.PutUint64(tail[12:20], key.postingCount)
		if _, err := w.Write(tail[:]); err != nil {
			return err
		}
	}
	dataBase := sectionOffset + eventLogV3LookupHeaderSize + uint64(len(b.keys))*(b.keySize+eventLogV3LookupKeyTail) + uint64(len(b.frames))*eventLogV3LookupFrameEntry
	for _, frame := range b.frames {
		var raw [eventLogV3LookupFrameEntry]byte
		binary.BigEndian.PutUint64(raw[0:8], dataBase+frame.dataOff)
		binary.BigEndian.PutUint32(raw[8:12], frame.dataLen)
		binary.BigEndian.PutUint32(raw[12:16], frame.count)
		binary.BigEndian.PutUint64(raw[16:24], frame.first)
		binary.BigEndian.PutUint32(raw[24:28], frame.checksum)
		if _, err := w.Write(raw[:]); err != nil {
			return err
		}
	}
	return copyEventLogV3Temp(w, b.data)
}

func writeEventLogV3LookupV2(w *os.File, sectionOffset uint64, b *eventLogV3LookupBuild) error {
	var header [eventLogV3LookupV2HeaderSize]byte
	copy(header[:8], eventLogV3LookupV2Magic[:])
	binary.BigEndian.PutUint32(header[8:12], uint32(b.keySize))
	binary.BigEndian.PutUint32(header[12:16], eventLogV3LookupV2BlockKeys)
	binary.BigEndian.PutUint64(header[16:24], uint64(len(b.keys)))
	binary.BigEndian.PutUint64(header[24:32], uint64(len(b.blocks)))
	blockDirLen := uint64(len(b.blocks)) * (b.keySize + eventLogV3LookupV2BlockTail)
	binary.BigEndian.PutUint64(header[32:40], blockDirLen)
	binary.BigEndian.PutUint64(header[40:48], b.keyLen)
	binary.BigEndian.PutUint64(header[48:56], b.dataLen)
	binary.BigEndian.PutUint32(header[56:60], crc32.ChecksumIEEE(header[:56]))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}
	keyDataBase := sectionOffset + eventLogV3LookupV2HeaderSize + blockDirLen
	for _, block := range b.blocks {
		if _, err := w.Write(block.firstKey); err != nil {
			return err
		}
		var tail [eventLogV3LookupV2BlockTail]byte
		binary.BigEndian.PutUint64(tail[0:8], keyDataBase+block.dataOff)
		binary.BigEndian.PutUint32(tail[8:12], block.dataLen)
		binary.BigEndian.PutUint32(tail[12:16], block.rawLen)
		binary.BigEndian.PutUint32(tail[16:20], block.checksum)
		binary.BigEndian.PutUint32(tail[20:24], block.keyCount)
		entryCRC := crc32.NewIEEE()
		_, _ = entryCRC.Write(block.firstKey)
		_, _ = entryCRC.Write(tail[:24])
		binary.BigEndian.PutUint32(tail[24:28], entryCRC.Sum32())
		if _, err := w.Write(tail[:]); err != nil {
			return err
		}
	}
	if err := copyEventLogV3Temp(w, b.keyData); err != nil {
		return err
	}
	return copyEventLogV3Temp(w, b.data)
}

func writeEventLogV3HeaderWithVersion(w io.Writer, version uint32, h eventLogV3Header) error {
	var raw [eventLogV3HeaderSize]byte
	switch version {
	case EventLogSegmentV8Version:
		copy(raw[:8], eventLogMagicV8[:])
	case EventLogSegmentV7Version:
		copy(raw[:8], eventLogMagicV7[:])
	case EventLogSegmentV6Version:
		copy(raw[:8], eventLogMagicV6[:])
	case EventLogSegmentV5Version:
		copy(raw[:8], eventLogMagicV5[:])
	default:
		copy(raw[:8], eventLogMagicV4[:])
	}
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

func validateEventLogV3Header(ref SegmentRef, version uint32, h eventLogV3Header, fileSize uint64) error {
	if h.fromBlock != ref.FromTxNum || h.toBlock != ref.ToTxNum {
		return fmt.Errorf("snapshots: V%d event log %q range [%d,%d], want [%d,%d]", version, ref.Path, h.fromBlock, h.toBlock, ref.FromTxNum, ref.ToTxNum)
	}
	wantFrameRows := uint64(eventLogV3RowFrameRows)
	wantPayloadTarget := uint64(eventLogV3PayloadTarget)
	switch {
	case version == EventLogSegmentV7Version || version == EventLogSegmentV8Version:
		wantFrameRows = eventLogV7RowFrameRows
		wantPayloadTarget = eventLogV7PayloadTarget
	case version >= EventLogSegmentV5Version:
		wantFrameRows = eventLogV5RowFrameRows
	}
	if h.toBlock < h.fromBlock || h.rowFrameRows != wantFrameRows || h.payloadTarget != wantPayloadTarget {
		return fmt.Errorf("snapshots: V%d event log %q has unsupported framing", version, ref.Path)
	}
	if version == EventLogSegmentV8Version && h.txDictLength != 8 {
		return fmt.Errorf("snapshots: V8 event log %q txDictLength %d, want 8", ref.Path, h.txDictLength)
	}
	sections := [][2]uint64{{h.blockDictOffset, h.blockDictLength}, {h.txDictOffset, h.txDictLength}, {h.rowDirOffset, h.rowDirLength}, {h.rowDataOffset, h.rowDataLength}, {h.payloadDirOffset, h.payloadDirLength}, {h.payloadDataOffset, h.payloadDataLength}, {h.addressIndexOffset, h.addressIndexLength}, {h.topicIndexOffset, h.topicIndexLength}}
	next := uint64(eventLogV3HeaderSize)
	for i, section := range sections {
		if section[0] != next {
			return fmt.Errorf("snapshots: V%d event log %q section %d offset %d, want %d", version, ref.Path, i, section[0], next)
		}
		end, overflow := checkedAdd(section[0], section[1])
		if overflow || end > fileSize {
			return fmt.Errorf("snapshots: V%d event log %q section %d outside file", version, ref.Path, i)
		}
		next = end
	}
	if next != fileSize {
		return fmt.Errorf("snapshots: V%d event log %q ends at %d, file size %d", version, ref.Path, next, fileSize)
	}
	return nil
}

func openEventLogV3Reader(file io.ReaderAt, version uint32, h eventLogV3Header, size uint64) (*eventLogV3Reader, error) {
	blockCount, err := readEventLogUint64At(file, h.blockDictOffset)
	if err != nil {
		return nil, err
	}
	blockBytes, overflow := checkedMul(blockCount, 8+common.HashLength)
	blockLength, addOverflow := checkedAdd(8, blockBytes)
	if overflow || addOverflow || h.blockDictLength != blockLength {
		return nil, errors.New("snapshots: invalid V3 block dictionary length")
	}
	txCount, err := readEventLogUint64At(file, h.txDictOffset)
	if err != nil {
		return nil, err
	}
	if version == EventLogSegmentV8Version && (h.txDictLength != 8 || txCount != 0) {
		return nil, fmt.Errorf("snapshots: V8 event log requires empty transaction dictionary (len=%d count=%d)", h.txDictLength, txCount)
	}
	txBytes, overflow := checkedMul(txCount, common.HashLength)
	txLength, addOverflow := checkedAdd(8, txBytes)
	if overflow || addOverflow || h.txDictLength != txLength {
		return nil, errors.New("snapshots: invalid V3 transaction dictionary length")
	}
	rowFrames, err := readEventLogUint64At(file, h.rowDirOffset)
	if err != nil {
		return nil, err
	}
	rowDirBytes, overflow := checkedMul(rowFrames, eventLogV3FrameDirEntry)
	rowDirLength, addOverflow := checkedAdd(8, rowDirBytes)
	if overflow || addOverflow || h.rowDirLength != rowDirLength {
		return nil, errors.New("snapshots: invalid V3 row directory length")
	}
	if rowFrames != ceilDiv(h.rowCount, h.rowFrameRows) {
		return nil, errors.New("snapshots: invalid V3 row frame count")
	}
	payloadFrames, err := readEventLogUint64At(file, h.payloadDirOffset)
	if err != nil {
		return nil, err
	}
	payloadDirBytes, overflow := checkedMul(payloadFrames, eventLogV3FrameDirEntry)
	payloadDirLength, addOverflow := checkedAdd(8, payloadDirBytes)
	if overflow || addOverflow || h.payloadDirLength != payloadDirLength {
		return nil, errors.New("snapshots: invalid V3 payload directory length")
	}
	if (h.rowCount == 0 && payloadFrames != 0) || (h.rowCount != 0 && payloadFrames == 0) {
		return nil, errors.New("snapshots: invalid V3 payload frame count")
	}
	wantLookupFormat := eventLogLookupV3Format
	switch version {
	case EventLogSegmentV6Version, EventLogSegmentV7Version, EventLogSegmentV8Version:
		wantLookupFormat = eventLogLookupV5Format
	case EventLogSegmentV5Version:
		wantLookupFormat = eventLogLookupV4Format
	}
	addrFormat, err := detectEventLogCompactLookupFormat(file, h.addressIndexOffset, h.addressIndexLength, size)
	if err != nil {
		return nil, err
	}
	if addrFormat != wantLookupFormat {
		return nil, fmt.Errorf("snapshots: V%d event-log address lookup format %d, want %d", version, addrFormat, wantLookupFormat)
	}
	topFormat, err := detectEventLogCompactLookupFormat(file, h.topicIndexOffset, h.topicIndexLength, size)
	if err != nil {
		return nil, err
	}
	if topFormat != wantLookupFormat {
		return nil, fmt.Errorf("snapshots: V%d event-log topic lookup format %d, want %d", version, topFormat, wantLookupFormat)
	}
	out := &eventLogV3Reader{
		version:              version,
		header:               h,
		rowFrameCount:        rowFrames,
		payloadFrames:        payloadFrames,
		blockCount:           blockCount,
		txCount:              txCount,
		addressLookupVersion: addrFormat,
		topicLookupVersion:   topFormat,
		cacheTopicIndex:      make(map[uint64]int),
	}
	switch addrFormat {
	case eventLogLookupV5Format:
		addrHdr, err := readEventLogLookupV5Header(file, h.addressIndexOffset, h.addressIndexLength, size, eventLogAddressLookupKeySize, false)
		if err != nil {
			return nil, err
		}
		topHdr, err := readEventLogLookupV5Header(file, h.topicIndexOffset, h.topicIndexLength, size, 32, true)
		if err != nil {
			return nil, err
		}
		out.addressCount = addrHdr.keyCount
		out.addressLookupV5 = addrHdr
		out.topicCount = topHdr.keyCount
		out.topicLookupV5 = topHdr
		out.topicBlockKeys = topHdr.blockKeys
	case eventLogLookupV4Format:
		addrHdr, err := readEventLogLookupV4Header(file, h.addressIndexOffset, h.addressIndexLength, size, eventLogAddressLookupKeySize)
		if err != nil {
			return nil, err
		}
		topHdr, err := readEventLogLookupV4Header(file, h.topicIndexOffset, h.topicIndexLength, size, eventLogTopicLookupKeySize)
		if err != nil {
			return nil, err
		}
		out.addressCount = addrHdr.keyCount
		out.addressLookupV4 = addrHdr
		out.topicCount = topHdr.keyCount
		out.topicLookupV4 = topHdr
		out.topicBlockKeys = topHdr.blockKeys
	default:
		addrHdr, err := readEventLogV3LookupV2Header(file, h.addressIndexOffset, h.addressIndexLength, size, eventLogAddressLookupKeySize)
		if err != nil {
			return nil, err
		}
		topHdr, err := readEventLogV3LookupV2Header(file, h.topicIndexOffset, h.topicIndexLength, size, eventLogTopicLookupKeySize)
		if err != nil {
			return nil, err
		}
		out.addressCount = addrHdr.keyCount
		out.addressLookupV3 = addrHdr
		out.topicCount = topHdr.keyCount
		out.topicLookup = topHdr
		out.topicBlockKeys = topHdr.blockKeys
	}
	return out, nil
}

func readEventLogV3FrameAt(file io.ReaderAt, dirOffset, index, count uint64) (eventLogV3Frame, error) {
	if index >= count {
		return eventLogV3Frame{}, fmt.Errorf("snapshots: V4 frame %d outside count %d", index, count)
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

func (s *EventLogSegment) decodeEventLogV3RowFrameOffLock(frameIndex, frameRows uint64) ([]eventLogV3Row, int, error) {
	frame, err := readEventLogV3FrameAt(s.file, s.v3.header.rowDirOffset, frameIndex, s.v3.rowFrameCount)
	if err != nil {
		return nil, 0, err
	}
	expectedRows := uint32(frameRows)
	if remaining := s.header.rowCount - frameIndex*frameRows; remaining < uint64(expectedRows) {
		expectedRows = uint32(remaining)
	}
	if frame.firstRow != frameIndex*frameRows || frame.rowCount != expectedRows || frame.dataOff < s.v3.header.rowDataOffset {
		return nil, 0, fmt.Errorf("snapshots: V%d row frame %d metadata mismatch", s.v3.version, frameIndex)
	}
	var raw []byte
	if s.v3.version >= EventLogSegmentV5Version {
		storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
		isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
		if isRaw && storedLen != frame.rawLen {
			return nil, 0, fmt.Errorf("snapshots: V5 raw row frame %d length mismatch", frameIndex)
		}
		stored, err := readEventLogPayloadAt(s.file, frame.dataOff, uint64(storedLen), s.v3.header.rowDataOffset+s.v3.header.rowDataLength)
		if err != nil {
			return nil, 0, err
		}
		raw = stored
		if !isRaw {
			_, dec, err := cbCodec()
			if err != nil {
				return nil, 0, err
			}
			raw, err = dec.DecodeAll(stored, make([]byte, 0, int(frame.rawLen)))
			if err != nil {
				return nil, 0, err
			}
		}
		if uint32(len(raw)) != frame.rawLen {
			return nil, 0, fmt.Errorf("snapshots: V5 row frame %d decoded length mismatch", frameIndex)
		}
	} else {
		if frame.rawLen != frame.dataLen {
			return nil, 0, fmt.Errorf("snapshots: V4 row frame %d metadata mismatch", frameIndex)
		}
		raw, err = readEventLogPayloadAt(s.file, frame.dataOff, uint64(frame.dataLen), s.v3.header.rowDataOffset+s.v3.header.rowDataLength)
		if err != nil {
			return nil, 0, err
		}
	}
	if crc32.ChecksumIEEE(raw) != frame.checksum {
		return nil, 0, fmt.Errorf("snapshots: V%d row frame %d checksum mismatch", s.v3.version, frameIndex)
	}
	var (
		rows           []eventLogV3Row
		topicSlabBytes int
	)
	switch s.v3.version {
	case EventLogSegmentV8Version:
		rows, topicSlabBytes, err = decodeEventLogV8Rows(raw, int(frame.rowCount))
	case EventLogSegmentV7Version:
		rows, topicSlabBytes, err = decodeEventLogV7Rows(raw, int(frame.rowCount))
	default:
		rows, topicSlabBytes, err = decodeEventLogV3Rows(raw, int(frame.rowCount))
	}
	if err != nil {
		return nil, 0, fmt.Errorf("snapshots: V%d row frame %d: %w", s.v3.version, frameIndex, err)
	}
	slotBytes := cap(rows)*int(unsafe.Sizeof(eventLogV3Row{})) + topicSlabBytes
	return rows, slotBytes, nil
}

func (s *EventLogSegment) readEventLogV3Row(rowIndex uint64) (eventLogV3Row, error) {
	if rowIndex >= s.header.rowCount {
		return eventLogV3Row{}, fmt.Errorf("snapshots: V%d row %d outside count %d", s.v3.version, rowIndex, s.header.rowCount)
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

// eventLogV4BlockIDLowerBound returns the first block dictionary id whose
// block number is at least target. V4 writes the dictionary in canonical block
// order and rows reference it monotonically, so a narrow RPC range does not
// need to decode payloads belonging to the rest of the physical segment.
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

// eventLogV4RowLowerBound returns the first row whose block dictionary id is
// at least target. Reading a row validates the complete checksummed row frame;
// the binary search therefore remains fail-closed for every frame it uses.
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

func decodeEventLogV3Rows(raw []byte, count int) ([]eventLogV3Row, int, error) {
	rows := make([]eventLogV3Row, 0, count)
	reader := bytes.NewReader(raw)
	var (
		prev           eventLogV3Row
		topicSlab      []uint64
		topicSlabBytes int
		slabRetained   bool
	)
	if count > 0 {
		topicSlab = make([]uint64, 0, min(count*4, 4096))
	}
	for i := 0; i < count; i++ {
		var values [8]uint64
		for j := range values {
			value, err := binary.ReadUvarint(reader)
			if err != nil {
				return nil, 0, err
			}
			values[j] = value
		}
		row := eventLogV3Row{blockID: values[0], txIndex: values[1], logIndex: values[2], txID: values[3], addressID: values[4], payloadFrame: values[5], payloadOffset: values[6], payloadLength: values[7]}
		topicCount, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if topicCount > uint64(reader.Len()) || topicCount > uint64(math.MaxInt) {
			return nil, 0, errors.New("topic dictionary id count exceeds row frame")
		}
		nTopics := int(topicCount)
		if nTopics > 0 {
			if cap(topicSlab)-len(topicSlab) < nTopics {
				topicSlab = make([]uint64, 0, max(nTopics, 1024))
				slabRetained = false
			}
			if !slabRetained {
				topicSlabBytes += cap(topicSlab) * 8
				slabRetained = true
			}
			start := len(topicSlab)
			topicSlab = topicSlab[:start+nTopics]
			row.topicIDs = topicSlab[start : start+nTopics : start+nTopics]
		}
		for j := range row.topicIDs {
			encoded, err := binary.ReadUvarint(reader)
			if err != nil {
				return nil, 0, err
			}
			row.topicIDs[j] = encoded
			if i > 0 && j < len(prev.topicIDs) {
				delta := encoded >> 1
				if encoded&1 != 0 {
					if delta > prev.topicIDs[j] {
						return nil, 0, errors.New("topic dictionary id delta underflow")
					}
					row.topicIDs[j] = prev.topicIDs[j] - delta
				} else {
					if math.MaxUint64-prev.topicIDs[j] < delta {
						return nil, 0, errors.New("topic dictionary id delta overflow")
					}
					row.topicIDs[j] = prev.topicIDs[j] + delta
				}
			}
		}
		if i > 0 {
			row.blockID += prev.blockID
			if values[0] == 0 {
				row.txIndex += prev.txIndex
				row.logIndex += prev.logIndex
			}
			row.txID += prev.txID
			row.payloadFrame += prev.payloadFrame
			if values[5] == 0 {
				row.payloadOffset += prev.payloadOffset
			}
		}
		if row.blockID < prev.blockID || row.txID < prev.txID || row.payloadFrame < prev.payloadFrame {
			return nil, 0, errors.New("dictionary id overflow")
		}
		rows = append(rows, row)
		prev = row
	}
	if reader.Len() != 0 {
		return nil, 0, fmt.Errorf("%d trailing row bytes", reader.Len())
	}
	return rows, topicSlabBytes, nil
}

func (s *EventLogSegment) materializeEventLogV3(row eventLogV3Row) (EventLog, error) {
	return s.materializeEventLogV3WithTopics(row, nil)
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
		return nil, errors.New("snapshots: V4 payload frame decoded length mismatch")
	}
	if crc32.ChecksumIEEE(decoded) != payloadFrame.checksum {
		return nil, errors.New("snapshots: V4 payload frame checksum mismatch")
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

func (s *EventLogSegment) readEventLogV3TxHash(txID uint64) (common.Hash, error) {
	slotIdx := txID & (eventLogV3TxCacheSlots - 1)
	s.cacheMu.Lock()
	if ent := s.v3.cacheTxs[slotIdx]; ent.valid && ent.txID == txID {
		s.cacheMu.Unlock()
		return ent.txHash, nil
	}
	s.cacheMu.Unlock()

	var txHash common.Hash
	if _, err := s.file.ReadAt(txHash[:], int64(s.v3.header.txDictOffset+8+txID*common.HashLength)); err != nil {
		return common.Hash{}, err
	}

	s.cacheMu.Lock()
	s.v3.cacheTxs[slotIdx] = eventLogV3TxCacheSlot{
		txID:   txID,
		txHash: txHash,
		valid:  true,
	}
	s.cacheMu.Unlock()
	return txHash, nil
}

func (s *EventLogSegment) materializeEventLogV3WithTopics(row eventLogV3Row, resolvedTopics map[uint64][]byte) (EventLog, error) {
	return s.materializeEventLogV3WithOptions(row, resolvedTopics, common.Hash{}, false)
}

func (s *EventLogSegment) materializeEventLogV3WithOptions(row eventLogV3Row, resolvedTopics map[uint64][]byte, overrideTxHash common.Hash, useOverrideTxHash bool) (EventLog, error) {
	if row.blockID >= s.v3.blockCount || row.addressID >= s.v3.addressCount || row.payloadFrame >= s.v3.payloadFrames {
		return EventLog{}, errors.New("snapshots: V4 row dictionary id outside bounds")
	}
	var txHash common.Hash
	if useOverrideTxHash {
		if s.v3.version == EventLogSegmentV8Version && row.txID != 0 {
			return EventLog{}, errors.New("snapshots: V8 row has non-zero txID")
		}
		txHash = overrideTxHash
	} else {
		if s.v3.version == EventLogSegmentV8Version {
			return EventLog{}, errEventLogV8RequiresResolver
		}
		if row.txID >= s.v3.txCount {
			return EventLog{}, errors.New("snapshots: V4 row dictionary id outside bounds")
		}
		var err error
		txHash, err = s.readEventLogV3TxHash(row.txID)
		if err != nil {
			return EventLog{}, err
		}
	}
	addressRaw, err := s.readEventLogV3Address(row.addressID)
	if err != nil {
		return EventLog{}, err
	}
	address := common.BytesToAddress(addressRaw)
	blockNum, blockHash, err := s.readEventLogV3Block(row.blockID)
	if err != nil {
		return EventLog{}, err
	}
	decoded, err := s.readEventLogV3PayloadFrame(row.payloadFrame)
	if err != nil {
		return EventLog{}, err
	}
	end, overflow := checkedAdd(row.payloadOffset, row.payloadLength)
	if overflow || end > uint64(len(decoded)) {
		return EventLog{}, errors.New("snapshots: V4 payload slice outside frame")
	}
	var log corepb.TransactionInfo_Log
	if s.v3.version == EventLogSegmentV7Version || s.v3.version == EventLogSegmentV8Version {
		if err := decodeEventLogV7Payload(decoded[row.payloadOffset:end], &log); err != nil {
			return EventLog{}, err
		}
	} else {
		if err := proto.Unmarshal(decoded[row.payloadOffset:end], &log); err != nil {
			return EventLog{}, err
		}
	}
	log.Address = eventLogV3PayloadAddress(address)
	if len(log.Topics) != 0 {
		return EventLog{}, errors.New("snapshots: V4 payload unexpectedly contains topics")
	}
	log.Topics = make([][]byte, len(row.topicIDs))
	for position, topicID := range row.topicIDs {
		if topicID >= s.v3.topicCount {
			return EventLog{}, errors.New("snapshots: V4 row topic dictionary id outside bounds")
		}
		key, ok := resolvedTopics[topicID]
		if !ok {
			var err error
			key, err = s.readEventLogV4Topic(topicID)
			if err != nil {
				return EventLog{}, err
			}
		}
		if s.v3.topicLookupVersion == eventLogLookupV5Format {
			log.Topics[position] = append([]byte(nil), key...)
		} else {
			if binary.BigEndian.Uint64(key[:8]) != uint64(position) {
				return EventLog{}, errors.New("snapshots: V4 row topic dictionary position mismatch")
			}
			log.Topics[position] = append([]byte(nil), key[8:]...)
		}
	}
	entry := eventLogIndexEntry{blockNum: blockNum, txIndex: row.txIndex, logIndex: row.logIndex, txHash: txHash, blockHash: blockHash, address: address}
	if err := validateEventLogPayload(entry, &log, "V3 event log read"); err != nil {
		return EventLog{}, err
	}
	return EventLog{BlockNum: blockNum, TxIndex: row.txIndex, LogIndex: row.logIndex, TxHash: txHash, BlockHash: blockHash, Address: address, Log: &log}, nil
}

const (
	eventLogV4TopicCacheBlocks     = 512
	eventLogV4MaterializeBatchSize = 1024
	eventLogV4TopicPrefetchMinRows = 8
)

type eventLogV4TopicReq struct {
	blockIndex uint64
	topicID    uint64
}

func (s *EventLogSegment) eventLogV4TopicKeySize() uint32 {
	switch s.v3.topicLookupVersion {
	case eventLogLookupV5Format:
		return s.v3.topicLookupV5.keySize
	case eventLogLookupV4Format:
		return s.v3.topicLookupV4.keySize
	default:
		return s.v3.topicLookup.keySize
	}
}

func (s *EventLogSegment) readEventLogV4TopicBlockRaw(blockIndex uint64, storedScratch, decodedScratch, slabScratch *[]byte) ([]byte, uint32, uint32, error) {
	switch s.v3.topicLookupVersion {
	case eventLogLookupV5Format:
		block, err := readEventLogLookupV5Block(s.file, s.v3.header.topicIndexOffset, s.v3.topicLookupV5, blockIndex)
		if err != nil {
			return nil, 0, 0, err
		}
		slab, count, _, err := readEventLogLookupV5KeySlabWithScratch(s.file, s.v3.header.topicIndexOffset, s.v3.header.topicIndexLength, s.v3.topicLookupV5, block, storedScratch, decodedScratch, slabScratch)
		return slab, count, s.v3.topicLookupV5.keySize, err
	case eventLogLookupV4Format:
		block, err := readEventLogLookupV4Block(s.file, s.v3.header.topicIndexOffset, s.v3.topicLookupV4, blockIndex)
		if err != nil {
			return nil, 0, 0, err
		}
		slab, count, _, err := readEventLogLookupV4KeySlabWithScratch(s.file, s.v3.header.topicIndexOffset, s.v3.header.topicIndexLength, s.v3.topicLookupV4, block, storedScratch, decodedScratch, slabScratch)
		return slab, count, s.v3.topicLookupV4.keySize, err
	default:
		block, err := readEventLogV3LookupV2Block(s.file, s.v3.header.topicIndexOffset, s.v3.topicLookup, blockIndex)
		if err != nil {
			return nil, 0, 0, err
		}
		slab, count, _, err := readEventLogV3LookupV2KeySlabWithScratch(s.file, s.v3.header.topicIndexOffset, s.v3.header.topicIndexLength, s.v3.topicLookup, block, storedScratch, decodedScratch, slabScratch)
		return slab, count, s.v3.topicLookup.keySize, err
	}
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

// prefetchEventLogV4TopicsForBatch resolves topic dictionary entries for a batch
// of rows in ascending blockIndex order with a single flat key buffer and buffer
// reuse. Any decode/bounds error is deferred to readEventLogV4TopicLocked so an
// early-stopping caller never observes errors from unconsumed later rows.
func (s *EventLogSegment) prefetchEventLogV4TopicsForBatch(rows []eventLogV3Row) map[uint64][]byte {
	if len(rows) <= eventLogV4TopicPrefetchMinRows || s.v3.topicCount == 0 || s.v3.topicBlockKeys == 0 {
		return nil
	}
	keySize := int(s.eventLogV4TopicKeySize())
	if keySize <= 8 {
		return nil
	}
	reqs := make([]eventLogV4TopicReq, 0, len(rows)*2)
	blockKeys := uint64(s.v3.topicBlockKeys)
	for i := range rows {
		for _, tid := range rows[i].topicIDs {
			if tid < s.v3.topicCount {
				reqs = append(reqs, eventLogV4TopicReq{blockIndex: tid / blockKeys, topicID: tid})
			}
		}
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
	type topicBlockGroup struct {
		blockIndex uint64
		start, end int
		hits       int
		slab       []byte
		count      uint32
		keySize    uint32
		cached     bool
	}
	groups := make([]topicBlockGroup, 0, min(len(reqs), 512))
	for start := 0; start < len(reqs); {
		blockIndex := reqs[start].blockIndex
		end := start + 1
		for end < len(reqs) && reqs[end].blockIndex == blockIndex {
			end++
		}
		groups = append(groups, topicBlockGroup{
			blockIndex: blockIndex,
			start:      start,
			end:        end,
			hits:       end - start,
		})
		start = end
	}

	// Single batched cache probe under cacheMu captures immutable slab slices
	// for all hits and identifies the missed blocks to decode off-lock.
	var missIndices []int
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

	keyBuf := make([]byte, 0, len(reqs)*keySize)
	resolved := make(map[uint64][]byte, len(reqs))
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
		return resolved
	}

	type topicCacheInsert struct {
		blockIndex uint64
		slab       []byte
		count      uint32
		keySize    uint32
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
		var storedScratch, decodedScratch, slabScratch []byte
		var inserts []topicCacheInsert
		for _, gi := range missIndices {
			g := groups[gi]
			slab, count, gotKeySize, err := s.readEventLogV4TopicBlockRaw(g.blockIndex, &storedScratch, &decodedScratch, &slabScratch)
			if err != nil {
				continue
			}
			appendGroupKeys(&keyBuf, resolved, g.start, g.end, slab, count, gotKeySize)
			if cacheHasRoom || g.hits >= 2 {
				slabCopy := append([]byte(nil), slab[:int(count)*int(gotKeySize)]...)
				inserts = append(inserts, topicCacheInsert{
					blockIndex: g.blockIndex,
					slab:       slabCopy,
					count:      count,
					keySize:    gotKeySize,
				})
			}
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
		return resolved
	}

	type topicWorkerResult struct {
		keyBuf  []byte
		entries []struct {
			tid    uint64
			off    int
			length int
		}
		inserts []topicCacheInsert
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
					res.inserts = append(res.inserts, topicCacheInsert{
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

// readEventLogV4Topic resolves one row topic without holding cacheMu across
// file I/O or decompression.
func (s *EventLogSegment) readEventLogV4Topic(index uint64) ([]byte, error) {
	if index >= s.v3.topicCount {
		return nil, errors.New("snapshots: V4 topic index outside dictionary")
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
			return nil, errors.New("snapshots: V4 topic index outside dictionary block")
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
		return nil, errors.New("snapshots: V4 topic index outside dictionary block")
	}
	off := int(within) * int(keySize)
	return slab[off : off+int(keySize)], nil
}

// readEventLogV4TopicLocked resolves one row topic while caller holds cacheMu.
// Full scans interleave topic positions, so a small FIFO thrashes; a 512-slot
// clock cache retains flat single-slab key blocks in O(1) without per-key heap
// allocations.
func (s *EventLogSegment) readEventLogV4TopicLocked(index uint64) ([]byte, error) {
	if index >= s.v3.topicCount {
		return nil, errors.New("snapshots: V4 topic index outside dictionary")
	}
	blockIndex := index / uint64(s.v3.topicBlockKeys)
	slotIdx, ok := s.v3.cacheTopicIndex[blockIndex]
	if !ok {
		slab, count, keySize, err := s.readEventLogV4TopicBlockRaw(blockIndex, nil, nil, nil)
		if err != nil {
			return nil, err
		}
		slotIdx = s.insertEventLogV4TopicSlotLocked(blockIndex, slab, count, keySize)
	}
	slot := &s.v3.cacheTopicSlots[slotIdx]
	slot.used = true
	within := index % uint64(s.v3.topicBlockKeys)
	if within >= uint64(slot.count) {
		return nil, errors.New("snapshots: V4 topic index outside dictionary block")
	}
	off := int(within) * int(slot.keySize)
	return slot.slab[off : off+int(slot.keySize)], nil
}

// eventLogV3PayloadAddress restores the protobuf address width lost when V3
// moves the address into its fixed-width dictionary. TVM event logs carry a
// 20-byte EVM address, which eventLogAddress represents as a 21-byte common
// Address with a zero leading byte. Protocol-native TRON logs already carry a
// valid non-zero network prefix (0x41) and retain all 21 bytes. Restoring the
// original width keeps the cold protobuf byte-for-byte equal to the canonical
// TransactionInfo log while preserving one fixed-width lookup identity.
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
	switch s.v3.addressLookupVersion {
	case eventLogLookupV5Format:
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
	case eventLogLookupV4Format:
		h := s.v3.addressLookupV4
		block, err := readEventLogLookupV4Block(s.file, offset, h, blockIndex)
		if err != nil {
			return nil, 0, 0, err
		}
		slab, count, _, err := readEventLogLookupV4KeySlab(s.file, offset, length, h, block)
		if err != nil {
			return nil, 0, 0, err
		}
		return slab, count, h.keySize, nil
	default:
		h := s.v3.addressLookupV3
		block, err := readEventLogV3LookupV2Block(s.file, offset, h, blockIndex)
		if err != nil {
			return nil, 0, 0, err
		}
		slab, count, _, err := readEventLogV3LookupV2KeySlab(s.file, offset, length, h, block)
		if err != nil {
			return nil, 0, 0, err
		}
		return slab, count, h.keySize, nil
	}
}

func (s *EventLogSegment) readEventLogV3Address(index uint64) ([]byte, error) {
	var (
		keyCount  uint64
		blockKeys uint64
		dirErr    string
		blkErr    string
	)
	switch s.v3.addressLookupVersion {
	case eventLogLookupV5Format:
		keyCount = s.v3.addressLookupV5.keyCount
		blockKeys = uint64(s.v3.addressLookupV5.blockKeys)
		dirErr = "snapshots: V6 compact lookup key index outside directory"
		blkErr = "snapshots: V6 compact lookup address index outside block"
	case eventLogLookupV4Format:
		keyCount = s.v3.addressLookupV4.keyCount
		blockKeys = uint64(s.v3.addressLookupV4.blockKeys)
		dirErr = "snapshots: V5 compact lookup key index outside directory"
		blkErr = "snapshots: V5 compact lookup address index outside block"
	default:
		keyCount = s.v3.addressLookupV3.keyCount
		blockKeys = uint64(s.v3.addressLookupV3.blockKeys)
		dirErr = "snapshots: V4 compact lookup key index outside directory"
		blkErr = "snapshots: V4 compact lookup address index outside block"
	}
	if index >= keyCount {
		return nil, errors.New(dirErr)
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
			return nil, errors.New(blkErr)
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
			return nil, errors.New(blkErr)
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
		return nil, errors.New(blkErr)
	}
	off := int(within) * int(keySize)
	return slab[off : off+int(keySize)], nil
}

func readEventLogV3LookupKeyAt(file io.ReaderAt, offset, length, size uint64, keySize int, index uint64) ([]byte, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return nil, err
	}
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		h, err := readEventLogLookupV5Header(file, offset, length, size, physKeySize, unified)
		if err != nil {
			return nil, err
		}
		if index >= h.keyCount {
			return nil, errors.New("snapshots: V6 compact lookup key index outside directory")
		}
		blockIndex := index / uint64(h.blockKeys)
		block, err := readEventLogLookupV5Block(file, offset, h, blockIndex)
		if err != nil {
			return nil, err
		}
		slab, count, _, err := readEventLogLookupV5KeySlabWithScratch(file, offset, length, h, block, nil, nil, nil)
		if err != nil {
			return nil, err
		}
		within := index % uint64(h.blockKeys)
		if within >= uint64(count) {
			return nil, errors.New("snapshots: V6 compact lookup key index outside block")
		}
		off := int(within) * physKeySize
		return append([]byte(nil), slab[off:off+physKeySize]...), nil
	}
	if format == eventLogLookupV4Format {
		h, err := readEventLogLookupV4Header(file, offset, length, size, keySize)
		if err != nil {
			return nil, err
		}
		if index >= h.keyCount {
			return nil, errors.New("snapshots: V5 compact lookup key index outside directory")
		}
		blockIndex := index / uint64(h.blockKeys)
		block, err := readEventLogLookupV4Block(file, offset, h, blockIndex)
		if err != nil {
			return nil, err
		}
		records, _, err := readEventLogLookupV4Records(file, offset, length, h, block)
		if err != nil {
			return nil, err
		}
		within := index % uint64(h.blockKeys)
		if within >= uint64(len(records)) {
			return nil, errors.New("snapshots: V5 compact lookup key index outside block")
		}
		return records[within].key, nil
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return nil, err
	}
	if index >= h.keyCount {
		return nil, errors.New("snapshots: V4 compact lookup key index outside directory")
	}
	blockIndex := index / uint64(h.blockKeys)
	block, err := readEventLogV3LookupV2Block(file, offset, h, blockIndex)
	if err != nil {
		return nil, err
	}
	records, _, err := readEventLogV3LookupV2Records(file, offset, length, h, block)
	if err != nil {
		return nil, err
	}
	within := index % uint64(h.blockKeys)
	if within >= uint64(len(records)) {
		return nil, errors.New("snapshots: V4 compact lookup key index outside block")
	}
	return records[within].key, nil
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

func (s *EventLogSegment) iterateEventLogV3FullScan(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	fromRow, toRow, err := s.eventLogV4QueryRowRange(fromBlock, toBlock)
	if err != nil {
		return err
	}
	if fromRow >= toRow {
		return nil
	}
	batchRows := make([]eventLogV3Row, 0, min(toRow-fromRow, uint64(eventLogV4MaterializeBatchSize)))
	for start := fromRow; start < toRow; {
		batchRows = batchRows[:0]
		limit := min(start+uint64(eventLogV4MaterializeBatchSize), toRow)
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
		resolvedTopics := s.prefetchEventLogV4TopicsForBatch(batchRows)
		for _, row := range batchRows {
			log, err := s.materializeEventLogV3WithTopics(row, resolvedTopics)
			if err != nil {
				return err
			}
			if log.BlockNum < fromBlock || log.BlockNum > toBlock || !eventLogAddressMatches(filter, log.Address) || !eventLogTopicsMatch(filter.Topics, log.Log.GetTopics()) {
				continue
			}
			cont, err := fn(log)
			if err != nil || !cont {
				return err
			}
		}
		start += uint64(len(batchRows))
		if readErr != nil {
			return readErr
		}
	}
	return nil
}

func (s *EventLogSegment) iterateEventLogV3ByLookup(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	if !eventLogFilterHasLookupConstraint(filter) {
		return false, nil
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
	batchRows := make([]eventLogV3Row, 0, min(len(rows), eventLogV4MaterializeBatchSize))
	for start := 0; start < len(rows); {
		batchRows = batchRows[:0]
		limit := min(start+eventLogV4MaterializeBatchSize, len(rows))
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
		resolvedTopics := s.prefetchEventLogV4TopicsForBatch(batchRows)
		for idx, row := range batchRows {
			rowIndex := rows[start+idx]
			log, err := s.materializeEventLogV3WithTopics(row, resolvedTopics)
			if err != nil {
				return true, err
			}
			if log.BlockNum < fromBlock || log.BlockNum > toBlock {
				continue
			}
			if !eventLogAddressMatches(filter, log.Address) || !eventLogTopicsMatch(filter.Topics, log.Log.GetTopics()) {
				return true, fmt.Errorf("snapshots: V4 lookup row %d does not match filter", rowIndex)
			}
			cont, err := fn(log)
			if err != nil || !cont {
				return true, err
			}
		}
		start += len(batchRows)
		if readErr != nil {
			return true, readErr
		}
	}
	return true, nil
}

func (s *EventLogSegment) lookupEventLogV3CandidateRows(filter EventLogFilter) ([]uint64, bool, error) {
	return s.lookupEventLogV3CandidateRowsInRange(filter, 0, s.header.rowCount)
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

func isEventLogV3LookupV2(file io.ReaderAt, offset, length, size uint64) (bool, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return false, err
	}
	return format >= eventLogLookupV3Format, nil
}

func readEventLogV3LookupV2Header(file io.ReaderAt, offset, length, size uint64, wantKeySize int) (eventLogV3LookupV2Header, error) {
	if length < eventLogV3LookupV2HeaderSize || offset > size || length > size-offset || offset > math.MaxInt64 {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: invalid V3 compact lookup bounds")
	}
	var raw [eventLogV3LookupV2HeaderSize]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		return eventLogV3LookupV2Header{}, err
	}
	if !bytes.Equal(raw[:8], eventLogV3LookupV2Magic[:]) {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: invalid V3 compact lookup magic")
	}
	if binary.BigEndian.Uint32(raw[56:60]) != crc32.ChecksumIEEE(raw[:56]) {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: V4 compact lookup header checksum mismatch")
	}
	if !bytes.Equal(raw[60:64], []byte{0, 0, 0, 0}) {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: V4 compact lookup header reserved bytes are non-zero")
	}
	h := eventLogV3LookupV2Header{
		keySize: binary.BigEndian.Uint32(raw[8:12]), blockKeys: binary.BigEndian.Uint32(raw[12:16]),
		keyCount: binary.BigEndian.Uint64(raw[16:24]), blockCount: binary.BigEndian.Uint64(raw[24:32]),
		blockDirLen: binary.BigEndian.Uint64(raw[32:40]), keyDataLen: binary.BigEndian.Uint64(raw[40:48]),
		postingDataLen: binary.BigEndian.Uint64(raw[48:56]),
	}
	if h.keySize != uint32(wantKeySize) || h.blockKeys != eventLogV3LookupV2BlockKeys {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: unsupported V3 compact lookup framing")
	}
	wantBlocks := ceilDiv(h.keyCount, uint64(h.blockKeys))
	if h.blockCount != wantBlocks {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: invalid V3 compact lookup block count")
	}
	dirLen, overflow := checkedMul(h.blockCount, uint64(h.keySize)+eventLogV3LookupV2BlockTail)
	if overflow || dirLen != h.blockDirLen {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: invalid V3 compact lookup directory length")
	}
	total, overflow := checkedAdd(eventLogV3LookupV2HeaderSize, h.blockDirLen)
	if overflow {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: V4 compact lookup length overflow")
	}
	total, overflow = checkedAdd(total, h.keyDataLen)
	if overflow {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: V4 compact lookup length overflow")
	}
	total, overflow = checkedAdd(total, h.postingDataLen)
	if overflow || total != length {
		return eventLogV3LookupV2Header{}, errors.New("snapshots: invalid V3 compact lookup section length")
	}
	return h, nil
}

func readEventLogV3LookupV2Block(file io.ReaderAt, offset uint64, h eventLogV3LookupV2Header, index uint64) (eventLogV3LookupV2Block, error) {
	if index >= h.blockCount {
		return eventLogV3LookupV2Block{}, errors.New("snapshots: V4 compact lookup block outside directory")
	}
	entrySize := uint64(h.keySize) + eventLogV3LookupV2BlockTail
	entryOff := offset + eventLogV3LookupV2HeaderSize + index*entrySize
	raw := make([]byte, entrySize)
	if _, err := file.ReadAt(raw, int64(entryOff)); err != nil {
		return eventLogV3LookupV2Block{}, err
	}
	tail := raw[h.keySize:]
	block := eventLogV3LookupV2Block{
		firstKey: append([]byte(nil), raw[:h.keySize]...), dataOff: binary.BigEndian.Uint64(tail[0:8]),
		dataLen: binary.BigEndian.Uint32(tail[8:12]), rawLen: binary.BigEndian.Uint32(tail[12:16]),
		checksum: binary.BigEndian.Uint32(tail[16:20]), keyCount: binary.BigEndian.Uint32(tail[20:24]),
		entryCRC: binary.BigEndian.Uint32(tail[24:28]),
	}
	entryCRC := crc32.NewIEEE()
	_, _ = entryCRC.Write(raw[:h.keySize])
	_, _ = entryCRC.Write(tail[:24])
	if block.entryCRC != entryCRC.Sum32() {
		return eventLogV3LookupV2Block{}, errors.New("snapshots: V4 compact lookup directory entry checksum mismatch")
	}
	if block.keyCount == 0 || block.keyCount > h.blockKeys {
		return eventLogV3LookupV2Block{}, errors.New("snapshots: invalid V3 compact lookup key count")
	}
	maxRawLen := uint64(block.keyCount) * (uint64(h.keySize) + 4*binary.MaxVarintLen64 + 4)
	if uint64(block.rawLen) > maxRawLen {
		return eventLogV3LookupV2Block{}, errors.New("snapshots: V4 compact lookup key block decoded length is excessive")
	}
	return block, nil
}

func readEventLogV3LookupV2Records(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block) ([]eventLogV3LookupV2Record, uint64, error) {
	records, _, _, storedLen, err := decodeEventLogV3LookupV2Block(file, offset, length, h, block, true)
	if err != nil {
		return nil, 0, err
	}
	return records, storedLen, nil
}

func readEventLogV3LookupV2KeySlab(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block) ([]byte, uint32, uint64, error) {
	return readEventLogV3LookupV2KeySlabWithScratch(file, offset, length, h, block, nil, nil, nil)
}

func readEventLogV3LookupV2KeySlabWithScratch(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block, storedScratch, decodedScratch, slabScratch *[]byte) ([]byte, uint32, uint64, error) {
	_, keySlab, keyCount, storedLen, err := decodeEventLogV3LookupV2BlockWithScratch(file, offset, length, h, block, false, storedScratch, decodedScratch, slabScratch)
	if err != nil {
		return nil, 0, 0, err
	}
	return keySlab, keyCount, storedLen, nil
}

func decodeEventLogV3LookupV2Block(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block, wantRecords bool) ([]eventLogV3LookupV2Record, []byte, uint32, uint64, error) {
	return decodeEventLogV3LookupV2BlockWithScratch(file, offset, length, h, block, wantRecords, nil, nil, nil)
}

func decodeEventLogV3LookupV2BlockWithScratch(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block, wantRecords bool, storedScratch, decodedScratch, slabScratch *[]byte) ([]eventLogV3LookupV2Record, []byte, uint32, uint64, error) {
	keyDataStart := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen
	postingStart := keyDataStart + h.keyDataLen
	storedLen := uint64(block.dataLen &^ eventLogV3LookupV2StoredRaw)
	if block.dataOff < keyDataStart || block.dataOff > postingStart || storedLen > postingStart-block.dataOff {
		return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup key block outside key data")
	}
	var stored []byte
	if storedScratch != nil {
		if cap(*storedScratch) < int(storedLen) {
			*storedScratch = make([]byte, int(storedLen))
		}
		stored = (*storedScratch)[:int(storedLen)]
		if _, err := file.ReadAt(stored, int64(block.dataOff)); err != nil {
			return nil, nil, 0, 0, err
		}
	} else {
		var err error
		stored, err = readEventLogPayloadAt(file, block.dataOff, storedLen, postingStart)
		if err != nil {
			return nil, nil, 0, 0, err
		}
	}
	decoded := stored
	if block.dataLen&eventLogV3LookupV2StoredRaw == 0 {
		_, dec, err := cbCodec()
		if err != nil {
			return nil, nil, 0, 0, err
		}
		if decodedScratch != nil {
			if cap(*decodedScratch) < int(block.rawLen) {
				*decodedScratch = make([]byte, 0, int(block.rawLen))
			}
			decoded, err = dec.DecodeAll(stored, (*decodedScratch)[:0])
			if err != nil {
				return nil, nil, 0, 0, err
			}
			*decodedScratch = decoded
		} else {
			decoded, err = dec.DecodeAll(stored, make([]byte, 0, int(block.rawLen)))
			if err != nil {
				return nil, nil, 0, 0, err
			}
		}
	}
	if uint64(len(decoded)) != uint64(block.rawLen) || crc32.ChecksumIEEE(decoded) != block.checksum {
		return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup key block checksum mismatch")
	}
	cursor := 0
	keySize := int(h.keySize)
	needSlab := int(block.keyCount) * keySize
	var keySlab []byte
	if slabScratch != nil {
		if cap(*slabScratch) < needSlab {
			*slabScratch = make([]byte, needSlab)
		}
		keySlab = (*slabScratch)[:needSlab]
	} else {
		keySlab = make([]byte, needSlab)
	}
	var records []eventLogV3LookupV2Record
	if wantRecords {
		records = make([]eventLogV3LookupV2Record, 0, block.keyCount)
	}
	var previous []byte
	for i := uint32(0); i < block.keyCount; i++ {
		prefix, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
		if err != nil || prefix > uint64(len(previous)) || prefix > uint64(h.keySize) {
			return nil, nil, 0, 0, errors.New("snapshots: invalid V3 compact lookup key prefix")
		}
		suffixLen := keySize - int(prefix)
		if suffixLen > len(decoded)-cursor {
			return nil, nil, 0, 0, io.ErrUnexpectedEOF
		}
		keyOff := int(i) * keySize
		key := keySlab[keyOff : keyOff+keySize : keyOff+keySize]
		copy(key, previous[:prefix])
		copy(key[prefix:], decoded[cursor:cursor+suffixLen])
		cursor += suffixLen
		postingOff, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		postingLen, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		postingCount, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
		if err != nil {
			return nil, nil, 0, 0, err
		}
		if len(decoded)-cursor < 4 {
			return nil, nil, 0, 0, io.ErrUnexpectedEOF
		}
		checksum := binary.BigEndian.Uint32(decoded[cursor : cursor+4])
		cursor += 4
		if postingOff > h.postingDataLen || postingLen > h.postingDataLen-postingOff || postingStart+postingOff+postingLen > offset+length {
			return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup postings outside section")
		}
		if postingCount > postingLen {
			return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup posting count exceeds encoded bytes")
		}
		if i == 0 && !bytes.Equal(key, block.firstKey) {
			return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup first key mismatch")
		}
		if i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup keys not sorted")
		}
		if wantRecords {
			records = append(records, eventLogV3LookupV2Record{key: key, postingOff: postingOff, postingLen: postingLen, postingCount: postingCount, checksum: checksum})
		}
		previous = key
	}
	if cursor != len(decoded) {
		return nil, nil, 0, 0, errors.New("snapshots: V4 compact lookup key block trailing bytes")
	}
	return records, keySlab, block.keyCount, storedLen, nil
}

func readEventLogV3LookupV2Rows(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows uint64) ([]uint64, error) {
	return readEventLogV3LookupV2RowsInRange(file, offset, length, size, keySize, want, maxRows, 0, maxRows)
}

func readEventLogV3LookupV2RowsInRange(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return nil, err
	}
	lo, hi := uint64(0), h.blockCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		block, err := readEventLogV3LookupV2Block(file, offset, h, mid)
		if err != nil {
			return nil, err
		}
		if bytes.Compare(block.firstKey, want) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return nil, nil
	}
	block, err := readEventLogV3LookupV2Block(file, offset, h, lo-1)
	if err != nil {
		return nil, err
	}
	records, _, err := readEventLogV3LookupV2Records(file, offset, length, h, block)
	if err != nil {
		return nil, err
	}
	idx := sort.Search(len(records), func(i int) bool { return bytes.Compare(records[i].key, want) >= 0 })
	if idx == len(records) || !bytes.Equal(records[idx].key, want) {
		return nil, nil
	}
	record := records[idx]
	return readEventLogV3LookupV2RecordRowsInRange(file, offset, length, h, record, maxRows, fromRow, toRow)
}

func readEventLogV3LookupV2RecordRows(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, record eventLogV3LookupV2Record, maxRows uint64) ([]uint64, error) {
	return readEventLogV3LookupV2RecordRowsInRange(file, offset, length, h, record, maxRows, 0, maxRows)
}

func readEventLogV3LookupV2RecordRowsInRange(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, record eventLogV3LookupV2Record, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	if record.postingCount > maxRows || record.postingCount > uint64(math.MaxInt/8) {
		return nil, errors.New("snapshots: V4 compact lookup posting count exceeds safe row limit")
	}
	postingStart := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen + h.keyDataLen
	raw, err := readEventLogPayloadAt(file, postingStart+record.postingOff, record.postingLen, offset+length)
	if err != nil {
		return nil, err
	}
	if crc32.ChecksumIEEE(raw) != record.checksum {
		return nil, errors.New("snapshots: V4 compact lookup posting checksum mismatch")
	}
	capRows := eventLogPostingRangeInitialCap(record.postingCount, maxRows, fromRow, toRow)
	rows := make([]uint64, 0, capRows)
	br := bytes.NewReader(raw)
	var previous uint64
	for i := uint64(0); i < record.postingCount; i++ {
		value, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, err
		}
		if i > 0 {
			if value == 0 || math.MaxUint64-previous < value {
				return nil, errors.New("snapshots: V4 compact lookup posting delta invalid")
			}
			value += previous
		}
		if value >= maxRows {
			return nil, errors.New("snapshots: V4 compact lookup posting row outside segment")
		}
		if value >= fromRow && value < toRow {
			rows = append(rows, value)
		}
		previous = value
	}
	if br.Len() != 0 {
		return nil, errors.New("snapshots: V4 compact lookup posting trailing bytes")
	}
	return compactSparseUint64Slice(rows), nil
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

// compactSparseUint64Slice trims disproportionately over-provisioned posting
// slices before multi-key union merges retain them simultaneously in memory.
func compactSparseUint64Slice(rows []uint64) []uint64 {
	if len(rows) == 0 {
		return nil
	}
	if cap(rows) > len(rows)*4 && cap(rows)-len(rows) >= eventLogSparseCompactMinSlack {
		return append([]uint64(nil), rows...)
	}
	return rows
}

func readEventLogV3LookupCounts(file io.ReaderAt, offset, length, size uint64, keySize int) (uint64, uint64, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return 0, 0, err
	}
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		h, err := readEventLogLookupV5Header(file, offset, length, size, physKeySize, unified)
		return h.keyCount, h.blockCount, err
	}
	if format == eventLogLookupV4Format {
		h, err := readEventLogLookupV4Header(file, offset, length, size, keySize)
		return h.keyCount, h.blockCount, err
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	return h.keyCount, h.blockCount, err
}

func readEventLogV3LookupRows(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows uint64) ([]uint64, error) {
	return readEventLogV3LookupRowsInRange(file, offset, length, size, keySize, want, maxRows, 0, maxRows)
}

func readEventLogV3LookupRowsInRange(file io.ReaderAt, offset, length, size uint64, keySize int, want []byte, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return nil, err
	}
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readEventLogLookupV5RowsInRange(file, offset, length, size, physKeySize, unified, want, maxRows, fromRow, toRow)
	}
	if format == eventLogLookupV4Format {
		return readEventLogLookupV4RowsInRange(file, offset, length, size, keySize, want, maxRows, fromRow, toRow)
	}
	return readEventLogV3LookupV2RowsInRange(file, offset, length, size, keySize, want, maxRows, fromRow, toRow)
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
	reader, err := openEventLogV3Reader(file, header.version, *header.v3, size)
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
		if reader.version >= EventLogSegmentV5Version {
			storedLen := frame.dataLen &^ eventLogV5FrameStoredRaw
			isRaw := frame.dataLen&eventLogV5FrameStoredRaw != 0
			if frame.firstRow != nextRow || frame.rowCount != expectedRows || frame.dataOff != nextRowOffset || (isRaw && storedLen != frame.rawLen) {
				return fmt.Errorf("snapshots: V5 row frame %d metadata mismatch", i)
			}
			nextRow += uint64(frame.rowCount)
			nextRowOffset += uint64(storedLen)
		} else {
			if frame.firstRow != nextRow || frame.rowCount != expectedRows || frame.dataOff != nextRowOffset || frame.rawLen != frame.dataLen {
				return fmt.Errorf("snapshots: V4 row frame %d metadata mismatch", i)
			}
			nextRow += uint64(frame.rowCount)
			nextRowOffset += uint64(frame.dataLen)
		}
	}
	if nextRow != header.rowCount || nextRowOffset != reader.header.rowDataOffset+reader.header.rowDataLength {
		return errors.New("snapshots: V4 row frames do not cover row section")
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
			return fmt.Errorf("snapshots: V4 payload frame %d metadata mismatch", i)
		}
		nextPayloadRow += uint64(frame.rowCount)
		nextPayloadOffset += uint64(frame.dataLen)
	}
	if nextPayloadRow != header.rowCount || nextPayloadOffset != reader.header.payloadDataOffset+reader.header.payloadDataLength {
		return errors.New("snapshots: V4 payload frames do not cover payload section")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	blockNumbers, err := readEventLogV4BlockNumbers(file, reader, ref)
	if err != nil {
		return err
	}
	if reader.addressCount > uint64(math.MaxInt) || reader.topicCount > uint64(math.MaxInt) {
		return errors.New("snapshots: V4 lookup dictionary exceeds platform limits")
	}
	addressCounts := make([]uint64, int(reader.addressCount))
	var topicCounts []uint64
	var topicPositions []uint64
	var topicCounts4 [][4]uint64
	var topicExtraCounts map[eventLogV6UnifiedTopicPosKey]uint64
	if reader.version >= EventLogSegmentV6Version {
		topicCounts4 = make([][4]uint64, int(reader.topicCount))
	} else {
		topicCounts = make([]uint64, int(reader.topicCount))
		topicPositions = make([]uint64, int(reader.topicCount))
		for i := range topicPositions {
			topicPositions[i] = math.MaxUint64
		}
	}
	payloads := eventLogV4PayloadVerifier{file: file, reader: reader}
	var previous eventLogIndexEntry
	var previousRow eventLogV3Row
	havePrevious := false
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
		if payloads.loaded && row.payloadFrame != payloads.frameIndex {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		if row.blockID >= reader.blockCount ||
			(reader.version == EventLogSegmentV8Version && row.txID != 0) ||
			(reader.version != EventLogSegmentV8Version && row.txID >= reader.txCount) ||
			row.addressID >= reader.addressCount ||
			row.payloadFrame >= reader.payloadFrames {
			return fmt.Errorf("snapshots: V%d event log %q row %d dictionary id outside bounds", reader.version, ref.Path, i)
		}
		entry := eventLogIndexEntry{blockNum: blockNumbers[row.blockID], txIndex: row.txIndex, logIndex: row.logIndex}
		if havePrevious && compareEventLogEntries(previous, entry) >= 0 {
			return errors.New("snapshots: V4 rows not strictly ordered")
		}
		if !havePrevious {
			if row.blockID != 0 || row.txID != 0 {
				return errors.New("snapshots: V4 first row does not start at dictionary id zero")
			}
		} else {
			if row.blockID > previousRow.blockID+1 || row.txID > previousRow.txID+1 {
				return errors.New("snapshots: V4 row dictionary ids contain a gap")
			}
		}
		havePrevious, previous = true, entry
		previousRow = row
		if addressCounts[row.addressID] == math.MaxUint64 {
			return errors.New("snapshots: V4 address posting count overflow")
		}
		addressCounts[row.addressID]++
		for position, topicID := range row.topicIDs {
			if topicID >= reader.topicCount {
				return fmt.Errorf("snapshots: V4 event log %q row %d topic dictionary id outside bounds", ref.Path, i)
			}
			if reader.version >= EventLogSegmentV6Version {
				if position < 4 {
					if topicCounts4[topicID][position] == math.MaxUint64 {
						return errors.New("snapshots: V6 topic posting count overflow")
					}
					topicCounts4[topicID][position]++
				} else {
					if topicExtraCounts == nil {
						topicExtraCounts = make(map[eventLogV6UnifiedTopicPosKey]uint64)
					}
					k := eventLogV6UnifiedTopicPosKey{topicID: topicID, pos: uint64(position)}
					if topicExtraCounts[k] == math.MaxUint64 {
						return errors.New("snapshots: V6 topic posting count overflow")
					}
					topicExtraCounts[k]++
				}
			} else {
				if topicPositions[topicID] == math.MaxUint64 {
					topicPositions[topicID] = uint64(position)
				} else if topicPositions[topicID] != uint64(position) {
					return fmt.Errorf("snapshots: V4 event log %q row %d topic dictionary position mismatch", ref.Path, i)
				}
				if topicCounts[topicID] == math.MaxUint64 {
					return errors.New("snapshots: V4 topic posting count overflow")
				}
				topicCounts[topicID]++
			}
		}
		if err := payloads.verify(i, row); err != nil {
			return fmt.Errorf("snapshots: V4 event log %q row %d: %w", ref.Path, i, err)
		}
		if hook := testOnEventLogV3CheckRowHook; hook != nil {
			hook(1, i)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := payloads.finish(); err != nil {
		return fmt.Errorf("snapshots: V4 event log %q payload coverage: %w", ref.Path, err)
	}
	if header.rowCount == 0 {
		if reader.blockCount != 0 || reader.txCount != 0 || reader.addressCount != 0 || reader.topicCount != 0 {
			return errors.New("snapshots: V4 empty event-log segment has non-empty dictionaries")
		}
	} else if reader.version == EventLogSegmentV8Version {
		if previousRow.blockID+1 != reader.blockCount || reader.txCount != 0 {
			return errors.New("snapshots: V8 row dictionary ids do not cover block dictionary")
		}
	} else if previousRow.blockID+1 != reader.blockCount || previousRow.txID+1 != reader.txCount {
		return errors.New("snapshots: V4 row dictionary ids do not cover block/transaction dictionaries")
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
	var expectedTopic eventLogV4ExpectedPostings
	var expectedUnifiedTopics *eventLogV6ExpectedUnifiedTopics
	var unifiedTopicCursors4 [][4]uint64
	var unifiedTopicExtraCursors map[eventLogV6UnifiedTopicPosKey]uint64
	if reader.version >= EventLogSegmentV6Version {
		expectedUnifiedTopics, err = allocateEventLogV6UnifiedTopics(topicCounts4, topicExtraCounts)
		if err != nil {
			return err
		}
		unifiedTopicCursors4 = make([][4]uint64, len(expectedUnifiedTopics.offsets4))
		copy(unifiedTopicCursors4, expectedUnifiedTopics.offsets4)
		if len(expectedUnifiedTopics.extraRanges) > 0 {
			unifiedTopicExtraCursors = make(map[eventLogV6UnifiedTopicPosKey]uint64, len(expectedUnifiedTopics.extraRanges))
			for k, rng := range expectedUnifiedTopics.extraRanges {
				unifiedTopicExtraCursors[k] = rng[0]
			}
		}
	} else {
		expectedTopic, err = allocateEventLogV4Postings(topicCounts)
		if err != nil {
			return err
		}
	}
	// A second row-frame pass fills exact posting lists into one flat allocation
	// per lookup. The expensive payload and dictionary checks above are not
	// repeated. This trades a small sequential row read for eliminating the old
	// per-row address/topic materialization and random compact-dictionary reads.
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
		if row.addressID >= expectedAddress.keyCount() {
			return errors.New("snapshots: V4 address dictionary changed between validation passes")
		}
		addressCursor := addressCounts[row.addressID]
		if addressCursor >= expectedAddress.offsets[row.addressID+1] {
			return errors.New("snapshots: V4 address posting count changed between validation passes")
		}
		expectedAddress.rows[addressCursor] = i
		addressCounts[row.addressID]++
		if reader.version >= EventLogSegmentV6Version {
			for position, topicID := range row.topicIDs {
				if topicID >= expectedUnifiedTopics.keyCount {
					return errors.New("snapshots: V6 topic dictionary changed between validation passes")
				}
				if position < 4 {
					c := unifiedTopicCursors4[topicID][position]
					if c >= expectedUnifiedTopics.ends4[topicID][position] {
						return errors.New("snapshots: V6 topic posting count changed between validation passes")
					}
					expectedUnifiedTopics.rows[c] = i
					unifiedTopicCursors4[topicID][position]++
				} else {
					k := eventLogV6UnifiedTopicPosKey{topicID: topicID, pos: uint64(position)}
					rng, ok := expectedUnifiedTopics.extraRanges[k]
					c := unifiedTopicExtraCursors[k]
					if !ok || c >= rng[1] {
						return errors.New("snapshots: V6 topic extra posting count changed between validation passes")
					}
					expectedUnifiedTopics.rows[c] = i
					unifiedTopicExtraCursors[k] = c + 1
				}
			}
		} else {
			for _, topicID := range row.topicIDs {
				if topicID >= expectedTopic.keyCount() {
					return errors.New("snapshots: V4 topic dictionary changed between validation passes")
				}
				topicCursor := topicCounts[topicID]
				if topicCursor >= expectedTopic.offsets[topicID+1] {
					return errors.New("snapshots: V4 topic posting count changed between validation passes")
				}
				expectedTopic.rows[topicCursor] = i
				topicCounts[topicID]++
			}
		}
		if hook := testOnEventLogV3CheckRowHook; hook != nil {
			hook(2, i)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if !expectedAddress.filled(addressCounts) {
		return errors.New("snapshots: V4 posting counts changed between validation passes")
	}
	if reader.version >= EventLogSegmentV6Version {
		for id := range unifiedTopicCursors4 {
			if unifiedTopicCursors4[id] != expectedUnifiedTopics.ends4[id] {
				return errors.New("snapshots: V6 topic posting counts changed between validation passes")
			}
		}
		for k, rng := range expectedUnifiedTopics.extraRanges {
			if unifiedTopicExtraCursors[k] != rng[1] {
				return errors.New("snapshots: V6 topic extra posting counts changed between validation passes")
			}
		}
	} else if !expectedTopic.filled(topicCounts) {
		return errors.New("snapshots: V4 posting counts changed between validation passes")
	}
	postingFillDuration := time.Since(postingFillStarted)
	lookupStarted := time.Now()
	switch reader.version {
	case EventLogSegmentV6Version, EventLogSegmentV7Version, EventLogSegmentV8Version:
		if err := checkEventLogLookupV5AddressPostingsContext(ctx, file, header.v3.addressIndexOffset, header.v3.addressIndexLength, size, header.rowCount, expectedAddress); err != nil {
			return fmt.Errorf("snapshots: V%d event log %q: %w", reader.version, ref.Path, err)
		}
		if err := checkEventLogLookupV5UnifiedTopicPostingsContext(ctx, file, header.v3.topicIndexOffset, header.v3.topicIndexLength, size, header.rowCount, expectedUnifiedTopics); err != nil {
			return fmt.Errorf("snapshots: V%d event log %q: %w", reader.version, ref.Path, err)
		}
	case EventLogSegmentV5Version:
		if err := checkEventLogLookupV4PostingsContext(ctx, file, header.v3.addressIndexOffset, header.v3.addressIndexLength, size, eventLogAddressLookupKeySize, header.rowCount, "address", expectedAddress, nil); err != nil {
			return fmt.Errorf("snapshots: V5 event log %q: %w", ref.Path, err)
		}
		if err := checkEventLogLookupV4PostingsContext(ctx, file, header.v3.topicIndexOffset, header.v3.topicIndexLength, size, eventLogTopicLookupKeySize, header.rowCount, "topic", expectedTopic, topicPositions); err != nil {
			return err
		}
	default:
		if err := checkEventLogV4LookupPostingsContext(ctx, file, header.v3.addressIndexOffset, header.v3.addressIndexLength, size, eventLogAddressLookupKeySize, header.rowCount, "address", expectedAddress, nil); err != nil {
			return fmt.Errorf("snapshots: V4 event log %q: %w", ref.Path, err)
		}
		if err := checkEventLogV4LookupPostingsContext(ctx, file, header.v3.topicIndexOffset, header.v3.topicIndexLength, size, eventLogTopicLookupKeySize, header.rowCount, "topic", expectedTopic, topicPositions); err != nil {
			return err
		}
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
		return nil, errors.New("snapshots: V4 block dictionary exceeds platform limits")
	}
	rawLength, overflow := checkedMul(reader.blockCount, 8+common.HashLength)
	if overflow || rawLength > uint64(math.MaxInt) {
		return nil, errors.New("snapshots: V4 block dictionary length overflow")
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
			return nil, errors.New("snapshots: V4 block dictionary entry outside segment")
		}
		if i > 0 && numbers[i] <= numbers[i-1] {
			return nil, errors.New("snapshots: V4 block dictionary is not strictly ordered")
		}
		if reader.version == EventLogSegmentV8Version && bytes.Equal(raw[i*entrySize+8:(i+1)*entrySize], zeroHash[:]) {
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
	decoded    []byte
	nextOffset uint64
	rows       uint64
}

func (v *eventLogV4PayloadVerifier) verify(rowIndex uint64, row eventLogV3Row) error {
	if !v.loaded || row.payloadFrame != v.frameIndex {
		if err := v.finishFrame(); err != nil {
			return err
		}
		expectedFrame := uint64(0)
		if v.loaded {
			expectedFrame = v.frameIndex + 1
		}
		if row.payloadFrame != expectedFrame {
			return errors.New("snapshots: V4 payload frame sequence is not contiguous")
		}
		frame, err := readEventLogV3FrameAt(v.file, v.reader.header.payloadDirOffset, row.payloadFrame, v.reader.payloadFrames)
		if err != nil {
			return err
		}
		compressed, err := readEventLogPayloadAt(v.file, frame.dataOff, uint64(frame.dataLen), v.reader.header.payloadDataOffset+v.reader.header.payloadDataLength)
		if err != nil {
			return err
		}
		_, decoder, err := cbCodec()
		if err != nil {
			return err
		}
		decoded, err := decoder.DecodeAll(compressed, make([]byte, 0, int(frame.rawLen)))
		if err != nil {
			return err
		}
		if len(decoded) != int(frame.rawLen) || crc32.ChecksumIEEE(decoded) != frame.checksum {
			return errors.New("snapshots: V4 payload frame content mismatch")
		}
		if frame.firstRow != rowIndex {
			return errors.New("snapshots: V4 payload frame first row mismatch")
		}
		v.loaded, v.frameIndex, v.frame, v.decoded = true, row.payloadFrame, frame, decoded
		v.nextOffset, v.rows = 0, 0
	}
	if rowIndex != v.frame.firstRow+v.rows || v.rows >= uint64(v.frame.rowCount) {
		return errors.New("snapshots: V4 payload frame row coverage mismatch")
	}
	if row.payloadOffset != v.nextOffset {
		return errors.New("snapshots: V4 payload slices are not contiguous")
	}
	end, overflow := checkedAdd(row.payloadOffset, row.payloadLength)
	if overflow || end > uint64(len(v.decoded)) {
		return errors.New("snapshots: V4 payload slice outside frame")
	}
	var log corepb.TransactionInfo_Log
	if v.reader.version == EventLogSegmentV7Version || v.reader.version == EventLogSegmentV8Version {
		if err := decodeEventLogV7Payload(v.decoded[row.payloadOffset:end], &log); err != nil {
			return err
		}
	} else {
		if err := proto.Unmarshal(v.decoded[row.payloadOffset:end], &log); err != nil {
			return err
		}
	}
	if len(log.GetAddress()) != 0 || len(log.GetTopics()) != 0 {
		return errors.New("snapshots: V4 stripped payload contains address or topics")
	}
	v.nextOffset, v.rows = end, v.rows+1
	return nil
}

func (v *eventLogV4PayloadVerifier) finishFrame() error {
	if !v.loaded {
		return nil
	}
	if v.rows != uint64(v.frame.rowCount) || v.nextOffset != uint64(len(v.decoded)) {
		return errors.New("snapshots: V4 payload frame is not exactly covered by rows")
	}
	return nil
}

func (v *eventLogV4PayloadVerifier) finish() error {
	if err := v.finishFrame(); err != nil {
		return err
	}
	if v.reader.header.rowCount == 0 {
		if v.loaded {
			return errors.New("snapshots: V4 empty segment has payload data")
		}
		return nil
	}
	if !v.loaded || v.frameIndex+1 != v.reader.payloadFrames {
		return errors.New("snapshots: V4 payload frames are not exactly covered")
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
			return eventLogV4ExpectedPostings{}, errors.New("snapshots: V4 posting count overflow")
		}
		counts[i] = offsets[i]
	}
	offsets[len(counts)] = total
	if total > uint64(math.MaxInt) {
		return eventLogV4ExpectedPostings{}, errors.New("snapshots: V4 postings exceed platform limits")
	}
	return eventLogV4ExpectedPostings{offsets: offsets, rows: make([]uint64, int(total))}, nil
}

func checkEventLogV4LookupPostings(file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64, name string, expected eventLogV4ExpectedPostings, topicPositions []uint64) error {
	return checkEventLogV4LookupPostingsContext(context.Background(), file, offset, length, size, keySize, maxRows, name, expected, topicPositions)
}

func checkEventLogV4LookupPostingsContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64, name string, expected eventLogV4ExpectedPostings, topicPositions []uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return err
	}
	if h.keyCount != expected.keyCount() {
		return fmt.Errorf("snapshots: V4 %s lookup key count %d, want %d", name, h.keyCount, expected.keyCount())
	}
	expectedKeyOff := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen
	var expectedPostingOff, keyID uint64
	var keyBlockStoredScratch, keyBlockDecodedScratch, postingScratch []byte
	previousKey := make([]byte, keySize)
	havePreviousKey := false
	postingDataStart := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen + h.keyDataLen
	if postingDataStart > uint64(math.MaxInt64) || h.postingDataLen > uint64(math.MaxInt64) {
		return errors.New("snapshots: V4 compact lookup posting section exceeds int64 limits")
	}
	postingSource := eventLogV4ValidationPostingSource{source: io.NewSectionReader(file, int64(postingDataStart), int64(h.postingDataLen))}
	postingReader := acquireEventLogV4ValidationReader(&postingSource)
	defer releaseEventLogV4ValidationReader(&postingReader)
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		block, err := readEventLogV3LookupV2Block(file, offset, h, i)
		if err != nil {
			return err
		}
		storedLen := uint64(block.dataLen &^ eventLogV3LookupV2StoredRaw)
		if block.dataOff != expectedKeyOff {
			return fmt.Errorf("snapshots: V4 %s lookup key blocks are not contiguous", name)
		}
		expectedKeyOff += storedLen
		decoded, err := readEventLogV4LookupKeyBlock(file, offset, length, h, block, &keyBlockStoredScratch, &keyBlockDecodedScratch)
		if err != nil {
			return err
		}
		cursor := 0
		blockPreviousKey := make([]byte, keySize)
		blockKey := make([]byte, keySize)
		blockHasPrevious := false
		for within := uint32(0); within < block.keyCount; within++ {
			if within&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			prefix, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
			if err != nil || prefix > uint64(keySize) || (!blockHasPrevious && prefix != 0) {
				return errors.New("snapshots: invalid V3 compact lookup key prefix")
			}
			if blockHasPrevious && prefix > uint64(len(blockPreviousKey)) {
				return errors.New("snapshots: invalid V3 compact lookup key prefix")
			}
			suffixLength := keySize - int(prefix)
			if suffixLength > len(decoded)-cursor {
				return io.ErrUnexpectedEOF
			}
			copy(blockKey[:prefix], blockPreviousKey[:prefix])
			copy(blockKey[prefix:], decoded[cursor:cursor+suffixLength])
			cursor += suffixLength
			postingOff, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
			if err != nil {
				return err
			}
			postingLen, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
			if err != nil {
				return err
			}
			postingCount, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
			if err != nil {
				return err
			}
			if len(decoded)-cursor < 4 {
				return io.ErrUnexpectedEOF
			}
			postingChecksum := binary.BigEndian.Uint32(decoded[cursor : cursor+4])
			cursor += 4
			if postingOff > h.postingDataLen || postingLen > h.postingDataLen-postingOff || postingCount > postingLen {
				return errors.New("snapshots: V4 compact lookup postings outside section")
			}
			if within == 0 && !bytes.Equal(blockKey, block.firstKey) {
				return errors.New("snapshots: V4 compact lookup first key mismatch")
			}
			if blockHasPrevious && bytes.Compare(blockPreviousKey, blockKey) >= 0 {
				return errors.New("snapshots: V4 compact lookup keys not sorted")
			}
			if keyID >= expected.keyCount() {
				return fmt.Errorf("snapshots: V4 %s lookup contains too many keys", name)
			}
			if havePreviousKey && bytes.Compare(previousKey, blockKey) >= 0 {
				return fmt.Errorf("snapshots: V4 %s lookup blocks are not strictly sorted", name)
			}
			if postingOff != expectedPostingOff {
				return fmt.Errorf("snapshots: V4 %s lookup postings are not contiguous", name)
			}
			expectedPostingOff += postingLen
			want := expected.rowsFor(keyID)
			if len(want) == 0 {
				return fmt.Errorf("snapshots: V4 %s lookup dictionary id %d is unused", name, keyID)
			}
			if postingCount != uint64(len(want)) {
				return fmt.Errorf("snapshots: V4 %s lookup posting count for dictionary id %d is %d, want %d", name, keyID, postingCount, len(want))
			}
			if topicPositions != nil {
				position := binary.BigEndian.Uint64(blockKey[:8])
				if keyID >= uint64(len(topicPositions)) || topicPositions[keyID] == math.MaxUint64 || position != topicPositions[keyID] {
					return fmt.Errorf("snapshots: V4 topic dictionary position mismatch at id %d", keyID)
				}
			}
			if err := checkEventLogV4PostingRowsContext(ctx, postingReader, postingLen, postingChecksum, maxRows, want, &postingScratch); err != nil {
				return fmt.Errorf("snapshots: V4 %s lookup dictionary id %d: %w", name, keyID, err)
			}
			copy(previousKey, blockKey)
			havePreviousKey = true
			blockPreviousKey, blockKey = blockKey, blockPreviousKey
			blockHasPrevious = true
			keyID++
		}
		if cursor != len(decoded) {
			return errors.New("snapshots: V4 compact lookup key block trailing bytes")
		}
	}
	if keyID != h.keyCount {
		return fmt.Errorf("snapshots: V4 %s lookup key count mismatch", name)
	}
	if expectedKeyOff != offset+eventLogV3LookupV2HeaderSize+h.blockDirLen+h.keyDataLen || expectedPostingOff != h.postingDataLen {
		return fmt.Errorf("snapshots: V4 %s lookup data coverage mismatch", name)
	}
	return nil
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

func readEventLogV4LookupKeyBlock(file io.ReaderAt, offset, length uint64, h eventLogV3LookupV2Header, block eventLogV3LookupV2Block, storedScratch, decodedScratch *[]byte) ([]byte, error) {
	keyDataStart := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen
	postingStart := keyDataStart + h.keyDataLen
	storedLength := uint64(block.dataLen &^ eventLogV3LookupV2StoredRaw)
	if block.dataOff < keyDataStart || block.dataOff > postingStart || storedLength > postingStart-block.dataOff || postingStart > offset+length {
		return nil, errors.New("snapshots: V4 compact lookup key block outside key data")
	}
	if storedLength > uint64(math.MaxInt) {
		return nil, errors.New("snapshots: V4 compact lookup key block exceeds platform limits")
	}
	if cap(*storedScratch) < int(storedLength) {
		*storedScratch = make([]byte, int(storedLength))
	}
	stored := (*storedScratch)[:int(storedLength)]
	if _, err := file.ReadAt(stored, int64(block.dataOff)); err != nil {
		return nil, err
	}
	decoded := stored
	if block.dataLen&eventLogV3LookupV2StoredRaw == 0 {
		_, decoder, err := cbCodec()
		if err != nil {
			return nil, err
		}
		if cap(*decodedScratch) < int(block.rawLen) {
			*decodedScratch = make([]byte, 0, int(block.rawLen))
		}
		decoded, err = decoder.DecodeAll(stored, (*decodedScratch)[:0])
		if err != nil {
			return nil, err
		}
		*decodedScratch = decoded
	}
	if len(decoded) != int(block.rawLen) || crc32.ChecksumIEEE(decoded) != block.checksum {
		return nil, errors.New("snapshots: V4 compact lookup key block checksum mismatch")
	}
	return decoded, nil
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
		return 0, errors.New("snapshots: V4 compact lookup uvarint overflows")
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
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readAllEventLogLookupV5Context(ctx, file, offset, length, size, physKeySize, unified, maxRows)
	}
	if format == eventLogLookupV4Format {
		return readAllEventLogLookupV4Context(ctx, file, offset, length, size, keySize, maxRows)
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]uint64, h.keyCount)
	var previous []byte
	expectedKeyOff := offset + eventLogV3LookupV2HeaderSize + h.blockDirLen
	var expectedPostingOff uint64
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, err := readEventLogV3LookupV2Block(file, offset, h, i)
		if err != nil {
			return nil, err
		}
		storedLen := uint64(block.dataLen &^ eventLogV3LookupV2StoredRaw)
		if block.dataOff != expectedKeyOff {
			return nil, errors.New("snapshots: V4 compact lookup key blocks are not contiguous")
		}
		expectedKeyOff += storedLen
		records, _, err := readEventLogV3LookupV2Records(file, offset, length, h, block)
		if err != nil {
			return nil, err
		}
		for rIdx, record := range records {
			if rIdx&63 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, record.key) >= 0 {
				return nil, errors.New("snapshots: V4 compact lookup blocks not strictly sorted")
			}
			if record.postingOff != expectedPostingOff {
				return nil, errors.New("snapshots: V4 compact lookup postings are not contiguous")
			}
			expectedPostingOff += record.postingLen
			rows, err := readEventLogV3LookupV2RecordRows(file, offset, length, h, record, maxRows)
			if err != nil {
				return nil, err
			}
			out[string(record.key)] = rows
			previous = record.key
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(out)) != h.keyCount {
		return nil, errors.New("snapshots: V4 compact lookup key count mismatch")
	}
	if expectedKeyOff != offset+eventLogV3LookupV2HeaderSize+h.blockDirLen+h.keyDataLen || expectedPostingOff != h.postingDataLen {
		return nil, errors.New("snapshots: V4 compact lookup data coverage mismatch")
	}
	return out, nil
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
	if format == eventLogLookupV5Format {
		physKeySize, unified := eventLogLookupV5Spec(keySize)
		return readEventLogLookupV5KeysContext(ctx, file, offset, length, size, physKeySize, unified)
	}
	if format == eventLogLookupV4Format {
		return readEventLogLookupV4KeysContext(ctx, file, offset, length, size, keySize)
	}
	return readEventLogV3LookupV2KeysContext(ctx, file, offset, length, size, keySize)
}

func readEventLogV3LookupV2Keys(file io.ReaderAt, offset, length, size uint64, keySize int) ([][]byte, error) {
	return readEventLogV3LookupV2KeysContext(context.Background(), file, offset, length, size, keySize)
}

func readEventLogV3LookupV2KeysContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, keySize int) ([][]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := readEventLogV3LookupV2Header(file, offset, length, size, keySize)
	if err != nil {
		return nil, err
	}
	keys := make([][]byte, 0, h.keyCount)
	var previous []byte
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, err := readEventLogV3LookupV2Block(file, offset, h, i)
		if err != nil {
			return nil, err
		}
		records, _, err := readEventLogV3LookupV2Records(file, offset, length, h, block)
		if err != nil {
			return nil, err
		}
		for rIdx, record := range records {
			if rIdx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, record.key) >= 0 {
				return nil, errors.New("snapshots: V4 compact lookup blocks not strictly sorted")
			}
			keys = append(keys, record.key)
			previous = record.key
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if uint64(len(keys)) != h.keyCount {
		return nil, errors.New("snapshots: V4 compact lookup key count mismatch")
	}
	return keys, nil
}

func writeFreshEventLogV4Index(dir string, eventRef SegmentRef, relPath string) (SegmentRef, error) {
	return writeFreshEventLogV4IndexWithScope(dir, eventRef, relPath, nil)
}

func writeFreshEventLogV4IndexWithScope(dir string, eventRef SegmentRef, relPath string, ownerScope *pendingOutputScope) (SegmentRef, error) {
	seg, err := OpenEventLogSegment(dir, eventRef)
	if err != nil {
		return SegmentRef{}, err
	}
	defer seg.Close()
	if !isEventLogCompactSegmentVersion(seg.header.version) {
		return SegmentRef{}, fmt.Errorf("snapshots: event log %q is not V4/V5", eventRef.Path)
	}
	addressKeys, err := readEventLogV3LookupKeys(seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	if err != nil {
		return SegmentRef{}, err
	}
	topicKeys, err := readEventLogV3LookupKeys(seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
	if err != nil {
		return SegmentRef{}, err
	}
	if relPath == "" {
		relPath = EventLogIndexSegmentPath(eventRef.FromTxNum, eventRef.ToTxNum)
	}
	ref := SegmentRef{Dataset: SegmentDatasetEventLog, Kind: SegmentEventLogIndex, FromTxNum: eventRef.FromTxNum, ToTxNum: eventRef.ToTxNum, Path: filepath.ToSlash(relPath)}
	if seg.header.version >= EventLogSegmentV5Version {
		addressStrings := make([]string, len(addressKeys))
		for i, k := range addressKeys {
			addressStrings[i] = string(k)
		}
		topicStrings := make([]string, len(topicKeys))
		for i, k := range topicKeys {
			topicStrings[i] = string(k)
		}
		return writeEventLogIndexV3SegmentWithScope(dir, ref, addressStrings, topicStrings, ownerScope)
	}
	addressPostings := make(map[string][]uint64, len(addressKeys))
	for _, key := range addressKeys {
		addressPostings[string(key)] = []uint64{eventRef.FromTxNum}
	}
	topicPostings := make(map[string][]uint64, len(topicKeys))
	for _, key := range topicKeys {
		topicPostings[string(key)] = []uint64{eventRef.FromTxNum}
	}
	return writeEventLogIndexSegmentWithScope(dir, ref, addressPostings, topicPostings, ownerScope)
}
