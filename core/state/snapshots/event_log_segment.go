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
	"math/bits"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	EventLogSegmentV8Version = 8

	eventLogAddressLookupKeySize = common.AddressLength
	eventLogTopicLookupKeySize   = 8 + common.HashLength
)

var (
	eventLogMagicV1    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '1', '\n'}
	eventLogMagicV2    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '2', '\n'}
	eventLogMagicV3    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '3', '\n'}
	eventLogMagicV4    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '4', '\n'}
	eventLogMagicV5    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '5', '\n'}
	eventLogMagicV6    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '6', '\n'}
	eventLogMagicV7    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '7', '\n'}
	eventLogMagicV8    = [8]byte{'g', 't', 'e', 'v', 'l', 'g', '8', '\n'}
	eventLogIndexMagic = [8]byte{'g', 't', 'e', 'v', 'l', 'x', '2', '\n'}
)

func unsupportedEventLogMagicError(magic [8]byte, path string) error {
	switch magic {
	case eventLogMagicV1, eventLogMagicV2, eventLogMagicV3, eventLogMagicV4, eventLogMagicV5, eventLogMagicV6, eventLogMagicV7:
		if path != "" {
			return fmt.Errorf("snapshots: legacy event-log segment %q (%q) is unsupported in v1.0; upgrade using tag archive/pre-v1-legacy-cleanup", path, string(bytes.TrimRight(magic[:], "\n")))
		}
		return fmt.Errorf("snapshots: legacy event-log segment format %q is unsupported in v1.0; upgrade using tag archive/pre-v1-legacy-cleanup", string(bytes.TrimRight(magic[:], "\n")))
	default:
		if path != "" {
			return fmt.Errorf("snapshots: event log %q has invalid magic", path)
		}
		return errors.New("snapshots: invalid event log segment magic")
	}
}

func unsupportedEventLogIndexMagicError(magic [8]byte, path string) error {
	if magic == eventLogIndexMagic {
		if path != "" {
			return fmt.Errorf("snapshots: legacy event-log index %q (gtevlx2) is unsupported in v1.0; upgrade using tag archive/pre-v1-legacy-cleanup", path)
		}
		return errors.New("snapshots: legacy event-log index format (gtevlx2) is unsupported in v1.0; upgrade using tag archive/pre-v1-legacy-cleanup")
	}
	if path != "" {
		return fmt.Errorf("snapshots: event log index %q has invalid magic", path)
	}
	return errors.New("snapshots: invalid event log index magic")
}

type EventLogSegment struct {
	ref         SegmentRef
	file        *os.File
	header      eventLogHeader
	size        uint64
	v3          *eventLogV3Reader
	lifecycleMu sync.Mutex
	cacheMu     sync.Mutex
	cachedBytes atomic.Int64
	closed      bool
	activeReads uint64
	closeErr    error
}

// CachedBytes returns the estimated Go heap bytes currently retained by this
// open EventLogSegment (base reader footprint plus decoded V8 row, payload,
// address, and topic dictionary caches).
func (s *EventLogSegment) CachedBytes() int {
	if s == nil {
		return 0
	}
	extra := int(s.cachedBytes.Load())
	if extra < 0 {
		extra = 0
	}
	return immutableEventLogBaseChargeBytes + extra
}

type EventLogIndexSegment struct {
	ref         SegmentRef
	file        *os.File
	header      eventLogIndexHeader
	bloomHeader eventLogTopicBloomHeader
	size        uint64
}

type EventLogIndexLookupStats struct {
	Keys                       uint64
	Postings                   uint64
	AveragePostingsPerKeyMilli uint64
	MaxPostingsPerKey          uint64
	SingletonKeys              uint64
	MultiPostingKeys           uint64
}

type EventLogIndexSegmentStats struct {
	Path      string
	FromBlock uint64
	ToBlock   uint64
	Size      uint64
	Address   EventLogIndexLookupStats
	Topic     EventLogIndexLookupStats
}

type EventLogIndexInspection struct {
	Segments []EventLogIndexSegmentStats
	Address  EventLogIndexLookupStats
	Topic    EventLogIndexLookupStats
}

type eventLogHeader struct {
	version    uint32
	headerSize uint64
	fromBlock  uint64
	toBlock    uint64
	rowCount   uint64
	v3         *eventLogV3Header
}

type eventLogIndexHeader struct {
	version            uint32
	fromBlock          uint64
	toBlock            uint64
	addressIndexOffset uint64
	addressIndexLength uint64
	topicIndexOffset   uint64
	topicIndexLength   uint64
	topicKeyCount      uint64
}

type eventLogIndexEntry struct {
	blockNum  uint64
	txIndex   uint64
	logIndex  uint64
	txHash    common.Hash
	blockHash common.Hash
	address   common.Address
}

type EventLogFilter = rawdb.EventLogFilter
type EventLog = rawdb.EventLog

func EventLogSegmentPath(fromBlock, toBlock uint64) string {
	return fmt.Sprintf("log/event-log-%d-%d.seg", fromBlock, toBlock)
}

func EventLogIndexSegmentPath(fromBlock, toBlock uint64) string {
	return fmt.Sprintf("log/event-log-index-%d-%d.idx", fromBlock, toBlock)
}

func BuildEventLogSegmentFromChain(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildEventLogSegmentFromChainWithOptions(chain, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildEventLogSegmentFromChainWithOptions(chain *rawdb.ChainDB, dir, relPath string, fromBlock, toBlock uint64, _ RestoreETLOptions) (SegmentRef, error) {
	localScope := newPendingOutputScope(dir)
	succeeded := false
	defer func() {
		if succeeded {
			localScope.Release()
			return
		}
		created := localScope.ReleaseForCleanup()
		reclaimUnreferencedBuiltOutputs(dir, nil, created...)
	}()
	ref, err := buildAnchoredEventLogFromChain(chain, toBlock, func() (SegmentRef, error) {
		return buildEventLogV8ChainReplayWithScope(chain, dir, relPath, fromBlock, toBlock, localScope)
	})
	if err != nil {
		return SegmentRef{}, err
	}
	succeeded = true
	return ref, nil
}

func BuildEventLogSegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	return BuildEventLogSegmentFromReaderWithOptions(reader, dir, relPath, fromBlock, toBlock, RestoreETLOptions{})
}

func BuildEventLogSegmentFromReaderWithOptions(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64, _ RestoreETLOptions) (SegmentRef, error) {
	return BuildEventLogV8SegmentFromReader(reader, dir, relPath, fromBlock, toBlock)
}

func BuildEventLogIndexSegmentFromEventLogSegments(dir string, eventRefs []SegmentRef, relPath string) (SegmentRef, error) {
	return BuildEventLogIndexSegmentFromEventLogSegmentsWithOptions(dir, eventRefs, relPath, RestoreETLOptions{})
}

func BuildEventLogIndexSegmentFromEventLogSegmentsWithOptions(dir string, eventRefs []SegmentRef, relPath string, _ RestoreETLOptions) (SegmentRef, error) {
	if dir == "" {
		return SegmentRef{}, errors.New("snapshots: event log index directory is empty")
	}
	eventRefs = append([]SegmentRef(nil), eventRefs...)
	sortSegments(eventRefs)
	if len(eventRefs) == 0 {
		return SegmentRef{}, errors.New("snapshots: event log index requires event-log segments")
	}
	for _, ref := range eventRefs {
		if err := validateEventLogRef(ref); err != nil {
			return SegmentRef{}, err
		}
		if err := CheckEventLogSegment(dir, ref); err != nil {
			return SegmentRef{}, fmt.Errorf("snapshots: verify event-log-index source: %w", err)
		}
	}
	if len(eventRefs) != 1 {
		return SegmentRef{}, fmt.Errorf("snapshots: V3 event-log-index requires exactly 1 companion V8 event-log segment, got %d", len(eventRefs))
	}
	fromBlock := eventRefs[0].FromTxNum
	toBlock := eventRefs[0].ToTxNum
	if relPath == "" {
		relPath = EventLogIndexSegmentPath(fromBlock, toBlock)
	}
	ref := SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: fromBlock,
		ToTxNum:   toBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSegmentRef(ref); err != nil {
		return SegmentRef{}, err
	}
	seg, err := OpenEventLogSegment(dir, eventRefs[0])
	if err != nil {
		return SegmentRef{}, err
	}
	addressKeysRaw, addrErr := readEventLogV3LookupKeys(seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	var topicKeysRaw [][]byte
	var topicErr error
	if addrErr == nil {
		topicKeysRaw, topicErr = readEventLogV3LookupKeys(seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
	}
	closeErr := seg.Close()
	if addrErr != nil {
		return SegmentRef{}, addrErr
	}
	if topicErr != nil {
		return SegmentRef{}, topicErr
	}
	if closeErr != nil {
		return SegmentRef{}, closeErr
	}
	addressKeys := make([]string, len(addressKeysRaw))
	for i, k := range addressKeysRaw {
		addressKeys[i] = string(k)
	}
	topicKeys := make([]string, len(topicKeysRaw))
	for i, k := range topicKeysRaw {
		topicKeys[i] = string(k)
	}
	return writeEventLogIndexV3Segment(dir, ref, addressKeys, topicKeys)
}

func CheckEventLogSegment(dir string, ref SegmentRef) error {
	return CheckEventLogSegmentContext(context.Background(), dir, ref)
}

func CheckEventLogSegmentContext(ctx context.Context, dir string, ref SegmentRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateEventLogRef(ref); err != nil {
		return err
	}
	if err := checkSegmentFileMetadataContext(ctx, dir, ref, false); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	header, err := readEventLogHeader(file)
	if err != nil {
		return err
	}
	fileSize := uint64(stat.Size())
	if err := validateEventLogHeader(ref, header, fileSize); err != nil {
		return err
	}
	return checkEventLogV3SegmentContext(ctx, file, ref, header, fileSize)
}

func checkEventLogSegmentPayload(dir string, ref SegmentRef) error {
	return CheckEventLogSegment(dir, ref)
}

func checkCoveredEventLogPayloads(dir string, refs []SegmentRef, fromBlock, toBlock uint64) error {
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return fmt.Errorf("snapshots: event log range [%d,%d] is not continuously covered", fromBlock, toBlock)
		}
		if err := checkEventLogSegmentPayload(dir, ref); err != nil {
			return err
		}
		if ref.ToTxNum >= toBlock {
			return nil
		}
		if ref.ToTxNum == ^uint64(0) {
			break
		}
		next = ref.ToTxNum + 1
	}
	return fmt.Errorf("snapshots: event log range [%d,%d] is not continuously covered", fromBlock, toBlock)
}

func CheckEventLogIndexSegment(dir string, ref SegmentRef) error {
	return CheckEventLogIndexSegmentContext(context.Background(), dir, ref)
}

func CheckEventLogIndexSegmentContext(ctx context.Context, dir string, ref SegmentRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateEventLogIndexRef(ref); err != nil {
		return err
	}
	if err := checkSegmentFileMetadataContext(ctx, dir, ref, false); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return err
	}
	defer file.Close()
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	header, err := readEventLogIndexHeader(file)
	if err != nil {
		return err
	}
	fileSize := uint64(stat.Size())
	if err := validateEventLogIndexHeader(ref, header, fileSize); err != nil {
		return err
	}
	addrFormat, err := detectEventLogCompactLookupFormat(file, header.addressIndexOffset, header.addressIndexLength, fileSize)
	if err != nil {
		return err
	}
	if addrFormat != eventLogLookupV4Format {
		return fmt.Errorf("snapshots: V3 event-log-index %q address lookup format %d, want V4", ref.Path, addrFormat)
	}
	if err := checkEventLogSegmentStartLookupIndexContext(ctx, file, ref, "address", header.addressIndexOffset, header.addressIndexLength, fileSize, eventLogAddressLookupKeySize); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return checkEventLogTopicBloomSection(file, header.topicIndexOffset, header.topicIndexLength, fileSize, header.topicKeyCount)
}

var testBeforeEventLogIndexCompareHook func()

func compareEventLogIndexAgainstExpectedPostings(dir string, indexRef SegmentRef, coveredCount int, expectedAddress, expectedTopic map[string][]uint64) error {
	return compareEventLogIndexAgainstExpectedPostingsContext(context.Background(), dir, indexRef, coveredCount, expectedAddress, expectedTopic)
}

func compareEventLogIndexAgainstExpectedPostingsContext(ctx context.Context, dir string, indexRef SegmentRef, coveredCount int, expectedAddress, expectedTopic map[string][]uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if hook := testBeforeEventLogIndexCompareHook; hook != nil {
		hook()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if coveredCount != 1 {
		return fmt.Errorf("snapshots: V3 event-log-index %q requires 1 companion segment, got %d", indexRef.Path, coveredCount)
	}
	index, err := OpenEventLogIndexSegment(dir, indexRef)
	if err != nil {
		return err
	}
	actualAddress, err := readEventLogIndexLookupMapContext(ctx, index, index.header.addressIndexOffset, index.header.addressIndexLength, eventLogAddressLookupKeySize)
	if err != nil {
		_ = index.Close()
		return err
	}
	if err := compareEventLogLookupIndexMapsContext(ctx, indexRef, "address", expectedAddress, actualAddress); err != nil {
		_ = index.Close()
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = index.Close()
		return err
	}
	sortedTopics := make([]string, 0, len(expectedTopic))
	seenTopics := 0
	for key := range expectedTopic {
		if seenTopics&255 == 0 {
			if err := ctx.Err(); err != nil {
				_ = index.Close()
				return err
			}
		}
		sortedTopics = append(sortedTopics, key)
		seenTopics++
	}
	if err := ctx.Err(); err != nil {
		_ = index.Close()
		return err
	}
	sort.Strings(sortedTopics)
	if uint64(len(sortedTopics)) != index.header.topicKeyCount {
		_ = index.Close()
		return fmt.Errorf("snapshots: V3 event-log-index %q topic count %d, want %d", indexRef.Path, index.header.topicKeyCount, len(sortedTopics))
	}
	if err := ctx.Err(); err != nil {
		_ = index.Close()
		return err
	}
	wantBloom, err := encodeEventLogTopicBloomFilter(sortedTopics)
	if err != nil {
		_ = index.Close()
		return err
	}
	if err := ctx.Err(); err != nil {
		_ = index.Close()
		return err
	}
	actualBloom, err := readEventLogPayloadAt(index.file, index.header.topicIndexOffset, index.header.topicIndexLength, index.size)
	closeErr := index.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if !bytes.Equal(actualBloom, wantBloom) {
		return fmt.Errorf("snapshots: V3 event-log-index %q topic bloom filter mismatch", indexRef.Path)
	}
	return nil
}

func verifyEventLogIndexSegmentAgainstEventLogs(dir string, indexRef SegmentRef, eventRefs []SegmentRef) error {
	return verifyEventLogIndexSegmentAgainstEventLogsContext(context.Background(), dir, indexRef, eventRefs)
}

func verifyEventLogIndexSegmentAgainstEventLogsContext(ctx context.Context, dir string, indexRef SegmentRef, eventRefs []SegmentRef) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := CheckEventLogIndexSegmentContext(ctx, dir, indexRef); err != nil {
		return err
	}
	if !eventLogRangeCoveredByRefs(eventRefs, indexRef.FromTxNum, indexRef.ToTxNum) {
		return fmt.Errorf("snapshots: event-log-index segment %q has no continuous event-log coverage for block range [%d,%d]",
			indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
	}
	expectedAddress := make(map[string][]uint64)
	expectedTopic := make(map[string][]uint64)
	coveredCount := 0
	for _, ref := range eventRefs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if ref.ToTxNum < indexRef.FromTxNum || ref.FromTxNum > indexRef.ToTxNum {
			continue
		}
		if ref.FromTxNum < indexRef.FromTxNum || ref.ToTxNum > indexRef.ToTxNum {
			return fmt.Errorf("snapshots: event-log segment %q range [%d,%d] crosses event-log-index %q range [%d,%d]",
				ref.Path, ref.FromTxNum, ref.ToTxNum, indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
		}
		coveredCount++
		if err := collectVerifiedEventLogSegmentPostingsContext(ctx, dir, ref, expectedAddress, expectedTopic); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return compareEventLogIndexAgainstExpectedPostingsContext(ctx, dir, indexRef, coveredCount, expectedAddress, expectedTopic)
}

// verifyEventLogIndexAgainstVerifiedCompactSegment verifies indexRef (checksum,
// structure, and exact address/topic/bloom postings) against a single V8
// event-log segment evRef that has already passed CheckEventLogSegment and
// SHA-256 physical binding in the current operation. When strong inode/ctime
// binding is unavailable, it falls back cleanly to exhaustive verification.
func verifyEventLogIndexAgainstVerifiedCompactSegment(ctx context.Context, dir string, indexRef, evRef SegmentRef, binding verifiedActiveV8Binding) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(indexRef.Checksum) == "" {
		return fmt.Errorf("snapshots: event-log-index %q missing required checksum", indexRef.Path)
	}
	if evRef.FromTxNum != indexRef.FromTxNum || evRef.ToTxNum != indexRef.ToTxNum {
		return fmt.Errorf("snapshots: event-log segment %q [%d,%d] does not match index %q [%d,%d]",
			evRef.Path, evRef.FromTxNum, evRef.ToTxNum, indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
	}
	if binding.physPath == "" || binding.stat == nil || !binding.fp.hasChangeTime {
		return verifyEventLogIndexSegmentAgainstEventLogsContext(ctx, dir, indexRef, []SegmentRef{evRef})
	}
	if err := CheckEventLogIndexSegmentContext(ctx, dir, indexRef); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	seg, err := OpenEventLogSegment(dir, evRef)
	if err != nil {
		return err
	}
	var (
		addressKeys [][]byte
		topicKeys   [][]byte
		readErr     error
	)
	if readErr = verifyOpenEventLogSegmentMatchesBinding(seg, binding); readErr == nil && seg.header.version != EventLogSegmentV8Version {
		readErr = fmt.Errorf("snapshots: event-log segment %q version %d is not V8", evRef.Path, seg.header.version)
	}
	if readErr == nil {
		addressKeys, readErr = readEventLogV3LookupKeysContext(ctx, seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	}
	if readErr == nil {
		topicKeys, readErr = readEventLogV3LookupKeysContext(ctx, seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
	}
	if readErr == nil {
		readErr = verifyOpenEventLogSegmentMatchesBinding(seg, binding)
	}
	closeErr := seg.Close()
	if readErr != nil {
		return readErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	expectedAddress := make(map[string][]uint64, len(addressKeys))
	for i, key := range addressKeys {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		expectedAddress[string(key)] = appendEventLogSegmentPosting(expectedAddress[string(key)], evRef.FromTxNum)
	}
	expectedTopic := make(map[string][]uint64, len(topicKeys))
	for i, key := range topicKeys {
		if i&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		expectedTopic[string(key)] = appendEventLogSegmentPosting(expectedTopic[string(key)], evRef.FromTxNum)
	}
	return compareEventLogIndexAgainstExpectedPostingsContext(ctx, dir, indexRef, 1, expectedAddress, expectedTopic)
}

var testOnOpenEventLogSegment func(relPath string)

func OpenEventLogSegment(dir string, ref SegmentRef) (*EventLogSegment, error) {
	if err := validateEventLogRef(ref); err != nil {
		return nil, err
	}
	if hook := testOnOpenEventLogSegment; hook != nil {
		hook(ref.Path)
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	segment, err := openEventLogSegmentFromFile(file, ref, uint64(stat.Size()))
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return segment, nil
}

// openEventLogSegmentFromFile parses and validates a V8 event-log segment
// header and reader tables directly from an already-open *os.File without
// reopening by path.
func openEventLogSegmentFromFile(file *os.File, ref SegmentRef, size uint64) (*EventLogSegment, error) {
	if file == nil {
		return nil, errors.New("snapshots: nil event-log segment file")
	}
	if err := validateEventLogRef(ref); err != nil {
		return nil, err
	}
	header, err := readEventLogHeader(file)
	if err != nil {
		return nil, err
	}
	if err := validateEventLogHeader(ref, header, size); err != nil {
		return nil, err
	}
	segment := &EventLogSegment{ref: ref, file: file, header: header, size: size}
	segment.v3, err = openEventLogV3Reader(file, *header.v3, segment.size)
	if err != nil {
		return nil, err
	}
	return segment, nil
}

func OpenEventLogIndexSegment(dir string, ref SegmentRef) (*EventLogIndexSegment, error) {
	if err := validateEventLogIndexRef(ref); err != nil {
		return nil, err
	}
	file, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return nil, err
	}
	header, err := readEventLogIndexHeader(file)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	stat, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	fileSize := uint64(stat.Size())
	if err := validateEventLogIndexHeader(ref, header, fileSize); err != nil {
		_ = file.Close()
		return nil, err
	}
	addrFormat, err := detectEventLogCompactLookupFormat(file, header.addressIndexOffset, header.addressIndexLength, fileSize)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	if addrFormat != eventLogLookupV4Format {
		_ = file.Close()
		return nil, fmt.Errorf("snapshots: V3 event-log-index %q address lookup format %d, want V4", ref.Path, addrFormat)
	}
	bloomHeader, err := readEventLogTopicBloomHeader(file, header.topicIndexOffset, header.topicIndexLength, fileSize, header.topicKeyCount)
	if err != nil {
		_ = file.Close()
		return nil, err
	}
	return &EventLogIndexSegment{ref: ref, file: file, header: header, bloomHeader: bloomHeader, size: fileSize}, nil
}

func (s *EventLogSegment) Close() error {
	if s == nil {
		return nil
	}
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.closed {
		return s.closeErr
	}
	s.closed = true
	if s.activeReads > 0 {
		return nil
	}
	return s.closeFileLocked()
}

func (s *EventLogSegment) closeFileLocked() error {
	if s.file == nil {
		return s.closeErr
	}
	s.closeErr = s.file.Close()
	s.file = nil
	return s.closeErr
}

func (s *EventLogSegment) beginRead() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.file == nil || s.closed {
		return errors.New("snapshots: closed event log segment")
	}
	s.activeReads++
	return nil
}

func (s *EventLogSegment) endRead() error {
	s.lifecycleMu.Lock()
	defer s.lifecycleMu.Unlock()
	if s.activeReads == 0 {
		return errors.New("snapshots: event log segment reader underflow")
	}
	s.activeReads--
	if s.closed && s.activeReads == 0 {
		return s.closeFileLocked()
	}
	return nil
}

func (s *EventLogIndexSegment) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	return s.file.Close()
}

func (s *EventLogIndexSegment) Stats() (EventLogIndexSegmentStats, error) {
	if s == nil || s.file == nil {
		return EventLogIndexSegmentStats{}, errors.New("snapshots: nil event log index segment")
	}
	stat, err := s.file.Stat()
	if err != nil {
		return EventLogIndexSegmentStats{}, err
	}
	address, err := readEventLogIndexLookupStats(s, s.header.addressIndexOffset, s.header.addressIndexLength, eventLogAddressLookupKeySize)
	if err != nil {
		return EventLogIndexSegmentStats{}, err
	}
	topic := EventLogIndexLookupStats{
		Keys:          s.header.topicKeyCount,
		Postings:      s.header.topicKeyCount,
		SingletonKeys: s.header.topicKeyCount,
	}
	if s.header.topicKeyCount > 0 {
		topic.MaxPostingsPerKey = 1
		topic.AveragePostingsPerKeyMilli = 1000
	}
	return EventLogIndexSegmentStats{
		Path:      s.ref.Path,
		FromBlock: s.ref.FromTxNum,
		ToBlock:   s.ref.ToTxNum,
		Size:      uint64(stat.Size()),
		Address:   address,
		Topic:     topic,
	}, nil
}

func InspectEventLogIndexes(dir string) (*EventLogIndexInspection, error) {
	manifest, err := LoadProductionManifest(dir)
	if err != nil {
		return nil, err
	}
	out := &EventLogIndexInspection{}
	for _, ref := range eventLogIndexRefs(manifest) {
		seg, err := OpenEventLogIndexSegment(dir, ref)
		if err != nil {
			return nil, err
		}
		stats, statsErr := seg.Stats()
		closeErr := seg.Close()
		if statsErr != nil {
			return nil, statsErr
		}
		if closeErr != nil {
			return nil, closeErr
		}
		out.Segments = append(out.Segments, stats)
		out.Address.add(stats.Address)
		out.Topic.add(stats.Topic)
	}
	return out, nil
}

func (s *EventLogIndexLookupStats) add(other EventLogIndexLookupStats) {
	if s == nil {
		return
	}
	if keys, overflow := checkedAdd(s.Keys, other.Keys); !overflow {
		s.Keys = keys
	} else {
		s.Keys = math.MaxUint64
	}
	if postings, overflow := checkedAdd(s.Postings, other.Postings); !overflow {
		s.Postings = postings
	} else {
		s.Postings = math.MaxUint64
	}
	if singleton, overflow := checkedAdd(s.SingletonKeys, other.SingletonKeys); !overflow {
		s.SingletonKeys = singleton
	} else {
		s.SingletonKeys = math.MaxUint64
	}
	if multi, overflow := checkedAdd(s.MultiPostingKeys, other.MultiPostingKeys); !overflow {
		s.MultiPostingKeys = multi
	} else {
		s.MultiPostingKeys = math.MaxUint64
	}
	if other.MaxPostingsPerKey > s.MaxPostingsPerKey {
		s.MaxPostingsPerKey = other.MaxPostingsPerKey
	}
	s.AveragePostingsPerKeyMilli = eventLogAveragePostingsPerKeyMilli(s.Keys, s.Postings)
}

func (s *EventLogSegment) IterateLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	return s.iterateLogsWithOptions(context.Background(), fromBlock, toBlock, filter, nil, false, fn)
}

// IterateLogsWithResolver iterates matching event logs in [fromBlock, toBlock],
// resolving transaction hashes via resolver for txDict-free V8 segments.
func (s *EventLogSegment) IterateLogsWithResolver(ctx context.Context, fromBlock, toBlock uint64, filter EventLogFilter, resolver EventLogTxHashResolver, fn func(EventLog) (bool, error)) error {
	return s.iterateLogsWithOptions(ctx, fromBlock, toBlock, filter, resolver, false, fn)
}

func (s *EventLogSegment) iterateLogsWithOptions(ctx context.Context, fromBlock, toBlock uint64, filter EventLogFilter, resolver EventLogTxHashResolver, allowOmittedTxHash bool, fn func(EventLog) (bool, error)) error {
	return s.iterateLogsModeWithOptions(ctx, fromBlock, toBlock, filter, resolver, allowOmittedTxHash, true, fn)
}

func (s *EventLogSegment) iterateLogsModeWithOptions(ctx context.Context, fromBlock, toBlock uint64, filter EventLogFilter, resolver EventLogTxHashResolver, allowOmittedTxHash, useLookup bool, fn func(EventLog) (bool, error)) (err error) {
	if s == nil {
		return errors.New("snapshots: nil event log segment")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.beginRead(); err != nil {
		return err
	}
	defer func() {
		if closeErr := s.endRead(); err == nil && closeErr != nil {
			err = closeErr
		}
	}()
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: event log iterate range [%d,%d] is inverted", fromBlock, toBlock)
	}
	fromBlock = max(fromBlock, s.header.fromBlock)
	toBlock = min(toBlock, s.header.toBlock)
	if toBlock < fromBlock {
		return nil
	}
	if !allowOmittedTxHash && resolver == nil {
		return errEventLogV8RequiresResolver
	}
	if useLookup {
		if used, err := s.iterateEventLogV8ByLookup(ctx, fromBlock, toBlock, filter, resolver, allowOmittedTxHash, fn); err != nil || used {
			return err
		}
	}
	return s.iterateEventLogV8FullScan(ctx, fromBlock, toBlock, filter, resolver, allowOmittedTxHash, fn)
}

func (s *EventLogIndexSegment) CandidateSegmentStarts(filter EventLogFilter) ([]uint64, bool, error) {
	if s == nil || s.file == nil {
		return nil, false, errors.New("snapshots: nil event log index segment")
	}
	hasConstraint := false
	if len(filter.Addresses) > 0 {
		hasConstraint = true
		matched := false
		for _, address := range eventLogFilterLookupAddresses(filter.Addresses) {
			rows, err := readEventLogIndexLookupRows(s, s.header.addressIndexOffset, s.header.addressIndexLength, eventLogAddressLookupKeySize, eventLogAddressLookupKey(address))
			if err != nil {
				return nil, true, err
			}
			if len(rows) > 0 {
				matched = true
				break
			}
		}
		if !matched {
			return nil, true, nil
		}
	}
	for position, required := range filter.Topics {
		if len(required) == 0 {
			continue
		}
		hasConstraint = true
		matched := false
		for _, topic := range eventLogFilterLookupTopics(required) {
			hit, err := eventLogTopicBloomContains(s.file, s.header.topicIndexOffset, s.header.topicIndexLength, s.size, s.bloomHeader, eventLogTopicLookupKey(uint64(position), topic))
			if err != nil {
				return nil, true, err
			}
			if hit {
				matched = true
				break
			}
		}
		if !matched {
			return nil, true, nil
		}
	}
	if !hasConstraint {
		return nil, false, nil
	}
	return []uint64{s.header.fromBlock}, true, nil
}

func (m *Manager) IterateEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) error {
	if m == nil {
		return nil
	}
	if toBlock < fromBlock {
		return fmt.Errorf("snapshots: event log manager range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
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
	return m.iterateEventLogRefs(refs, fromBlock, toBlock, filter, true, fn)
}

var _ rawdb.CanonicalEventLogReader = (*Manager)(nil)

// CoveredEventLogPrefixEnd returns the highest contiguous block <= toBlock
// starting from fromBlock that is covered by active cold event-log segments.
func (m *Manager) CoveredEventLogPrefixEnd(fromBlock, toBlock uint64) (uint64, bool, error) {
	if m == nil || toBlock < fromBlock {
		return 0, false, nil
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return 0, false, err
	}
	refs := eventLogRefs(manifest)
	next := fromBlock
	var coveredEnd uint64
	covered := false
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			break
		}
		segEnd := min(ref.ToTxNum, toBlock)
		coveredEnd = segEnd
		covered = true
		if segEnd >= toBlock || ref.ToTxNum == ^uint64(0) {
			break
		}
		next = ref.ToTxNum + 1
	}
	if !covered {
		return 0, false, nil
	}
	return coveredEnd, true, nil
}

func (m *Manager) IterateCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog) (bool, error)) (bool, error) {
	return m.IterateAuthenticatedCoveredEventLogs(fromBlock, toBlock, filter, func(row EventLog, _ bool) (bool, error) {
		return fn(row)
	})
}

func (m *Manager) IterateAuthenticatedCoveredEventLogs(fromBlock, toBlock uint64, filter EventLogFilter, fn func(EventLog, bool) (bool, error)) (bool, error) {
	if m == nil {
		return false, nil
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("snapshots: covered event log manager range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if !m.pinned {
		historyReadLeaseGate.RLock()
		defer historyReadLeaseGate.RUnlock()
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	canonical, verifiedByPolicy, err := m.eventSourcesCanonicalWithStatus(manifest, fromBlock, toBlock)
	if err != nil {
		return false, err
	}
	if !canonical {
		return false, nil
	}
	refs, covered, forceFullScan, err := m.coveredEventLogRefsForQuery(manifest, fromBlock, toBlock, filter)
	if err != nil || !covered {
		return false, err
	}
	if len(refs) == 0 {
		return true, nil
	}
	if err := m.iterateEventLogRefs(refs, fromBlock, toBlock, filter, !forceFullScan, func(row EventLog) (bool, error) {
		return fn(row, verifiedByPolicy)
	}); err != nil {
		return true, err
	}
	return true, nil
}

const (
	eventLogParallelSegmentWorkers   = 4
	eventLogParallelChunkSize        = 64
	eventLogParallelChannelBufferLen = 4
)

func (m *Manager) openCachedEventLogSegment(ref SegmentRef) (*EventLogSegment, func() error, error) {
	if cache := m.getImmutableReadCache(); cache != nil {
		return cache.acquireEventLogSegment(m.dir, ref)
	}
	seg, err := OpenEventLogSegment(m.dir, ref)
	if err != nil {
		return nil, nil, err
	}
	return seg, seg.Close, nil
}

func (m *Manager) iterateEventLogRefs(refs []SegmentRef, fromBlock, toBlock uint64, filter EventLogFilter, useLookup bool, fn func(EventLog) (bool, error)) error {
	return m.iterateEventLogRefsWithOptions(context.Background(), refs, fromBlock, toBlock, filter, useLookup, m.getEventLogTxHashResolver(), false, fn)
}

func (m *Manager) iterateEventLogRefsWithOptions(ctx context.Context, refs []SegmentRef, fromBlock, toBlock uint64, filter EventLogFilter, useLookup bool, resolver EventLogTxHashResolver, allowOmittedTxHash bool, fn func(EventLog) (bool, error)) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	type segmentSpan struct {
		ref      SegmentRef
		iterFrom uint64
		iterTo   uint64
	}
	spans := make([]segmentSpan, 0, len(refs))
	nextBlock := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < nextBlock || ref.FromTxNum > toBlock {
			continue
		}
		iterFrom := max(nextBlock, ref.FromTxNum)
		iterTo := min(toBlock, ref.ToTxNum)
		if iterTo < iterFrom {
			continue
		}
		spans = append(spans, segmentSpan{ref: ref, iterFrom: iterFrom, iterTo: iterTo})
		if ref.ToTxNum >= toBlock || ref.ToTxNum == ^uint64(0) {
			break
		}
		nextBlock = ref.ToTxNum + 1
	}
	if len(spans) == 0 {
		return nil
	}
	verifiedBindings := m.getVerifiedEventLogSourceBindings()

	if len(spans) == 1 {
		span := spans[0]
		seg, release, err := m.openCachedEventLogSegment(span.ref)
		if err != nil {
			return err
		}
		released := false
		defer func() {
			if !released {
				_ = release()
			}
		}()
		var wantBinding verifiedActiveV8Binding
		if len(verifiedBindings) > 0 {
			var ok bool
			wantBinding, ok = verifiedBindings[span.ref.Path]
			if !ok {
				return fmt.Errorf("snapshots: event-log merge reader encountered unverified source %q", span.ref.Path)
			}
			if err := verifyOpenEventLogSegmentMatchesBinding(seg, wantBinding); err != nil {
				return err
			}
		}
		err = seg.iterateLogsModeWithOptions(ctx, span.iterFrom, span.iterTo, filter, resolver, allowOmittedTxHash, useLookup, fn)
		if err == nil && len(verifiedBindings) > 0 {
			err = verifyOpenEventLogSegmentMatchesBinding(seg, wantBinding)
		}
		released = true
		relErr := release()
		if err != nil {
			return err
		}
		return relErr
	}

	workers := min(len(spans), eventLogParallelSegmentWorkers)
	streams := make([]chan []EventLog, len(spans))
	segErrs := make([]error, len(spans))
	for i := range streams {
		streams[i] = make(chan []EventLog, eventLogParallelChannelBufferLen)
	}
	jobs := make(chan int, len(spans))
	for i := range spans {
		jobs <- i
	}
	close(jobs)

	workCtx, cancelWork := context.WithCancel(ctx)
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	signalStop := func() {
		stopOnce.Do(func() {
			cancelWork()
			close(stopCh)
		})
	}

	var wg sync.WaitGroup
	defer func() {
		signalStop()
		wg.Wait()
	}()
	runSpan := func(idx int) {
		ch := streams[idx]
		defer close(ch)
		select {
		case <-stopCh:
			return
		default:
		}
		span := spans[idx]
		seg, release, openErr := m.openCachedEventLogSegment(span.ref)
		if openErr != nil {
			segErrs[idx] = openErr
			return
		}
		released := false
		defer func() {
			if !released {
				_ = release()
			}
		}()
		var wantBinding verifiedActiveV8Binding
		if len(verifiedBindings) > 0 {
			var ok bool
			wantBinding, ok = verifiedBindings[span.ref.Path]
			if !ok {
				segErrs[idx] = fmt.Errorf("snapshots: event-log merge reader encountered unverified source %q", span.ref.Path)
				return
			}
			if bindErr := verifyOpenEventLogSegmentMatchesBinding(seg, wantBinding); bindErr != nil {
				segErrs[idx] = bindErr
				return
			}
		}
		batch := make([]EventLog, 0, eventLogParallelChunkSize)
		flushBatch := func() bool {
			if len(batch) == 0 {
				return true
			}
			select {
			case ch <- batch:
				batch = make([]EventLog, 0, eventLogParallelChunkSize)
				return true
			case <-stopCh:
				batch = nil
				return false
			}
		}
		iterErr := seg.iterateLogsModeWithOptions(workCtx, span.iterFrom, span.iterTo, filter, resolver, allowOmittedTxHash, useLookup, func(row EventLog) (bool, error) {
			select {
			case <-stopCh:
				return false, nil
			default:
			}
			batch = append(batch, row)
			if len(batch) >= eventLogParallelChunkSize {
				if !flushBatch() {
					return false, nil
				}
			}
			return true, nil
		})
		if iterErr == nil && len(verifiedBindings) > 0 {
			iterErr = verifyOpenEventLogSegmentMatchesBinding(seg, wantBinding)
		}
		if iterErr == nil {
			flushBatch()
		}
		released = true
		relErr := release()
		if iterErr != nil {
			segErrs[idx] = iterErr
		} else if relErr != nil {
			segErrs[idx] = relErr
		}
	}
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				runSpan(idx)
			}
		}()
	}

	var retErr error
	stopped := false
	for i := range streams {
		if stopped || retErr != nil {
			break
		}
		for chunk := range streams[i] {
			for _, row := range chunk {
				cont, err := fn(row)
				if err != nil {
					retErr = err
					signalStop()
					break
				}
				if !cont {
					stopped = true
					signalStop()
					break
				}
			}
			if stopped || retErr != nil {
				break
			}
		}
		if retErr == nil && !stopped && segErrs[i] != nil {
			retErr = segErrs[i]
			signalStop()
		}
	}
	return retErr
}

func (m *Manager) eventLogRefsForQuery(manifest *Manifest, fromBlock, toBlock uint64, filter EventLogFilter) ([]SegmentRef, error) {
	refs := eventLogRefs(manifest)
	plans, indexed, err := m.eventLogIndexQueryPlans(manifest, refs, fromBlock, toBlock, filter)
	if err != nil {
		return nil, err
	}
	if !indexed {
		return refs, nil
	}
	candidates := eventLogIndexCandidateStartSet(plans)
	if len(candidates) == 0 {
		return nil, nil
	}
	out := make([]SegmentRef, 0, len(candidates))
	for _, ref := range refs {
		if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
			continue
		}
		if _, ok := candidates[ref.FromTxNum]; ok {
			out = append(out, ref)
		}
	}
	return out, nil
}

func (m *Manager) coveredEventLogRefsForQuery(manifest *Manifest, fromBlock, toBlock uint64, filter EventLogFilter) ([]SegmentRef, bool, bool, error) {
	refs := eventLogRefs(manifest)
	if !eventLogRangeCoveredByRefs(refs, fromBlock, toBlock) {
		return nil, false, false, nil
	}
	plans, indexed, err := m.eventLogIndexQueryPlans(manifest, refs, fromBlock, toBlock, filter)
	if err != nil {
		return nil, false, false, err
	}
	if indexed {
		candidates := eventLogIndexCandidateStartSet(plans)
		if len(candidates) == 0 {
			return nil, true, false, nil
		}
		out := make([]SegmentRef, 0, len(candidates))
		for _, ref := range refs {
			if ref.ToTxNum < fromBlock || ref.FromTxNum > toBlock {
				continue
			}
			if _, ok := candidates[ref.FromTxNum]; !ok {
				continue
			}
			out = append(out, ref)
		}
		return out, true, false, nil
	}
	companionsVerified, err := m.verifyEventLogCompanionsForRange(manifest, refs, fromBlock, toBlock)
	if err != nil {
		return nil, false, false, err
	}

	next := fromBlock
	var out []SegmentRef
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return nil, false, false, nil
		}
		if !companionsVerified {
			if err := CheckEventLogSegment(m.dir, ref); err != nil {
				return nil, false, false, err
			}
		}
		out = append(out, ref)
		if ref.ToTxNum >= toBlock {
			return out, true, false, nil
		}
		if ref.ToTxNum == ^uint64(0) {
			return nil, false, false, nil
		}
		next = ref.ToTxNum + 1
	}
	return nil, false, false, nil
}

type eventLogIndexQueryPlan struct {
	starts []uint64
}

func sameEventLogCompanionRefs(a, b []SegmentRef) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func (m *Manager) eventLogIndexCompanionsActive(indexRef SegmentRef, companions []SegmentRef) bool {
	if m == nil || m.pinned {
		return false
	}
	curManifest, err := m.currentManifest()
	if err != nil || curManifest == nil {
		return false
	}
	active := false
	for _, ref := range eventLogIndexRefs(curManifest) {
		if ref == indexRef {
			active = true
			break
		}
	}
	if !active {
		return false
	}
	curCompanions := eventLogRefsForIndex(eventLogRefs(curManifest), indexRef)
	return sameEventLogCompanionRefs(companions, curCompanions)
}

func (m *Manager) verifyEventLogIndexForCurrentView(indexRef SegmentRef, companions []SegmentRef) error {
	if m.pinned {
		_, _, err := m.chainVerificationCache.verifyEventLogIndexForView(m.dir, indexRef, companions, true)
		return err
	}
	_, _, _, err := m.chainVerificationCache.verifyEventLogIndexContextInternal(
		context.Background(),
		m.dir,
		indexRef,
		companions,
		false,
		func() bool {
			return m.eventLogIndexCompanionsActive(indexRef, companions)
		},
	)
	return err
}

func (m *Manager) eventLogIndexQueryPlans(manifest *Manifest, refs []SegmentRef, fromBlock, toBlock uint64, filter EventLogFilter) ([]eventLogIndexQueryPlan, bool, error) {
	if !eventLogFilterHasLookupKey(filter) {
		return nil, false, nil
	}
	indexRefs := eventLogIndexRefs(manifest)
	if !eventLogRangeCoveredByRefs(indexRefs, fromBlock, toBlock) {
		return nil, false, nil
	}
	nextBlock := fromBlock
	var plans []eventLogIndexQueryPlan
	for _, indexRef := range indexRefs {
		if indexRef.ToTxNum < nextBlock {
			continue
		}
		if indexRef.FromTxNum > nextBlock {
			break
		}
		queryFrom := max(nextBlock, indexRef.FromTxNum)
		queryTo := min(toBlock, indexRef.ToTxNum)
		if queryTo < queryFrom {
			continue
		}
		companions := eventLogRefsForIndex(refs, indexRef)
		if err := m.verifyEventLogIndexForCurrentView(indexRef, companions); err != nil {
			return nil, false, err
		}
		m.chainVerificationCache.persistPendingAdvisory()
		index, err := OpenEventLogIndexSegment(m.dir, indexRef)
		if err != nil {
			return nil, false, err
		}
		starts, used, lookupErr := index.CandidateSegmentStarts(filter)
		closeErr := index.Close()
		if lookupErr != nil {
			return nil, false, lookupErr
		}
		if closeErr != nil {
			return nil, false, closeErr
		}
		if !used {
			return nil, false, nil
		}
		plans = append(plans, eventLogIndexQueryPlan{starts: starts})
		if queryTo >= toBlock {
			return plans, true, nil
		}
		if queryTo == ^uint64(0) {
			break
		}
		nextBlock = queryTo + 1
	}
	return nil, false, nil
}

func (m *Manager) verifyEventLogCompanionsForRange(manifest *Manifest, refs []SegmentRef, fromBlock, toBlock uint64) (bool, error) {
	indexRefs := eventLogIndexRefs(manifest)
	if !eventLogRangeCoveredByRefs(indexRefs, fromBlock, toBlock) {
		return false, nil
	}
	next := fromBlock
	for _, indexRef := range indexRefs {
		if indexRef.ToTxNum < next {
			continue
		}
		if indexRef.FromTxNum > next {
			return false, nil
		}
		companions := eventLogRefsForIndex(refs, indexRef)
		if err := m.verifyEventLogIndexForCurrentView(indexRef, companions); err != nil {
			return false, err
		}
		m.chainVerificationCache.persistPendingAdvisory()
		if indexRef.ToTxNum >= toBlock {
			return true, nil
		}
		if indexRef.ToTxNum == ^uint64(0) {
			return false, nil
		}
		next = indexRef.ToTxNum + 1
	}
	return false, nil
}

func eventLogIndexCandidateStartSet(plans []eventLogIndexQueryPlan) map[uint64]struct{} {
	count := 0
	for _, plan := range plans {
		count += len(plan.starts)
	}
	if count == 0 {
		return nil
	}
	candidates := make(map[uint64]struct{}, count)
	for _, plan := range plans {
		for _, start := range plan.starts {
			candidates[start] = struct{}{}
		}
	}
	return candidates
}

func (m *Manager) EventLogRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if m == nil {
		return false, nil
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("snapshots: event log coverage range [%d,%d] is inverted", fromBlock, toBlock)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	return m.eventLogRangeCoveredOnManifest(manifest, fromBlock, toBlock)
}

func (m *Manager) eventLogRangeCoveredOnManifest(manifest *Manifest, fromBlock, toBlock uint64) (bool, error) {
	if canonical, err := m.eventSourcesCanonical(manifest, fromBlock, toBlock); err != nil {
		return false, err
	} else if !canonical {
		return false, nil
	}
	refs := eventLogRefs(manifest)
	if !eventLogRangeCoveredByRefs(refs, fromBlock, toBlock) {
		return false, nil
	}
	if verified, verifyErr := m.verifyEventLogCompanionsForRange(manifest, refs, fromBlock, toBlock); verifyErr == nil && verified {
		return true, nil
	}
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return false, nil
		}
		if err := CheckEventLogSegment(m.dir, ref); err != nil {
			return false, err
		}
		if ref.ToTxNum >= toBlock {
			return true, nil
		}
		if ref.ToTxNum == ^uint64(0) {
			return false, nil
		}
		next = ref.ToTxNum + 1
	}
	return false, nil
}

func (m *Manager) EventLogRangeCoveredForReceiptExternalization(fromBlock, toBlock uint64) (bool, error) {
	if m == nil {
		return false, nil
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("snapshots: event log coverage range [%d,%d] is inverted", fromBlock, toBlock)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	return m.eventLogRangeCoveredForReceiptExternalizationOnManifest(manifest, fromBlock, toBlock)
}

func (m *Manager) eventLogRangeCoveredForReceiptExternalizationOnManifest(manifest *Manifest, fromBlock, toBlock uint64) (bool, error) {
	if canonical, err := m.eventSourcesCanonical(manifest, fromBlock, toBlock); err != nil {
		return false, err
	} else if !canonical {
		return false, nil
	}
	refs := eventLogRefs(manifest)
	if !eventLogRangeCoveredByRefs(refs, fromBlock, toBlock) {
		return false, nil
	}
	// Verify every declared event-log index overlapping [fromBlock, toBlock]
	// and propagate companion verification errors so receipts are never
	// externalized onto a range whose index later breaks hydration.
	verifiedMains := make(map[string]struct{})
	for _, indexRef := range eventLogIndexRefs(manifest) {
		if indexRef.ToTxNum < fromBlock || indexRef.FromTxNum > toBlock {
			continue
		}
		companions := eventLogRefsForIndex(refs, indexRef)
		if _, _, err := m.chainVerificationCache.verifyEventLogIndexForView(m.dir, indexRef, companions, m.pinned); err != nil {
			return false, err
		}
		m.chainVerificationCache.persistPendingAdvisory()
		for _, c := range companions {
			verifiedMains[c.Path] = struct{}{}
		}
	}
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return false, nil
		}
		if _, ok := verifiedMains[ref.Path]; !ok {
			if err := CheckEventLogSegment(m.dir, ref); err != nil {
				return false, err
			}
		}
		if ref.ToTxNum >= toBlock {
			return true, nil
		}
		if ref.ToTxNum == ^uint64(0) {
			return false, nil
		}
		next = ref.ToTxNum + 1
	}
	return false, nil
}

func (m *Manager) EventLogIndexedRangeCovered(fromBlock, toBlock uint64) (bool, error) {
	if m == nil {
		return false, nil
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("snapshots: indexed event log coverage range [%d,%d] is inverted", fromBlock, toBlock)
	}
	eventsCovered, err := m.EventLogRangeCovered(fromBlock, toBlock)
	if err != nil || !eventsCovered {
		return eventsCovered, err
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	if canonical, err := m.eventSourcesCanonical(manifest, fromBlock, toBlock); err != nil {
		return false, err
	} else if !canonical {
		return false, nil
	}
	refs := eventLogRefs(manifest)
	next := fromBlock
	for _, indexRef := range eventLogIndexRefs(manifest) {
		if indexRef.ToTxNum < next {
			continue
		}
		if indexRef.FromTxNum > next {
			return false, nil
		}
		companions := eventLogRefsForIndex(refs, indexRef)
		if err := m.verifyEventLogIndexForCurrentView(indexRef, companions); err != nil {
			return false, err
		}
		m.chainVerificationCache.persistPendingAdvisory()
		if indexRef.ToTxNum >= toBlock {
			return true, nil
		}
		if indexRef.ToTxNum == ^uint64(0) {
			return false, nil
		}
		next = indexRef.ToTxNum + 1
	}
	return false, nil
}

func (m *Manager) EventLogRangeCoveredForFilter(fromBlock, toBlock uint64, filter EventLogFilter) (bool, error) {
	if m == nil {
		return false, nil
	}
	if toBlock < fromBlock {
		return false, fmt.Errorf("snapshots: event log coverage range [%d,%d] is inverted", fromBlock, toBlock)
	}
	if !eventLogFilterHasLookupKey(filter) {
		return m.EventLogRangeCovered(fromBlock, toBlock)
	}
	manifest, err := m.currentManifest()
	if err != nil || manifest == nil {
		return false, err
	}
	if canonical, err := m.eventSourcesCanonical(manifest, fromBlock, toBlock); err != nil {
		return false, err
	} else if !canonical {
		return false, nil
	}
	refs := eventLogRefs(manifest)
	if !eventLogRangeCoveredByRefs(refs, fromBlock, toBlock) {
		return false, nil
	}
	_, indexed, err := m.eventLogIndexQueryPlans(manifest, refs, fromBlock, toBlock, filter)
	if err != nil {
		return false, err
	}
	if indexed {
		return true, nil
	}
	return m.EventLogRangeCovered(fromBlock, toBlock)
}

func validateEventLogPayload(entry eventLogIndexEntry, log *corepb.TransactionInfo_Log, context string) error {
	if log == nil {
		return fmt.Errorf("snapshots: nil event log payload during %s at block=%d tx=%d log=%d", context, entry.blockNum, entry.txIndex, entry.logIndex)
	}
	address := eventLogAddress(log.GetAddress())
	if entry.address != address {
		return fmt.Errorf("snapshots: %s address %x does not match payload address %x at block=%d tx=%d log=%d", context, entry.address, address, entry.blockNum, entry.txIndex, entry.logIndex)
	}
	for i, topic := range log.GetTopics() {
		if len(topic) != common.HashLength {
			return fmt.Errorf("snapshots: %s topic %d length %d, want %d at block=%d tx=%d log=%d", context, i, len(topic), common.HashLength, entry.blockNum, entry.txIndex, entry.logIndex)
		}
	}
	return nil
}

func collectVerifiedEventLogSegmentPostings(dir string, ref SegmentRef, addressPostings, topicPostings map[string][]uint64) error {
	return collectVerifiedEventLogSegmentPostingsContext(context.Background(), dir, ref, addressPostings, topicPostings)
}

func collectVerifiedEventLogSegmentPostingsContext(ctx context.Context, dir string, ref SegmentRef, addressPostings, topicPostings map[string][]uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateEventLogRef(ref); err != nil {
		return err
	}
	if err := CheckEventLogSegmentContext(ctx, dir, ref); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	seg, err := OpenEventLogSegment(dir, ref)
	if err != nil {
		return err
	}
	addressKeys, err := readEventLogV3LookupKeysContext(ctx, seg.file, seg.v3.header.addressIndexOffset, seg.v3.header.addressIndexLength, seg.size, eventLogAddressLookupKeySize)
	if err == nil {
		var topicKeys [][]byte
		topicKeys, err = readEventLogV3LookupKeysContext(ctx, seg.file, seg.v3.header.topicIndexOffset, seg.v3.header.topicIndexLength, seg.size, eventLogTopicLookupKeySize)
		if err == nil {
			for i, key := range addressKeys {
				if i&255 == 0 {
					if err = ctx.Err(); err != nil {
						break
					}
				}
				addressPostings[string(key)] = appendEventLogSegmentPosting(addressPostings[string(key)], ref.FromTxNum)
			}
		}
		if err == nil {
			for i, key := range topicKeys {
				if i&255 == 0 {
					if err = ctx.Err(); err != nil {
						break
					}
				}
				topicPostings[string(key)] = appendEventLogSegmentPosting(topicPostings[string(key)], ref.FromTxNum)
			}
		}
	}
	closeErr := seg.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func appendEventLogSegmentPosting(rows []uint64, segmentStart uint64) []uint64 {
	if len(rows) == 0 || rows[len(rows)-1] != segmentStart {
		return append(rows, segmentStart)
	}
	return rows
}

func eventLogRefs(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	var refs []SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentEventLog && ref.normalizedDataset() == SegmentDatasetEventLog {
			refs = append(refs, ref)
		}
	}
	sortSegments(refs)
	return refs
}

func eventLogRefsForIndex(refs []SegmentRef, indexRef SegmentRef) []SegmentRef {
	start := sort.Search(len(refs), func(i int) bool {
		return refs[i].ToTxNum >= indexRef.FromTxNum
	})
	end := start
	for end < len(refs) && refs[end].FromTxNum <= indexRef.ToTxNum {
		end++
	}
	return refs[start:end]
}

func eventLogIndexRefs(manifest *Manifest) []SegmentRef {
	if manifest == nil {
		return nil
	}
	var refs []SegmentRef
	for _, ref := range manifest.Segments {
		if ref.Kind == SegmentEventLogIndex && ref.normalizedDataset() == SegmentDatasetEventLog {
			refs = append(refs, ref)
		}
	}
	sortSegments(refs)
	return refs
}

func validateEventLogIndexCompanions(manifest *Manifest) error {
	return validateEventLogIndexCompanionsWithOrder(manifest, false)
}

func validateEventLogIndexCompanionsWithOrder(manifest *Manifest, ordered bool) error {
	if manifest == nil {
		return nil
	}
	var eventCount, indexCount int
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		switch ref.Kind {
		case SegmentEventLog:
			eventCount++
		case SegmentEventLogIndex:
			indexCount++
		}
	}
	if indexCount == 0 {
		return nil
	}
	eventRows := make([]int, 0, eventCount)
	indexRows := make([]int, 0, indexCount)
	for i := range manifest.Segments {
		ref := &manifest.Segments[i]
		if ref.normalizedDataset() != SegmentDatasetEventLog {
			continue
		}
		switch ref.Kind {
		case SegmentEventLog:
			eventRows = append(eventRows, i)
		case SegmentEventLogIndex:
			indexRows = append(indexRows, i)
		}
	}
	if !ordered {
		less := func(a, b int) bool {
			left, right := &manifest.Segments[a], &manifest.Segments[b]
			if left.normalizedDataset() != right.normalizedDataset() {
				return left.normalizedDataset() < right.normalizedDataset()
			}
			if left.Domain != right.Domain {
				return left.Domain < right.Domain
			}
			if left.Kind != right.Kind {
				return left.Kind < right.Kind
			}
			if left.FromTxNum != right.FromTxNum {
				return left.FromTxNum < right.FromTxNum
			}
			if left.ToTxNum != right.ToTxNum {
				return left.ToTxNum < right.ToTxNum
			}
			return left.Path < right.Path
		}
		sort.Slice(eventRows, func(i, j int) bool { return less(eventRows[i], eventRows[j]) })
		sort.Slice(indexRows, func(i, j int) bool { return less(indexRows[i], indexRows[j]) })
	}
	start := 0
	for _, indexRow := range indexRows {
		indexRef := &manifest.Segments[indexRow]
		for start < len(eventRows) && manifest.Segments[eventRows[start]].ToTxNum < indexRef.FromTxNum {
			start++
		}
		covered := false
		if indexRef.ToTxNum >= indexRef.FromTxNum {
			next := indexRef.FromTxNum
			for _, eventRow := range eventRows[start:] {
				ref := &manifest.Segments[eventRow]
				if ref.ToTxNum < next {
					continue
				}
				if ref.FromTxNum > next {
					break
				}
				if ref.ToTxNum >= indexRef.ToTxNum {
					covered = true
					break
				}
				if ref.ToTxNum == ^uint64(0) {
					break
				}
				next = ref.ToTxNum + 1
			}
		}
		if !covered {
			return fmt.Errorf("snapshots: event-log-index segment %q has no continuous event-log coverage for block range [%d,%d]", indexRef.Path, indexRef.FromTxNum, indexRef.ToTxNum)
		}
	}
	return nil
}

func eventLogRangeCoveredByRefs(refs []SegmentRef, fromBlock, toBlock uint64) bool {
	if toBlock < fromBlock {
		return false
	}
	next := fromBlock
	for _, ref := range refs {
		if ref.ToTxNum < next {
			continue
		}
		if ref.FromTxNum > next {
			return false
		}
		if ref.ToTxNum >= toBlock {
			return true
		}
		if ref.ToTxNum == ^uint64(0) {
			return false
		}
		next = ref.ToTxNum + 1
	}
	return false
}

func validateEventLogRef(ref SegmentRef) error {
	if ref.Kind != SegmentEventLog || ref.normalizedDataset() != SegmentDatasetEventLog {
		return fmt.Errorf("snapshots: segment %q is %s/%s, want event-log/event-log", ref.Path, ref.Dataset, ref.Kind)
	}
	return validateSegmentRef(ref)
}

func validateEventLogIndexRef(ref SegmentRef) error {
	if ref.Kind != SegmentEventLogIndex || ref.normalizedDataset() != SegmentDatasetEventLog {
		return fmt.Errorf("snapshots: segment %q is %s/%s, want event-log/event-log-index", ref.Path, ref.Dataset, ref.Kind)
	}
	return validateSegmentRef(ref)
}

func validateEventLogHeader(ref SegmentRef, header eventLogHeader, fileSize uint64) error {
	if header.version != EventLogSegmentV8Version || header.v3 == nil || header.headerSize != eventLogV3HeaderSize {
		return fmt.Errorf("snapshots: event log segment %q has unsupported version %d (want V8)", ref.Path, header.version)
	}
	return validateEventLogV3Header(ref, *header.v3, fileSize)
}

func validateEventLogIndexHeader(ref SegmentRef, header eventLogIndexHeader, fileSize uint64) error {
	if header.version != EventLogIndexV3Version {
		return fmt.Errorf("snapshots: event log index %q version %d is unsupported (want V3)", ref.Path, header.version)
	}
	if header.fromBlock != ref.FromTxNum || header.toBlock != ref.ToTxNum {
		return fmt.Errorf("snapshots: event log index %q range [%d,%d], want [%d,%d]", ref.Path, header.fromBlock, header.toBlock, ref.FromTxNum, ref.ToTxNum)
	}
	if header.toBlock < header.fromBlock {
		return fmt.Errorf("snapshots: event log index %q inverted header range [%d,%d]", ref.Path, header.fromBlock, header.toBlock)
	}
	if header.addressIndexOffset != eventLogIndexV3HeaderSize {
		return fmt.Errorf("snapshots: event log index %q address index offset %d, want %d", ref.Path, header.addressIndexOffset, eventLogIndexV3HeaderSize)
	}
	addressEnd, overflow := checkedAdd(header.addressIndexOffset, header.addressIndexLength)
	if overflow || addressEnd > fileSize {
		return fmt.Errorf("snapshots: event log index %q address index [%d,%d] outside file size %d", ref.Path, header.addressIndexOffset, addressEnd, fileSize)
	}
	if header.topicIndexOffset != addressEnd {
		return fmt.Errorf("snapshots: event log index %q topic index offset %d, want address index end %d", ref.Path, header.topicIndexOffset, addressEnd)
	}
	topicEnd, overflow := checkedAdd(header.topicIndexOffset, header.topicIndexLength)
	if overflow || topicEnd != fileSize {
		return fmt.Errorf("snapshots: event log index %q topic index end %d, want file size %d", ref.Path, topicEnd, fileSize)
	}
	return nil
}

func eventLogAddress(raw []byte) common.Address {
	if len(raw) > common.AddressLength {
		raw = raw[len(raw)-common.AddressLength:]
	}
	return common.BytesToAddress(raw)
}

func eventLogAddressMatches(filter EventLogFilter, address common.Address) bool {
	if len(filter.Addresses) == 0 {
		return true
	}
	for _, candidate := range filter.Addresses {
		if candidate.AccountID() == address.AccountID() {
			return true
		}
	}
	return false
}

func eventLogFilterHasLookupKey(filter EventLogFilter) bool {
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

func eventLogTopicsMatch(filterTopics [][]common.Hash, logTopics [][]byte) bool {
	if len(logTopics) < len(filterTopics) {
		return false
	}
	for i, required := range filterTopics {
		if len(required) == 0 {
			continue
		}
		var got common.Hash
		copy(got[:], logTopics[i])
		matched := false
		for _, want := range required {
			if want == got {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// eventLogTopicsMismatchOnlyTrailingWildcards reports whether logTopics failed
// eventLogTopicsMatch solely because trailing wildcard positions in
// filterTopics exceed len(logTopics), while every constrained topic position
// matched. Used under strictLookupMatch so trailing-wildcard filters skip
// shorter-topic rows without masking corrupted index entries on constrained
// topic positions.
func eventLogTopicsMismatchOnlyTrailingWildcards(filterTopics [][]common.Hash, logTopics [][]byte) bool {
	if len(logTopics) >= len(filterTopics) {
		return false
	}
	for i, required := range filterTopics {
		if len(required) == 0 {
			continue
		}
		if i >= len(logTopics) {
			return false
		}
		var got common.Hash
		copy(got[:], logTopics[i])
		matched := false
		for _, want := range required {
			if want == got {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func eventLogAddressLookupKey(address common.Address) []byte {
	return append([]byte(nil), address[:]...)
}

func eventLogTopicLookupKey(position uint64, topic common.Hash) []byte {
	key := make([]byte, eventLogTopicLookupKeySize)
	binary.BigEndian.PutUint64(key[0:8], position)
	copy(key[8:], topic[:])
	return key
}

func eventLogAveragePostingsPerKeyMilli(keys, postings uint64) uint64 {
	if keys == 0 {
		return 0
	}
	hi, lo := bits.Mul64(postings, 1000)
	if hi >= keys {
		return math.MaxUint64
	}
	q, r := bits.Div64(hi, lo, keys)
	roundUpAt := keys/2 + keys%2
	if r >= roundUpAt && q < math.MaxUint64 {
		q++
	}
	return q
}

func compareEventLogLookupIndexMaps(ref SegmentRef, name string, expected, actual map[string][]uint64) error {
	return compareEventLogLookupIndexMapsContext(context.Background(), ref, name, expected, actual)
}

func compareEventLogLookupIndexMapsContext(ctx context.Context, ref SegmentRef, name string, expected, actual map[string][]uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(expected) != len(actual) {
		return fmt.Errorf("snapshots: event-log-index %q %s lookup keys %d, want %d", ref.Path, name, len(actual), len(expected))
	}
	seen := 0
	for key, want := range expected {
		if seen&255 == 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		got, ok := actual[key]
		if !ok {
			return fmt.Errorf("snapshots: event-log-index %q missing %s lookup key %x", ref.Path, name, []byte(key))
		}
		if !equalUint64Slices(got, want) {
			return fmt.Errorf("snapshots: event-log-index %q %s lookup key %x postings %v, want %v", ref.Path, name, []byte(key), got, want)
		}
		seen++
	}
	return ctx.Err()
}

func equalUint64Slices(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func unionSortedUint64(a, b []uint64) []uint64 {
	return unionSortedUint64Bounded(a, b, 0)
}

func unionSortedUint64Bounded(a, b []uint64, maxCap int) []uint64 {
	if len(a) == 0 {
		return append([]uint64(nil), b...)
	}
	if len(b) == 0 {
		return append([]uint64(nil), a...)
	}
	prealloc := len(a) + len(b)
	if maxCap > 0 && (prealloc > maxCap || prealloc < 0) {
		prealloc = maxCap
	}
	out := make([]uint64, 0, prealloc)
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			out = append(out, a[i])
			i++
		case b[j] < a[i]:
			out = append(out, b[j])
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	out = append(out, a[i:]...)
	out = append(out, b[j:]...)
	return out
}

type uint64SliceCursor struct {
	val  uint64
	list []uint64
	idx  int
}

func siftDownUint64Cursors(h []uint64SliceCursor, i int) {
	n := len(h)
	cur := h[i]
	curVal := cur.val
	for {
		left := 2*i + 1
		if left >= n {
			break
		}
		child := left
		childVal := h[left].val
		if right := left + 1; right < n && h[right].val < childVal {
			child = right
			childVal = h[right].val
		}
		if curVal <= childVal {
			break
		}
		h[i] = h[child]
		i = child
	}
	h[i] = cur
}

func unionManySortedUint64(lists [][]uint64) []uint64 {
	return unionManySortedUint64Bounded(lists, 0)
}

func unionManySortedUint64Bounded(lists [][]uint64, maxCap int) []uint64 {
	var first, second []uint64
	nonEmpty := 0
	totalLen := 0
	for _, list := range lists {
		if len(list) == 0 {
			continue
		}
		nonEmpty++
		totalLen += len(list)
		if nonEmpty == 1 {
			first = list
		} else if nonEmpty == 2 {
			second = list
		}
	}
	switch nonEmpty {
	case 0:
		return nil
	case 1:
		return first
	case 2:
		return unionSortedUint64Bounded(first, second, maxCap)
	}

	var stackHeap [16]uint64SliceCursor
	var h []uint64SliceCursor
	if nonEmpty <= len(stackHeap) {
		h = stackHeap[:0]
	} else {
		h = make([]uint64SliceCursor, 0, nonEmpty)
	}
	for _, list := range lists {
		if len(list) == 0 {
			continue
		}
		h = append(h, uint64SliceCursor{val: list[0], list: list, idx: 0})
	}
	for i := len(h)/2 - 1; i >= 0; i-- {
		siftDownUint64Cursors(h, i)
	}

	prealloc := totalLen
	if maxCap > 0 && prealloc > maxCap {
		prealloc = maxCap
	}
	out := make([]uint64, 0, prealloc)
	for len(h) > 1 {
		v := h[0].val
		if len(out) == 0 || out[len(out)-1] != v {
			out = append(out, v)
		}
		h[0].idx++
		if h[0].idx < len(h[0].list) {
			h[0].val = h[0].list[h[0].idx]
			siftDownUint64Cursors(h, 0)
		} else {
			last := len(h) - 1
			h[0] = h[last]
			h = h[:last]
			if len(h) > 1 {
				siftDownUint64Cursors(h, 0)
			}
		}
	}
	if len(h) == 1 {
		for _, v := range h[0].list[h[0].idx:] {
			if len(out) == 0 || out[len(out)-1] != v {
				out = append(out, v)
			}
		}
	}
	return out
}

const (
	eventLogUnionBatchMaxLists = 16
	eventLogUnionBatchMaxElems = 65536
)

type eventLogPostingUnionAccumulator struct {
	maxCap     int
	pending    [][]uint64
	pendingLen int
	tiers      [][]uint64
}

func (u *eventLogPostingUnionAccumulator) add(rows []uint64) {
	if len(rows) == 0 {
		return
	}
	if len(rows) >= eventLogUnionBatchMaxElems {
		u.pushRun(rows)
		return
	}
	u.pending = append(u.pending, rows)
	u.pendingLen += len(rows)
	if len(u.pending) >= eventLogUnionBatchMaxLists || u.pendingLen >= eventLogUnionBatchMaxElems {
		u.flushPending()
	}
}

func (u *eventLogPostingUnionAccumulator) flushPending() {
	if len(u.pending) == 0 {
		return
	}
	run := unionManySortedUint64Bounded(u.pending, u.maxCap)
	clear(u.pending)
	u.pending = u.pending[:0]
	u.pendingLen = 0
	if len(run) > 0 {
		u.pushRun(run)
	}
}

func (u *eventLogPostingUnionAccumulator) pushRun(run []uint64) {
	for len(run) > 0 {
		tier := bits.Len(uint(len(run))) - 1
		if tier >= len(u.tiers) {
			grown := make([][]uint64, tier+1)
			copy(grown, u.tiers)
			u.tiers = grown
		}
		if len(u.tiers[tier]) == 0 {
			u.tiers[tier] = run
			return
		}
		other := u.tiers[tier]
		u.tiers[tier] = nil
		run = unionSortedUint64Bounded(other, run, u.maxCap)
		if bits.Len(uint(len(run)))-1 == tier {
			u.tiers[tier] = run
			return
		}
	}
}

func (u *eventLogPostingUnionAccumulator) finish() []uint64 {
	u.flushPending()
	nonEmpty := 0
	var single []uint64
	for _, r := range u.tiers {
		if len(r) > 0 {
			nonEmpty++
			single = r
		}
	}
	if nonEmpty == 0 {
		return nil
	}
	if nonEmpty == 1 {
		clear(u.tiers)
		u.tiers = nil
		return single
	}
	runs := make([][]uint64, 0, nonEmpty)
	for _, r := range u.tiers {
		if len(r) > 0 {
			runs = append(runs, r)
		}
	}
	clear(u.tiers)
	u.tiers = nil
	return unionManySortedUint64Bounded(runs, u.maxCap)
}

func intersectSortedUint64(a, b []uint64) []uint64 {
	if len(a) == 0 || len(b) == 0 {
		return nil
	}
	out := make([]uint64, 0, min(len(a), len(b)))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i] < b[j]:
			i++
		case b[j] < a[i]:
			j++
		default:
			out = append(out, a[i])
			i++
			j++
		}
	}
	return out
}

func checkEventLogSegmentStartLookupIndex(file io.ReaderAt, ref SegmentRef, name string, offset, length, fileSize uint64, keySize int) error {
	return checkEventLogSegmentStartLookupIndexContext(context.Background(), file, ref, name, offset, length, fileSize, keySize)
}

func checkEventLogSegmentStartLookupIndexContext(ctx context.Context, file io.ReaderAt, ref SegmentRef, name string, offset, length, fileSize uint64, keySize int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	err := walkEventLogIndexLookupContext(ctx, file, offset, length, fileSize, keySize, eventLogIndexMaxPosting(ref), func(key []byte, rows []uint64) error {
		if len(key) != keySize {
			return fmt.Errorf("snapshots: event log index %q %s key length %d, want %d", ref.Path, name, len(key), keySize)
		}
		for i, segmentStart := range rows {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if segmentStart < ref.FromTxNum || segmentStart > ref.ToTxNum {
				return fmt.Errorf("snapshots: event log index %q %s lookup segment start %d outside [%d,%d]", ref.Path, name, segmentStart, ref.FromTxNum, ref.ToTxNum)
			}
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		return fmt.Errorf("snapshots: event log index %q %s lookup: %w", ref.Path, name, err)
	}
	return nil
}

func eventLogIndexMaxPosting(ref SegmentRef) uint64 {
	if ref.ToTxNum == math.MaxUint64 {
		return math.MaxUint64
	}
	return ref.ToTxNum + 1
}

func readEventLogIndexLookupRows(s *EventLogIndexSegment, offset, length uint64, keySize int, key []byte) ([]uint64, error) {
	return readEventLogV3LookupRows(s.file, offset, length, s.size, keySize, key, eventLogIndexMaxPosting(s.ref))
}

func readEventLogIndexLookupMap(s *EventLogIndexSegment, offset, length uint64, keySize int) (map[string][]uint64, error) {
	return readEventLogIndexLookupMapContext(context.Background(), s, offset, length, keySize)
}

func readEventLogIndexLookupMapContext(ctx context.Context, s *EventLogIndexSegment, offset, length uint64, keySize int) (map[string][]uint64, error) {
	return readAllEventLogV3LookupContext(ctx, s.file, offset, length, s.size, keySize, eventLogIndexMaxPosting(s.ref))
}

func readEventLogIndexLookupStats(s *EventLogIndexSegment, offset, length uint64, keySize int) (EventLogIndexLookupStats, error) {
	var stats EventLogIndexLookupStats
	err := walkEventLogIndexLookup(s.file, offset, length, s.size, keySize, eventLogIndexMaxPosting(s.ref), func(_ []byte, rows []uint64) error {
		stats.Keys++
		count := uint64(len(rows))
		var overflow bool
		stats.Postings, overflow = checkedAdd(stats.Postings, count)
		if overflow {
			return errors.New("snapshots: event log index posting count overflow")
		}
		stats.MaxPostingsPerKey = max(stats.MaxPostingsPerKey, count)
		switch count {
		case 1:
			stats.SingletonKeys++
		case 0:
		default:
			stats.MultiPostingKeys++
		}
		return nil
	})
	if err != nil {
		return EventLogIndexLookupStats{}, err
	}
	stats.AveragePostingsPerKeyMilli = eventLogAveragePostingsPerKeyMilli(stats.Keys, stats.Postings)
	return stats, nil
}

func walkEventLogIndexLookup(file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64, visit func([]byte, []uint64) error) error {
	return walkEventLogIndexLookupContext(context.Background(), file, offset, length, size, keySize, maxRows, visit)
}

func walkEventLogIndexLookupContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, keySize int, maxRows uint64, visit func([]byte, []uint64) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	format, err := detectEventLogCompactLookupFormat(file, offset, length, size)
	if err != nil {
		return err
	}
	if format != eventLogLookupV4Format {
		return fmt.Errorf("snapshots: unsupported event-log index lookup format %d (want V4)", format)
	}
	return walkEventLogLookupV4Context(ctx, file, offset, length, size, keySize, maxRows, visit)
}

func compareEventLogEntries(a, b eventLogIndexEntry) int {
	if a.blockNum != b.blockNum {
		return compareEventLogUint64(a.blockNum, b.blockNum)
	}
	if a.txIndex != b.txIndex {
		return compareEventLogUint64(a.txIndex, b.txIndex)
	}
	return compareEventLogUint64(a.logIndex, b.logIndex)
}

func compareEventLogUint64(a, b uint64) int {
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func readEventLogHeader(r io.Reader) (eventLogHeader, error) {
	var magic [8]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return eventLogHeader{}, io.ErrUnexpectedEOF
		}
		return eventLogHeader{}, err
	}
	if magic != eventLogMagicV8 {
		return eventLogHeader{}, unsupportedEventLogMagicError(magic, "")
	}
	v3, err := readEventLogV3HeaderRest(r)
	if err != nil {
		return eventLogHeader{}, err
	}
	return eventLogHeader{
		version:    EventLogSegmentV8Version,
		headerSize: eventLogV3HeaderSize,
		fromBlock:  v3.fromBlock,
		toBlock:    v3.toBlock,
		rowCount:   v3.rowCount,
		v3:         &v3,
	}, nil
}

func readEventLogIndexHeader(r io.Reader) (eventLogIndexHeader, error) {
	var magic [8]byte
	if _, err := io.ReadFull(r, magic[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return eventLogIndexHeader{}, io.ErrUnexpectedEOF
		}
		return eventLogIndexHeader{}, err
	}
	if magic != eventLogIndexMagicV3 {
		return eventLogIndexHeader{}, unsupportedEventLogIndexMagicError(magic, "")
	}
	var full [eventLogIndexV3HeaderSize]byte
	copy(full[0:8], magic[:])
	if _, err := io.ReadFull(r, full[8:]); err != nil {
		if errors.Is(err, io.EOF) {
			return eventLogIndexHeader{}, io.ErrUnexpectedEOF
		}
		return eventLogIndexHeader{}, err
	}
	if binary.BigEndian.Uint32(full[72:76]) != crc32.ChecksumIEEE(full[:72]) {
		return eventLogIndexHeader{}, errors.New("snapshots: event log index V3 header checksum mismatch")
	}
	if binary.BigEndian.Uint64(full[64:72]) != 0 || binary.BigEndian.Uint32(full[76:80]) != 0 {
		return eventLogIndexHeader{}, errors.New("snapshots: event log index V3 header reserved bytes are non-zero")
	}
	return eventLogIndexHeader{
		version:            EventLogIndexV3Version,
		fromBlock:          binary.BigEndian.Uint64(full[8:16]),
		toBlock:            binary.BigEndian.Uint64(full[16:24]),
		addressIndexOffset: binary.BigEndian.Uint64(full[24:32]),
		addressIndexLength: binary.BigEndian.Uint64(full[32:40]),
		topicIndexOffset:   binary.BigEndian.Uint64(full[40:48]),
		topicIndexLength:   binary.BigEndian.Uint64(full[48:56]),
		topicKeyCount:      binary.BigEndian.Uint64(full[56:64]),
	}, nil
}

func readEventLogPayloadAt(file io.ReaderAt, offset, length, maxEnd uint64) ([]byte, error) {
	end, overflow := checkedAdd(offset, length)
	if overflow || end > maxEnd {
		return nil, fmt.Errorf("snapshots: event log payload [%d,%d] exceeds segment bound %d", offset, end, maxEnd)
	}
	if length > math.MaxInt {
		return nil, fmt.Errorf("snapshots: event log payload length %d overflows int", length)
	}
	raw := make([]byte, int(length))
	if _, err := file.ReadAt(raw, int64(offset)); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, io.ErrUnexpectedEOF
		}
		return nil, err
	}
	return raw, nil
}

func readEventLogUint64At(file io.ReaderAt, offset uint64) (uint64, error) {
	var raw [8]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		if errors.Is(err, io.EOF) {
			return 0, io.ErrUnexpectedEOF
		}
		return 0, err
	}
	return binary.BigEndian.Uint64(raw[:]), nil
}

func eventLogFilterLookupAddresses(addresses []common.Address) []common.Address {
	out := make([]common.Address, 0, 2*len(addresses))
	seen := make(map[common.Address]bool, 2*len(addresses))
	for _, address := range addresses {
		for _, prefix := range []byte{address[0], 0, common.AddressPrefixMainnet} {
			candidate := address.AccountID().Address(prefix)
			if !seen[candidate] {
				out = append(out, candidate)
				seen[candidate] = true
			}
		}
	}
	return out
}

func eventLogFilterLookupTopics(topics []common.Hash) []common.Hash {
	if len(topics) <= 1 {
		return topics
	}
	if len(topics) == 2 {
		if topics[0] == topics[1] {
			return topics[:1]
		}
		return topics
	}
	out := make([]common.Hash, 0, len(topics))
	seen := make(map[common.Hash]struct{}, len(topics))
	for _, topic := range topics {
		if _, dup := seen[topic]; dup {
			continue
		}
		seen[topic] = struct{}{}
		out = append(out, topic)
	}
	return out
}

func ceilDiv(value, divisor uint64) uint64 {
	if value == 0 {
		return 0
	}
	return 1 + (value-1)/divisor
}
