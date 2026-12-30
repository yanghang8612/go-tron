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
	"slices"
	"sort"

	"github.com/tronprotocol/go-tron/common"
	corepb "github.com/tronprotocol/go-tron/proto/core"
)

const (
	defaultEventLogV8StreamSpoolMemBytes = 64 << 20
	eventLogV8SpoolChunkBytes            = 256 << 10
)

var eventLogV8SpoolCRC = crc32.MakeTable(crc32.Castagnoli)

// EventLogV8StreamConfig configures a single-pass streaming EventLog V8
// (`gtevlg8`) + Index V3 (`gtevlx3`) writer fed directly from already-decoded
// per-block TransactionInfo slices.
type EventLogV8StreamConfig struct {
	Dir             string
	FromBlock       uint64
	ToBlock         uint64
	Workers         int
	SpoolMemBytes   int
	SourceBlockHash common.Hash
}

// eventLogV8RowSpool retains compact provisional row descriptors in memory up
// to memLimit bytes in record-aligned <=256 KiB chunks, spilling transparently
// to CRC32C-checksummed sequential chunks on disk when dense epochs exceed the
// memory cap. Every chunk (in memory and on disk) begins and ends on an exact
// complete record boundary.
type eventLogV8RowSpool struct {
	dir      string
	memLimit int
	chunks   [][]byte
	buf      []byte
	memBytes int
	file     *os.File
	path     string
	rows     uint64
	spilled  bool
	sealed   bool
}

func newEventLogV8RowSpool(dir string, memLimit int) *eventLogV8RowSpool {
	if memLimit <= 0 {
		memLimit = defaultEventLogV8StreamSpoolMemBytes
	}
	return &eventLogV8RowSpool{
		dir:      dir,
		memLimit: memLimit,
	}
}

func (s *eventLogV8RowSpool) flushCurrentBufToDisk() error {
	if len(s.buf) == 0 {
		return nil
	}
	if err := s.writeChunk(s.buf); err != nil {
		return err
	}
	s.buf = s.buf[:0]
	return nil
}

func (s *eventLogV8RowSpool) spillInMemoryChunks() error {
	file, err := os.CreateTemp(s.dir, ".event-log-v8-spool-*.tmp")
	if err != nil {
		return err
	}
	s.file = file
	s.path = file.Name()
	s.spilled = true

	for i, chunk := range s.chunks {
		if err := s.writeChunk(chunk); err != nil {
			return err
		}
		s.chunks[i] = nil
	}
	s.chunks = nil
	if err := s.flushCurrentBufToDisk(); err != nil {
		return err
	}
	s.memBytes = 0
	if cap(s.buf) > eventLogV8SpoolChunkBytes {
		s.buf = make([]byte, 0, eventLogV8SpoolChunkBytes)
	}
	return nil
}

func (s *eventLogV8RowSpool) appendRecord(rec []byte) error {
	if s.sealed {
		return errors.New("snapshots: event-log V8 stream spool is already sealed")
	}
	if !s.spilled && s.memBytes+len(rec) > s.memLimit {
		if err := s.spillInMemoryChunks(); err != nil {
			return err
		}
	}
	if s.spilled {
		if len(rec) > eventLogV8SpoolChunkBytes {
			// Flush buffered whole records first so an oversized single record
			// writes in its own CRC-framed chunk.
			if err := s.flushCurrentBufToDisk(); err != nil {
				return err
			}
			if err := s.writeChunk(rec); err != nil {
				return err
			}
			s.rows++
			return nil
		}
		if len(s.buf) > 0 && len(s.buf)+len(rec) > eventLogV8SpoolChunkBytes {
			if err := s.flushCurrentBufToDisk(); err != nil {
				return err
			}
		}
		s.buf = append(s.buf, rec...)
		s.rows++
		return nil
	}

	// Still within memLimit: keep exact complete-record chunks <= eventLogV8SpoolChunkBytes
	// (with oversized single records in their own dedicated chunk) so an eventual
	// spill never splits a variable-length record across chunk boundaries.
	if len(rec) > eventLogV8SpoolChunkBytes {
		if len(s.buf) > 0 {
			s.chunks = append(s.chunks, s.buf)
			s.buf = nil
		}
		s.chunks = append(s.chunks, bytes.Clone(rec))
		s.memBytes += len(rec)
		s.rows++
		return nil
	}
	if len(s.buf) > 0 && len(s.buf)+len(rec) > eventLogV8SpoolChunkBytes {
		s.chunks = append(s.chunks, s.buf)
		s.buf = nil
	}
	if len(s.buf)+len(rec) > cap(s.buf) {
		chunkCapLimit := min(s.memLimit, eventLogV8SpoolChunkBytes)
		nextCap := cap(s.buf) * 2
		if nextCap < min(chunkCapLimit, 64<<10) {
			nextCap = min(chunkCapLimit, 64<<10)
		}
		if nextCap > chunkCapLimit {
			nextCap = chunkCapLimit
		}
		if nextCap < len(s.buf)+len(rec) {
			nextCap = len(s.buf) + len(rec)
		}
		grown := make([]byte, len(s.buf), nextCap)
		copy(grown, s.buf)
		s.buf = grown
	}
	s.buf = append(s.buf, rec...)
	s.memBytes += len(rec)
	s.rows++
	return nil
}

func (s *eventLogV8RowSpool) writeChunk(chunk []byte) error {
	if len(chunk) == 0 {
		return nil
	}
	if uint64(len(chunk)) > math.MaxUint32 {
		return errors.New("snapshots: event-log V8 spool chunk exceeds uint32 limit")
	}
	var hdr [8]byte
	binary.BigEndian.PutUint32(hdr[0:4], uint32(len(chunk)))
	binary.BigEndian.PutUint32(hdr[4:8], crc32.Checksum(chunk, eventLogV8SpoolCRC))
	if _, err := s.file.Write(hdr[:]); err != nil {
		return err
	}
	_, err := s.file.Write(chunk)
	return err
}

func (s *eventLogV8RowSpool) seal() error {
	if s.sealed {
		return nil
	}
	if s.spilled {
		if err := s.flushCurrentBufToDisk(); err != nil {
			return err
		}
		s.buf = nil
		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			return err
		}
	}
	s.sealed = true
	return nil
}

type provisionalEventLogRow struct {
	blockID       uint64
	txIndex       uint64
	logIndex      uint64
	provAddrID    uint64
	payloadFrame  uint64
	payloadOffset uint64
	payloadLength uint64
	provTopicIDs  []uint64
}

func appendProvisionalEventLogRow(dst []byte, row provisionalEventLogRow) []byte {
	dst = binary.AppendUvarint(dst, row.blockID)
	dst = binary.AppendUvarint(dst, row.txIndex)
	dst = binary.AppendUvarint(dst, row.logIndex)
	dst = binary.AppendUvarint(dst, row.provAddrID)
	dst = binary.AppendUvarint(dst, row.payloadFrame)
	dst = binary.AppendUvarint(dst, row.payloadOffset)
	dst = binary.AppendUvarint(dst, row.payloadLength)
	dst = binary.AppendUvarint(dst, uint64(len(row.provTopicIDs)))
	for _, tid := range row.provTopicIDs {
		dst = binary.AppendUvarint(dst, tid)
	}
	return dst
}

func decodeProvisionalEventLogRow(r *bytes.Reader, topicScratch []uint64) (provisionalEventLogRow, []uint64, error) {
	var row provisionalEventLogRow
	var err error
	if row.blockID, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.txIndex, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.logIndex, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.provAddrID, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.payloadFrame, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.payloadOffset, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	if row.payloadLength, err = binary.ReadUvarint(r); err != nil {
		return row, topicScratch, err
	}
	tc, err := binary.ReadUvarint(r)
	if err != nil {
		return row, topicScratch, err
	}
	if tc > uint64(r.Len()) || tc > uint64(math.MaxInt) {
		return row, topicScratch, errors.New("snapshots: event-log V8 spool topic count exceeds remaining bytes")
	}
	n := int(tc)
	if cap(topicScratch) < n {
		topicScratch = make([]uint64, n)
	} else {
		topicScratch = topicScratch[:n]
	}
	for i := 0; i < n; i++ {
		tid, err := binary.ReadUvarint(r)
		if err != nil {
			return row, topicScratch, err
		}
		topicScratch[i] = tid
	}
	row.provTopicIDs = topicScratch
	return row, topicScratch, nil
}

func (s *eventLogV8RowSpool) iterate(ctx context.Context, fn func(provisionalEventLogRow) error) error {
	if !s.sealed {
		return errors.New("snapshots: event-log V8 stream spool is not sealed")
	}
	var (
		seen         uint64
		topicScratch []uint64
	)
	consumeSlice := func(data []byte) error {
		reader := bytes.NewReader(data)
		for reader.Len() > 0 {
			if seen&2047 == 0 && ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			row, nextScratch, err := decodeProvisionalEventLogRow(reader, topicScratch)
			if err != nil {
				return fmt.Errorf("snapshots: decode event-log V8 spool row %d: %w", seen, err)
			}
			topicScratch = nextScratch
			if err := fn(row); err != nil {
				return err
			}
			seen++
		}
		return nil
	}
	if !s.spilled {
		for _, chunk := range s.chunks {
			if err := consumeSlice(chunk); err != nil {
				return err
			}
		}
		if len(s.buf) > 0 {
			if err := consumeSlice(s.buf); err != nil {
				return err
			}
		}
	} else {
		if _, err := s.file.Seek(0, io.SeekStart); err != nil {
			return err
		}
		var readBuf []byte
		for {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			var hdr [8]byte
			if _, err := io.ReadFull(s.file, hdr[:]); err != nil {
				if errors.Is(err, io.EOF) {
					break
				}
				return err
			}
			chunkLen := int(binary.BigEndian.Uint32(hdr[0:4]))
			wantCRC := binary.BigEndian.Uint32(hdr[4:8])
			if chunkLen <= 0 {
				return errors.New("snapshots: event-log V8 spool invalid empty chunk")
			}
			if cap(readBuf) < chunkLen {
				readBuf = make([]byte, chunkLen)
			} else {
				readBuf = readBuf[:chunkLen]
			}
			if _, err := io.ReadFull(s.file, readBuf); err != nil {
				return err
			}
			if crc32.Checksum(readBuf, eventLogV8SpoolCRC) != wantCRC {
				return errors.New("snapshots: event-log V8 spool chunk checksum mismatch")
			}
			if err := consumeSlice(readBuf); err != nil {
				return err
			}
		}
	}
	if seen != s.rows {
		return fmt.Errorf("snapshots: event-log V8 spool read %d rows, want %d", seen, s.rows)
	}
	return nil
}

func (s *eventLogV8RowSpool) close() {
	if s == nil {
		return
	}
	if s.file != nil {
		_ = s.file.Close()
		s.file = nil
	}
	if s.path != "" {
		_ = os.Remove(s.path)
		s.path = ""
	}
	s.chunks = nil
	s.buf = nil
	s.memBytes = 0
}

// EventLogV8StreamWriter builds a byte-for-byte identical EventLog V8
// (`gtevlg8`) + Index V3 (`gtevlx3`) companion pair in a single pass over
// canonical block receipts.
//
// Payload frames (Zstd-Better 128 KiB) compress immediately during AddBlock,
// while compact ~20B/row provisional metadata descriptors spool and remap to
// lexicographically sorted address/topic dictionary IDs on Finish.
type EventLogV8StreamWriter struct {
	cfg     EventLogV8StreamConfig
	leafDir string
	ref     SegmentRef

	payloadFile *os.File
	payloadPath string
	payload     *eventLogV3PayloadWriter
	spool       *eventLogV8RowSpool

	blocks             []eventLogV3Block
	provAddrs          []common.Address
	provAddrCounts     []uint64
	provAddrByAddr     map[common.Address]uint32
	provTopicPosKeys   []eventLogTopicLookupKeyBytes
	provTopicPosCounts []uint64
	provTopicPosByKey  map[eventLogTopicLookupKeyBytes]uint32

	rowScratch   []byte
	topicScratch []uint64
	rowCount     uint64
	hasLastBlock bool
	lastBlockNum uint64

	stickyErr error
	finished  bool
	aborted   bool
}

// NewEventLogV8StreamWriter initializes a single-pass streaming EventLog V8+V3
// writer covering [cfg.FromBlock, cfg.ToBlock]. Callers must call either Finish
// or Abort (defer w.Abort() is safe because Abort is a no-op after Finish).
func NewEventLogV8StreamWriter(ctx context.Context, cfg EventLogV8StreamConfig) (*EventLogV8StreamWriter, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Dir == "" {
		return nil, errors.New("snapshots: event-log V8 stream directory is empty")
	}
	if cfg.ToBlock < cfg.FromBlock {
		return nil, fmt.Errorf("snapshots: event-log V8 stream range [%d,%d] is inverted", cfg.FromBlock, cfg.ToBlock)
	}
	relPath := EventLogSegmentPath(cfg.FromBlock, cfg.ToBlock)
	ref := SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLog,
		FromTxNum: cfg.FromBlock,
		ToTxNum:   cfg.ToBlock,
		Path:      filepath.ToSlash(relPath),
	}
	if err := validateSegmentRef(ref); err != nil {
		return nil, err
	}
	leafDir := filepath.Join(cfg.Dir, filepath.Dir(ref.Path))
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		return nil, err
	}
	payloadFile, payloadPath, err := createStateDomainChangeBinaryTempFileInDir(leafDir, "event-log-v8-payload")
	if err != nil {
		return nil, err
	}
	workers := cfg.Workers
	if workers <= 0 {
		workers = eventLogPayloadWorkers()
	}
	return &EventLogV8StreamWriter{
		cfg:               cfg,
		leafDir:           leafDir,
		ref:               ref,
		payloadFile:       payloadFile,
		payloadPath:       payloadPath,
		payload:           newEventLogV3PayloadWriterWithContextOptions(ctx, payloadFile, workers, eventLogV8PayloadTarget, true),
		spool:             newEventLogV8RowSpool(leafDir, cfg.SpoolMemBytes),
		provAddrByAddr:    make(map[common.Address]uint32),
		provTopicPosByKey: make(map[eventLogTopicLookupKeyBytes]uint32),
		rowScratch:        make([]byte, 0, 128),
		topicScratch:      make([]uint64, 0, 8),
	}, nil
}

// AddBlock ingests one canonical block's decoded TransactionInfo slice in
// strictly ascending block order within [FromBlock, ToBlock]. Empty blocks
// (zero non-nil logs) are validated for ordering/range and omitted from the
// V8 block dictionary, matching the canonical two-pass EventLog V8 builder.
func (w *EventLogV8StreamWriter) AddBlock(blockNum uint64, blockHash common.Hash, infos []*corepb.TransactionInfo) error {
	if w == nil || w.finished || w.aborted {
		return errors.New("snapshots: event-log V8 stream writer is closed")
	}
	if w.stickyErr != nil {
		return w.stickyErr
	}
	if blockNum < w.cfg.FromBlock || blockNum > w.cfg.ToBlock {
		return fmt.Errorf("snapshots: V8 stream block %d outside [%d,%d]", blockNum, w.cfg.FromBlock, w.cfg.ToBlock)
	}
	if w.hasLastBlock && blockNum <= w.lastBlockNum {
		return fmt.Errorf("snapshots: V8 stream block %d is not strictly increasing after %d", blockNum, w.lastBlockNum)
	}
	if blockNum == w.cfg.ToBlock && w.cfg.SourceBlockHash != (common.Hash{}) && blockHash != w.cfg.SourceBlockHash {
		return fmt.Errorf("snapshots: V8 stream ToBlock %d hash %s does not match configured SourceBlockHash %s",
			blockNum, blockHash.Hex(), w.cfg.SourceBlockHash.Hex())
	}

	// Pre-validate every non-nil log BEFORE mutating any writer state so
	// rejected inputs never corrupt ordering or leave partial block state.
	var checkLogIdx uint64
	for txIndex, info := range infos {
		for _, logMsg := range info.GetLog() {
			if logMsg == nil {
				continue
			}
			if blockHash == (common.Hash{}) {
				return fmt.Errorf("snapshots: V8 stream block %d has zero block hash", blockNum)
			}
			for _, rawTopic := range logMsg.GetTopics() {
				if len(rawTopic) != common.HashLength {
					return fmt.Errorf("snapshots: V8 stream row block=%d tx=%d log=%d topic length %d", blockNum, txIndex, checkLogIdx, len(rawTopic))
				}
			}
			checkLogIdx++
		}
	}

	w.hasLastBlock = true
	w.lastBlockNum = blockNum

	failWrite := func(err error) error {
		w.stickyErr = err
		return err
	}

	blockRecorded := false
	var blockID uint64
	logIndex := uint64(0)
	for txIndex, info := range infos {
		logs := info.GetLog()
		for _, logMsg := range logs {
			if logMsg == nil {
				continue
			}
			rawTopics := logMsg.GetTopics()
			if !blockRecorded {
				blockID = uint64(len(w.blocks))
				w.blocks = append(w.blocks, eventLogV3Block{number: blockNum, hash: blockHash})
				blockRecorded = true
			}
			addr := eventLogAddress(logMsg.GetAddress())
			provAddrID, ok := w.provAddrByAddr[addr]
			if !ok {
				if uint64(len(w.provAddrs)) >= uint64(math.MaxUint32) {
					return failWrite(errors.New("snapshots: V8 stream address dictionary overflow"))
				}
				provAddrID = uint32(len(w.provAddrs))
				w.provAddrs = append(w.provAddrs, addr)
				w.provAddrCounts = append(w.provAddrCounts, 0)
				w.provAddrByAddr[addr] = provAddrID
			}
			w.provAddrCounts[provAddrID]++

			w.topicScratch = w.topicScratch[:0]
			for pos, rawTopic := range rawTopics {
				var topic common.Hash
				copy(topic[:], rawTopic)
				tKey := makeEventLogTopicLookupKeyBytes(uint64(pos), topic)
				provTopicPosID, exists := w.provTopicPosByKey[tKey]
				if !exists {
					if uint64(len(w.provTopicPosKeys)) >= uint64(math.MaxUint32) {
						return failWrite(errors.New("snapshots: V8 stream topic dictionary overflow"))
					}
					provTopicPosID = uint32(len(w.provTopicPosKeys))
					w.provTopicPosKeys = append(w.provTopicPosKeys, tKey)
					w.provTopicPosCounts = append(w.provTopicPosCounts, 0)
					w.provTopicPosByKey[tKey] = provTopicPosID
				}
				w.provTopicPosCounts[provTopicPosID]++
				w.topicScratch = append(w.topicScratch, uint64(provTopicPosID))
			}

			frame, offset, payloadLen, err := w.payload.addEventLogV8(w.rowCount, logMsg)
			if err != nil {
				return failWrite(err)
			}
			w.rowScratch = appendProvisionalEventLogRow(w.rowScratch[:0], provisionalEventLogRow{
				blockID:       blockID,
				txIndex:       uint64(txIndex),
				logIndex:      logIndex,
				provAddrID:    uint64(provAddrID),
				payloadFrame:  frame,
				payloadOffset: offset,
				payloadLength: payloadLen,
				provTopicIDs:  w.topicScratch,
			})
			if err := w.spool.appendRecord(w.rowScratch); err != nil {
				return failWrite(err)
			}
			logIndex++
			w.rowCount++
		}
	}
	return nil
}

// Finish seals payload compression, remaps provisional dictionary IDs to
// lexicographically sorted V8 IDs, writes and verifies the content-addressed
// EventLog V8 (.seg) and Index V3 (.idx) files, and cleans all temp artifacts.
func (w *EventLogV8StreamWriter) Finish(ctx context.Context) (eventRef SegmentRef, indexRef SegmentRef, retErr error) {
	if w == nil || w.finished || w.aborted {
		return SegmentRef{}, SegmentRef{}, errors.New("snapshots: event-log V8 stream writer is closed")
	}
	if w.stickyErr != nil {
		w.Abort()
		return SegmentRef{}, SegmentRef{}, w.stickyErr
	}
	if w.cfg.SourceBlockHash != (common.Hash{}) && (!w.hasLastBlock || w.lastBlockNum != w.cfg.ToBlock) {
		w.Abort()
		return SegmentRef{}, SegmentRef{}, errors.New("snapshots: missing authenticated terminal event-log block")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		w.Abort()
		return SegmentRef{}, SegmentRef{}, err
	}
	defer func() {
		w.cleanupScratch()
		if retErr == nil {
			w.finished = true
		} else {
			w.aborted = true
		}
	}()

	// 1. Drain payload compression pipeline so payloadFrames and payloadFile are complete.
	if err := w.payload.flush(w.rowCount - uint64(w.payload.rows)); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	if err := w.payload.drain(); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	w.payload.close()
	payloadFrames := w.payload.frames

	// 2. Seal provisional row spool.
	if err := w.spool.seal(); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}

	// 3. Build lexicographically sorted dictionaries & remap tables with zero
	// redundant hash maps (indirect uint32 sort + sorted binary search on unique
	// 32-byte topic hashes).
	w.provAddrByAddr = nil
	w.provTopicPosByKey = nil

	addrOrder := make([]uint32, len(w.provAddrs))
	for i := range addrOrder {
		addrOrder[i] = uint32(i)
	}
	slices.SortFunc(addrOrder, func(a, b uint32) int {
		return bytes.Compare(w.provAddrs[a][:], w.provAddrs[b][:])
	})
	addressKeys := make([]string, len(addrOrder))
	remapAddr := make([]uint64, len(addrOrder))
	sortedAddrCounts := make([]uint64, len(addrOrder))
	for sortedID, provID := range addrOrder {
		addressKeys[sortedID] = string(w.provAddrs[provID][:])
		remapAddr[provID] = uint64(sortedID)
		sortedAddrCounts[sortedID] = w.provAddrCounts[provID]
	}
	addrOrder = nil
	w.provAddrs = nil
	w.provAddrCounts = nil

	topicOrder := make([]uint32, len(w.provTopicPosKeys))
	for i := range topicOrder {
		topicOrder[i] = uint32(i)
	}
	slices.SortFunc(topicOrder, func(a, b uint32) int {
		return bytes.Compare(w.provTopicPosKeys[a][:], w.provTopicPosKeys[b][:])
	})
	topicKeys := make([]string, len(topicOrder))
	remapTopicPos := make([]uint64, len(topicOrder))
	sortedTopicPosCounts := make([]uint64, len(topicOrder))
	for sortedPosID, provID := range topicOrder {
		topicKeys[sortedPosID] = string(w.provTopicPosKeys[provID][:])
		remapTopicPos[provID] = uint64(sortedPosID)
		sortedTopicPosCounts[sortedPosID] = w.provTopicPosCounts[provID]
	}
	topicOrder = nil
	w.provTopicPosKeys = nil
	w.provTopicPosCounts = nil

	topicValueKeys := make([]string, len(topicKeys))
	for i, key := range topicKeys {
		topicValueKeys[i] = key[8:]
	}
	sort.Strings(topicValueKeys)
	topicValueKeys = slices.Compact(topicValueKeys)

	// 4. Stream provisional spool once sequentially to build row frames & postings.
	rowData, rowName, err := createStateDomainChangeBinaryTempFileInDir(w.leafDir, "event-log-v8-row")
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	defer func() {
		_ = rowData.Close()
		_ = os.Remove(rowName)
	}()

	var rowFrames []eventLogV3Frame
	rowBuf := make([]eventLogV3Row, 0, eventLogV8RowFrameRows)
	var topicArena []uint64
	var rowRawScratch, rowCompScratch []byte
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
		rowFrames = append(rowFrames, eventLogV3Frame{
			firstRow: rowIndex - uint64(len(rowBuf)),
			dataOff:  uint64(off),
			dataLen:  storedLen,
			rowCount: uint32(len(rowBuf)),
			checksum: crc32.ChecksumIEEE(raw),
			rawLen:   uint32(len(raw)),
		})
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

	if err := w.spool.iterate(ctx, func(prow provisionalEventLogRow) error {
		addressID := remapAddr[prow.provAddrID]
		addressRows := addressPostingsSlice[addressID]
		if addressRows == nil {
			count := sortedAddrCounts[addressID]
			if count > math.MaxInt {
				return errors.New("snapshots: V8 address posting count exceeds platform limits")
			}
			addressRows = make([]uint64, 0, int(count))
		}
		addressPostingsSlice[addressID] = append(addressRows, rowIndex)

		if len(prow.provTopicIDs) > 0 && topicArena == nil {
			arenaRows := min(w.rowCount, uint64(eventLogV8RowFrameRows))
			topicArena = make([]uint64, 0, int(arenaRows)*min(len(prow.provTopicIDs), 8))
		}
		topicStart := len(topicArena)
		for _, provTopicPosID := range prow.provTopicIDs {
			topicPosID := remapTopicPos[provTopicPosID]
			topicValIdx, found := slices.BinarySearch(topicValueKeys, topicKeys[topicPosID][8:])
			if !found {
				return errors.New("snapshots: V8 stream missing topic value key")
			}
			topicArena = append(topicArena, uint64(topicValIdx))
			topicRows := topicPostingsSlice[topicPosID]
			if topicRows == nil {
				count := sortedTopicPosCounts[topicPosID]
				if count > math.MaxInt {
					return errors.New("snapshots: V8 topic posting count exceeds platform limits")
				}
				topicRows = make([]uint64, 0, int(count))
			}
			topicPostingsSlice[topicPosID] = append(topicRows, rowIndex)
		}
		rowBuf = append(rowBuf, eventLogV3Row{
			blockID:       prow.blockID,
			txIndex:       prow.txIndex,
			logIndex:      prow.logIndex,
			addressID:     addressID,
			payloadFrame:  prow.payloadFrame,
			payloadOffset: prow.payloadOffset,
			payloadLength: prow.payloadLength,
			topicIDs:      topicArena[topicStart:len(topicArena)],
		})
		rowIndex++
		if uint64(len(rowBuf)) == eventLogV8RowFrameRows {
			return flushRows()
		}
		return nil
	}); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	if rowIndex != w.rowCount {
		return SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: V8 stream emitted %d rows, want %d", rowIndex, w.rowCount)
	}
	if err := flushRows(); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}

	// Release spool scratch and remap slices immediately before building lookup sections.
	w.spool.close()
	remapAddr = nil
	sortedAddrCounts = nil
	remapTopicPos = nil
	sortedTopicPosCounts = nil

	addressPostings := make(map[string][]uint64, len(addressKeys))
	for i, key := range addressKeys {
		if rows := addressPostingsSlice[i]; len(rows) > 0 {
			addressPostings[key] = rows
		}
	}
	addressPostingsSlice = nil
	addressLookup, err := buildEventLogLookupV5(w.leafDir, "event-log-v8-address", eventLogAddressLookupKeySize, addressPostings)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	addressPostings = nil
	defer addressLookup.close()

	topicPostings := make(map[string][]uint64, len(topicKeys))
	for i, key := range topicKeys {
		if rows := topicPostingsSlice[i]; len(rows) > 0 {
			topicPostings[key] = rows
		}
	}
	topicPostingsSlice = nil
	topicLookup, err := buildEventLogLookupV5UnifiedTopics(w.leafDir, "event-log-v8-topic", topicValueKeys, topicPostings)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	topicPostings = nil
	topicValueKeys = nil
	defer topicLookup.close()

	blockDictLength := uint64(8 + len(w.blocks)*(8+common.HashLength))
	txDictLength := uint64(8) // V8 is txDict-free: 8-byte zero count
	rowDirLength := uint64(8 + len(rowFrames)*eventLogV3FrameDirEntry)
	payloadDirLength := uint64(8 + len(payloadFrames)*eventLogV3FrameDirEntry)
	rowStat, err := rowData.Stat()
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	payloadStat, err := w.payloadFile.Stat()
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	h := eventLogV3Header{
		fromBlock:     w.cfg.FromBlock,
		toBlock:       w.cfg.ToBlock,
		rowCount:      w.rowCount,
		rowFrameRows:  eventLogV8RowFrameRows,
		payloadTarget: eventLogV8PayloadTarget,
	}
	h.blockDictOffset, h.blockDictLength = eventLogV3HeaderSize, blockDictLength
	h.txDictOffset, h.txDictLength = h.blockDictOffset+h.blockDictLength, txDictLength
	h.rowDirOffset, h.rowDirLength = h.txDictOffset+h.txDictLength, rowDirLength
	h.rowDataOffset, h.rowDataLength = h.rowDirOffset+h.rowDirLength, uint64(rowStat.Size())
	h.payloadDirOffset, h.payloadDirLength = h.rowDataOffset+h.rowDataLength, payloadDirLength
	h.payloadDataOffset, h.payloadDataLength = h.payloadDirOffset+h.payloadDirLength, uint64(payloadStat.Size())
	h.addressIndexOffset, h.addressIndexLength = h.payloadDataOffset+h.payloadDataLength, addressLookup.length()
	h.topicIndexOffset, h.topicIndexLength = h.addressIndexOffset+h.addressIndexLength, topicLookup.length()

	finalTmp, finalName, err := createStateDomainChangeBinaryTempFileInDir(w.leafDir, filepath.Base(w.ref.Path))
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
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
	if err := writeEventLogV8File(finalTmp, h, w.blocks, rowFrames, rowData, payloadFrames, w.payloadFile, addressLookup, topicLookup); err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	size, checksum, err := closeAndHashStateDomainChangeBinaryTemp(finalTmp, finalName)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	finalTmp = nil

	finalRel := filepath.ToSlash(contentAddressedSnapshotPath(w.ref.Path, checksum))
	activeScope := newPendingOutputScope(w.cfg.Dir)
	defer func() {
		if retErr == nil {
			handoffPendingOutputsToContext(ctx, w.cfg.Dir, activeScope, eventRef, indexRef)
			activeScope.Release()
		} else {
			created := activeScope.ReleaseForCleanup()
			queueOrReclaimUnreferencedBuiltOutputs(ctx, w.cfg.Dir, nil, created...)
		}
	}()
	outcome, err := installImmutableSnapshotFile(w.cfg.Dir, finalRel, finalName, size, checksum, activeScope)
	if outcome.SrcConsumed {
		removeFinalTmp = false
	}
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	evRef := w.ref
	evRef.Path, evRef.Size, evRef.Checksum = finalRel, size, checksum
	if w.cfg.SourceBlockHash != (common.Hash{}) {
		evRef.SourceBlockHash = w.cfg.SourceBlockHash.Hex()
	}
	if err := CheckEventLogSegmentContext(ctx, w.cfg.Dir, evRef); err != nil {
		return SegmentRef{}, SegmentRef{}, fmt.Errorf("snapshots: verify newly written stream V8 event log: %w", err)
	}

	idxRef, err := writeEventLogIndexV3SegmentWithScope(w.cfg.Dir, SegmentRef{
		Dataset:   SegmentDatasetEventLog,
		Kind:      SegmentEventLogIndex,
		FromTxNum: w.cfg.FromBlock,
		ToTxNum:   w.cfg.ToBlock,
		Path:      EventLogIndexSegmentPath(w.cfg.FromBlock, w.cfg.ToBlock),
	}, addressKeys, topicKeys, activeScope)
	if err != nil {
		return SegmentRef{}, SegmentRef{}, err
	}
	return evRef, idxRef, nil
}

// Abort tears down payload workers and removes all temporary scratch files.
// Safe to call multiple times or as a deferred cleanup after Finish.
func (w *EventLogV8StreamWriter) Abort() {
	if w == nil || w.finished || w.aborted {
		return
	}
	w.aborted = true
	w.cleanupScratch()
}

func (w *EventLogV8StreamWriter) cleanupScratch() {
	if w.payload != nil {
		w.payload.close()
		w.payload = nil
	}
	if w.payloadFile != nil {
		_ = w.payloadFile.Close()
		w.payloadFile = nil
	}
	if w.payloadPath != "" {
		_ = os.Remove(w.payloadPath)
		w.payloadPath = ""
	}
	if w.spool != nil {
		w.spool.close()
		w.spool = nil
	}
}

// SnapshotDir returns the target snapshot directory configured for this writer.
func (w *EventLogV8StreamWriter) SnapshotDir() string {
	if w == nil {
		return ""
	}
	return w.cfg.Dir
}

// WithPendingOutputScope pins newly installed immutable snapshot outputs in dir
// across multi-step build -> publish sequences (such as EventLogV8StreamWriter.Finish
// followed by ManifestEventLogPublisher.PublishEventLogEpoch) until the returned
// release callback is invoked.
func WithPendingOutputScope(ctx context.Context, dir string) (context.Context, func()) {
	return withPendingOutputScope(ctx, dir)
}

// ReclaimUnreferencedEventLogOutputs removes newly built EventLog segment files
// on a failed publish path using snapshots' lock-safe, pin-aware reclamation.
func ReclaimUnreferencedEventLogOutputs(dir string, refs ...SegmentRef) {
	if dir == "" || len(refs) == 0 {
		return
	}
	cands := make([]builtOutputCleanupCandidate, 0, len(refs))
	for _, ref := range refs {
		if ref.Path != "" {
			cands = append(cands, builtOutputCleanupCandidate{ref: ref})
		}
	}
	if len(cands) == 0 {
		return
	}
	reclaimUnreferencedBuiltOutputs(dir, nil, cands...)
}
