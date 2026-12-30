package snapshots

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	stateDomainChangeBinaryAccessorV6HeaderSize = 112
	stateDomainChangeBinaryAccessorV6BlockKeys  = 128
	stateDomainChangeBinaryAccessorV6BlockTail  = 28
	stateDomainChangeBinaryAccessorV6StoredRaw  = uint32(1 << 31)
	stateDomainChangeBinaryAccessorV7HeaderSize = uint64(120)
	historyAccessorSparseStride                 = uint64(32)
	historyAccessorDirectoryReadLimit           = uint64(64 << 10)

	// Defensive guards: if an interrupted pre-v1.0 offline history migration
	// journal exists on disk, GC and compactors refuse to mutate retired files.
	historyReferenceMigrationJournalFile = ".history-reference-migration.json"
	historyCDCMigrationJournalFile       = ".history-cdc-migration.json"
)

var errPendingHistoryMigrationJournal = errors.New("snapshots: pending history migration journal blocks mutation")

func hasPendingHistoryMigrationJournal(dir string) (bool, error) {
	for _, name := range []string{historyReferenceMigrationJournalFile, historyCDCMigrationJournalFile} {
		_, err := os.Lstat(filepath.Join(dir, name))
		if err == nil {
			return true, nil
		}
		if !os.IsNotExist(err) {
			return true, fmt.Errorf("snapshots: inspect pending migration journal %q: %w", name, err)
		}
	}
	return false, nil
}

type stateDomainChangeBinaryAccessorV6Block struct {
	firstKey []byte
	dataOff  uint64
	dataLen  uint32
	rawLen   uint32
	checksum uint32
	keyCount uint32
}

type stateDomainChangeBinaryAccessorV6Header struct {
	version                           uint32
	blockKeys                         uint32
	headerSize                        uint64
	fromTxNum, toTxNum                uint64
	recordCount, keyCount, blockCount uint64
	blockDirLen, keyDataLen           uint64
	dictionaryDigest                  [sha256.Size]byte
	sparseLen                         uint64
}

type stateDomainChangeBinaryAccessorV6Record struct {
	key          []byte
	keyID        uint32
	postings     uint32
	firstSegPage uint32
	segPageSpan  uint32
	minTxNum     uint64
	maxTxNum     uint64
}

func isStateDomainChangeFramedAccessor(version uint32) bool {
	return isHistoryKeyClusteredAccessor(version)
}

func isStateDomainChangeKeyAccessor(version uint32) bool {
	return isHistoryKeyClusteredAccessor(version)
}

func stateDomainChangeAccessorHeaderCRC(raw []byte, version uint32) uint32 {
	sum := crc32.ChecksumIEEE(raw[:112])
	if historyAccessorSupportsSparse(version) {
		sum = crc32.Update(sum, crc32.IEEETable, raw[116:120])
	}
	return sum
}

func unsupportedLegacyHistoryAccessorError(version uint32) error {
	return fmt.Errorf("snapshots: legacy state-domain-change accessor version v%d is unsupported in v1.0 (requires self-indexed V13 paired with V7 history; use archive/pre-v1-legacy-cleanup to upgrade)", version)
}

func unsupportedLegacyHistorySegmentError(desc string) error {
	return fmt.Errorf("snapshots: legacy state-domain-change history %s is unsupported in v1.0 (requires key-clustered V7+V13; use archive/pre-v1-legacy-cleanup to upgrade)", desc)
}

func decodeStateDomainChangeBinaryAccessorKeyHeader(r io.ReaderAt, fileSize uint64) (stateDomainChangeBinaryAccessorV6Header, error) {
	if fileSize < 12 {
		return stateDomainChangeBinaryAccessorV6Header{}, io.ErrUnexpectedEOF
	}
	var raw [12]byte
	if _, err := r.ReadAt(raw[:], 0); err != nil {
		return stateDomainChangeBinaryAccessorV6Header{}, err
	}
	if !bytes.Equal(raw[:8], stateDomainChangeBinaryAccessorMagic[:]) {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: invalid state-domain-change accessor magic")
	}
	version := binary.BigEndian.Uint32(raw[8:12])
	if version == stateDomainChangeBinaryAccessorVersionV13 {
		return decodeStateDomainChangeBinaryAccessorV13Header(r, fileSize)
	}
	if version >= 1 && version < stateDomainChangeBinaryAccessorVersionV13 {
		return stateDomainChangeBinaryAccessorV6Header{}, unsupportedLegacyHistoryAccessorError(version)
	}
	return stateDomainChangeBinaryAccessorV6Header{}, fmt.Errorf("snapshots: unsupported state-domain-change accessor version %d", version)
}

func stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, index uint64) (stateDomainChangeBinaryAccessorV6Block, error) {
	if index >= h.blockCount {
		return stateDomainChangeBinaryAccessorV6Block{}, io.EOF
	}
	dirStart := h.headerSize
	entriesStart := dirStart + h.blockCount*8
	dirEnd := dirStart + h.blockDirLen - h.sparseLen
	var offsets [16]byte
	n := 8
	if index+1 < h.blockCount {
		n = 16
	}
	if _, err := r.ReadAt(offsets[:n], int64(dirStart+index*8)); err != nil {
		return stateDomainChangeBinaryAccessorV6Block{}, err
	}
	off := binary.BigEndian.Uint64(offsets[:8])
	next := dirEnd
	if n == 16 {
		next = binary.BigEndian.Uint64(offsets[8:])
	}
	if off < entriesStart || off >= next || next > dirEnd || next-off < 2+stateDomainChangeBinaryAccessorV6BlockTail || next-off > 2+math.MaxUint16+stateDomainChangeBinaryAccessorV6BlockTail || index == 0 && off != entriesStart {
		return stateDomainChangeBinaryAccessorV6Block{}, errors.New("snapshots: invalid V13 accessor block directory offset")
	}
	raw := make([]byte, next-off)
	if _, err := r.ReadAt(raw, int64(off)); err != nil {
		return stateDomainChangeBinaryAccessorV6Block{}, err
	}
	keyLen := uint64(binary.BigEndian.Uint16(raw[:2]))
	if keyLen == 0 || next-off != 2+keyLen+stateDomainChangeBinaryAccessorV6BlockTail {
		return stateDomainChangeBinaryAccessorV6Block{}, errors.New("snapshots: invalid V13 accessor block directory entry")
	}
	key := append([]byte(nil), raw[2:2+keyLen]...)
	tail := raw[2+keyLen:]
	entryCRC := crc32.NewIEEE()
	_, _ = entryCRC.Write(key)
	_, _ = entryCRC.Write(tail[:24])
	if binary.BigEndian.Uint32(tail[24:28]) != entryCRC.Sum32() {
		return stateDomainChangeBinaryAccessorV6Block{}, errors.New("snapshots: V13 accessor block directory checksum mismatch")
	}
	block := stateDomainChangeBinaryAccessorV6Block{
		firstKey: key, dataOff: binary.BigEndian.Uint64(tail[0:8]),
		dataLen: binary.BigEndian.Uint32(tail[8:12]), rawLen: binary.BigEndian.Uint32(tail[12:16]),
		checksum: binary.BigEndian.Uint32(tail[16:20]), keyCount: binary.BigEndian.Uint32(tail[20:24]),
	}
	maxKeys := h.effectiveBlockKeys()
	if block.keyCount == 0 || block.keyCount > maxKeys {
		return stateDomainChangeBinaryAccessorV6Block{}, errors.New("snapshots: invalid V13 accessor key block count")
	}
	base := index * uint64(maxKeys)
	if base >= h.keyCount || uint64(block.keyCount) != min(uint64(maxKeys), h.keyCount-base) {
		return stateDomainChangeBinaryAccessorV6Block{}, errors.New("snapshots: inconsistent V13 dictionary block key count")
	}
	return block, nil
}

func stateDomainChangeBinaryAccessorV6ReadBlockDirectory(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header) ([]stateDomainChangeBinaryAccessorV6Block, error) {
	blocks := make([]stateDomainChangeBinaryAccessorV6Block, 0, h.blockCount)
	var previous []byte
	for i := uint64(0); i < h.blockCount; i++ {
		block, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r, h, i)
		if err != nil {
			return nil, err
		}
		if i > 0 && bytes.Compare(previous, block.firstKey) >= 0 {
			return nil, errors.New("snapshots: V13 accessor block keys not sorted")
		}
		blocks = append(blocks, block)
		previous = block.firstKey
	}
	return blocks, nil
}

const v13BlockDecodeScratchMaxCap = 1 << 20 // 1 MiB cap for retained V13 scratch buffers

// v13BlockDecodeScratch holds per-stream/per-cursor reusable buffers for full
// V13 key-block decoding. Never share a single instance across concurrent
// readers or across multiple compaction streams.
type v13BlockDecodeScratch struct {
	stored   []byte
	decoded  []byte // strictly disjoint from stored (never aliased on raw blocks)
	keyArena []byte
	records  []stateDomainChangeBinaryAccessorV6Record
}

func (s *v13BlockDecodeScratch) reset() {
	if s == nil {
		return
	}
	clear(s.records)
	s.stored = nil
	s.decoded = nil
	s.keyArena = nil
	s.records = nil
}

// trimDecodeBuffers leaves the returned records and their keyArena intact.
func (s *v13BlockDecodeScratch) trimDecodeBuffers() {
	if cap(s.stored) > v13BlockDecodeScratchMaxCap {
		s.stored = nil
	}
	if cap(s.decoded) > v13BlockDecodeScratchMaxCap {
		s.decoded = nil
	}
}

func (s *v13BlockDecodeScratch) prepareRecords() {
	clear(s.records)
	s.records = s.records[:0]
	if cap(s.keyArena) > v13BlockDecodeScratchMaxCap {
		s.keyArena = nil
	}
	if cap(s.records) > int(stateDomainChangeBinaryAccessorV13BlockKeys) {
		s.records = nil
	}
}

func stateDomainChangeBinaryAccessorV6ReadBlock(r io.ReaderAt, fileSize uint64, h stateDomainChangeBinaryAccessorV6Header, block stateDomainChangeBinaryAccessorV6Block, firstKeyID uint32) ([]stateDomainChangeBinaryAccessorV6Record, error) {
	return stateDomainChangeBinaryAccessorV6ReadBlockInto(r, fileSize, h, block, firstKeyID, nil)
}

// stateDomainChangeBinaryAccessorV6ReadBlockInto reads and validates a V13 block.
// With non-nil scratch, the records and their keys borrow scratch.records and
// scratch.keyArena until the next block decode or reset on the same scratch.
func stateDomainChangeBinaryAccessorV6ReadBlockInto(
	r io.ReaderAt,
	fileSize uint64,
	h stateDomainChangeBinaryAccessorV6Header,
	block stateDomainChangeBinaryAccessorV6Block,
	firstKeyID uint32,
	scratch *v13BlockDecodeScratch,
) ([]stateDomainChangeBinaryAccessorV6Record, error) {
	if scratch != nil {
		defer scratch.trimDecodeBuffers()
	}
	if !isHistoryKeyClusteredAccessor(h.version) {
		return nil, unsupportedLegacyHistoryAccessorError(h.version)
	}
	if block.keyCount == 0 || block.keyCount > h.effectiveBlockKeys() {
		return nil, errors.New("snapshots: invalid accessor key block count")
	}
	keyStart := h.headerSize + h.blockDirLen
	keyEnd := keyStart + h.keyDataLen
	storedLen := uint64(block.dataLen &^ stateDomainChangeBinaryAccessorV6StoredRaw)
	if block.dataOff < keyStart || block.dataOff > keyEnd || storedLen > keyEnd-block.dataOff || historyAccessorFileEnd(h) != fileSize {
		return nil, errors.New("snapshots: V13 accessor key block outside key data")
	}
	if block.rawLen == 0 || uint64(block.rawLen) > historyAccessorV13MaxRawBlockBytes {
		return nil, errors.New("snapshots: V13 accessor key block decoded length is excessive")
	}
	if storedLen == 0 || storedLen > uint64(block.rawLen) || (block.dataLen&stateDomainChangeBinaryAccessorV6StoredRaw != 0 && storedLen != uint64(block.rawLen)) {
		return nil, errors.New("snapshots: V13 accessor key block stored length exceeds raw length")
	}
	var stored []byte
	if scratch != nil {
		scratch.prepareRecords()
		if cap(scratch.stored) < int(storedLen) {
			scratch.stored = make([]byte, storedLen)
		} else {
			scratch.stored = scratch.stored[:storedLen]
		}
		stored = scratch.stored
	} else {
		stored = make([]byte, storedLen)
	}
	if _, err := r.ReadAt(stored, int64(block.dataOff)); err != nil {
		return nil, err
	}
	// Keep scratch.decoded strictly independent of scratch.stored: for raw
	// blocks, decoded aliases stored locally only and is NEVER stored into
	// scratch.decoded so a subsequent compressed DecodeAll can never alias
	// its own source buffer.
	decoded := stored
	if block.dataLen&stateDomainChangeBinaryAccessorV6StoredRaw == 0 {
		_, dec, err := cbCodec()
		if err != nil {
			return nil, err
		}
		var decDst []byte
		if scratch != nil {
			if cap(scratch.decoded) < int(block.rawLen) {
				scratch.decoded = make([]byte, 0, block.rawLen)
			}
			decDst = scratch.decoded[:0:block.rawLen]
		} else {
			decDst = make([]byte, 0, block.rawLen)
		}
		decoded, err = dec.DecodeAll(stored, decDst)
		if err != nil {
			return nil, err
		}
		if scratch != nil && cap(decoded) > cap(scratch.decoded) {
			scratch.decoded = decoded
		}
	}
	if len(decoded) != int(block.rawLen) || crc32.ChecksumIEEE(decoded) != block.checksum {
		return nil, errors.New("snapshots: V13 accessor key block checksum mismatch")
	}
	return decodeStateDomainChangeBinaryAccessorV13BlockInto(decoded, h, block, firstKeyID, scratch)
}

// iterateStateDomainChangeBinaryAccessorV6Keys walks the immutable V13
// dictionary in keyID order.
func iterateStateDomainChangeBinaryAccessorV6Keys(r io.ReaderAt, fileSize uint64, fn func(uint32, []byte) error) (stateDomainChangeBinaryAccessorV6Header, error) {
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(r, fileSize)
	if err != nil {
		return h, err
	}
	reader := r
	if fileSize <= math.MaxInt64 {
		var buffered *stateDomainChangeAccessorValidationReader
		if cra, ok := r.(contextReaderAt); ok {
			if _, already := cra.r.(*stateDomainChangeAccessorValidationReader); !already {
				buffered = acquireStateDomainChangeAccessorValidationReader(cra.r, fileSize)
				defer releaseStateDomainChangeAccessorValidationReader(&buffered)
				reader = contextReaderAt{ctx: cra.ctx, r: buffered}
			}
		} else if _, already := r.(*stateDomainChangeAccessorValidationReader); !already {
			buffered = acquireStateDomainChangeAccessorValidationReader(r, fileSize)
			defer releaseStateDomainChangeAccessorValidationReader(&buffered)
			reader = buffered
		}
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(reader, h)
	if err != nil {
		return h, err
	}
	blockKeys := uint64(h.effectiveBlockKeys())
	var seen uint64
	for blockIndex, block := range blocks {
		records, err := stateDomainChangeBinaryAccessorV6ReadBlock(reader, fileSize, h, block, uint32(uint64(blockIndex)*blockKeys))
		if err != nil {
			return h, err
		}
		for _, record := range records {
			if uint64(record.keyID) != seen {
				return h, errors.New("snapshots: V13 accessor dictionary key IDs are not contiguous")
			}
			if err := fn(record.keyID, record.key); err != nil {
				return h, err
			}
			seen++
		}
	}
	if seen != h.keyCount {
		return h, fmt.Errorf("snapshots: V13 accessor dictionary has %d keys, want %d", seen, h.keyCount)
	}
	return h, nil
}

func decodeStateDomainChangeBinaryAccessorKey(key []byte, change *rawdb.StateDomainChange) error {
	if change == nil || len(key) < 1+common.AccountIDLength {
		return errors.New("snapshots: invalid logical history key")
	}
	flat := rawdb.StateFlatDomain(key[0])
	if flat != rawdb.StateFlatDomainAccountLatest && flat != rawdb.StateFlatDomainKVLatest && flat != rawdb.StateFlatDomainKVGeneration {
		return errors.New("snapshots: invalid flat domain in logical history key")
	}
	change.FlatDomain = flat
	var id common.AccountID
	copy(id[:], key[1:1+common.AccountIDLength])
	change.Owner = id.Address(common.AddressPrefixMainnet)
	rest := key[1+common.AccountIDLength:]
	if flat == rawdb.StateFlatDomainKVLatest {
		if len(rest) < 10 {
			return errors.New("snapshots: invalid KV logical history key")
		}
		change.Generation = binary.BigEndian.Uint64(rest[:8])
		change.Domain = kvdomains.KVDomain(binary.BigEndian.Uint16(rest[8:10]))
		change.Key = append(change.Key[:0], rest[10:]...)
	} else if len(rest) != 0 {
		return errors.New("snapshots: account/generation history key has trailing bytes")
	}
	return nil
}

type historyAccessorSparseGroup struct {
	key                   []byte
	offset, length, index uint64
}

func encodeHistoryAccessorSparseDirectoryWithParams(blocks []stateDomainChangeBinaryAccessorV6Block, stride, readLimit uint64) []byte {
	if uint64(len(blocks)) <= stride {
		return nil
	}
	raw := make([]byte, 4)
	binary.BigEndian.PutUint32(raw, uint32(ceilDiv(uint64(len(blocks)), stride)))
	off := uint64(stateDomainChangeBinaryAccessorV7HeaderSize) + uint64(len(blocks))*8
	for start := 0; start < len(blocks); start += int(stride) {
		end := min(start+int(stride), len(blocks))
		var length uint64
		for _, b := range blocks[start:end] {
			length += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
		}
		key := blocks[start].firstKey
		if len(key) == 0 || len(key) > math.MaxUint16 {
			return nil
		}
		raw = binary.BigEndian.AppendUint16(raw, uint16(len(key)))
		raw = append(raw, key...)
		raw = binary.BigEndian.AppendUint64(raw, off)
		raw = binary.BigEndian.AppendUint32(raw, uint32(length))
		off += length
		if uint64(len(raw)+4) > readLimit {
			return nil
		}
	}
	return binary.BigEndian.AppendUint32(raw, crc32.ChecksumIEEE(raw))
}

func readHistoryAccessorSparseDirectory(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header) ([]historyAccessorSparseGroup, error) {
	if h.sparseLen == 0 {
		return nil, nil
	}
	stride := h.sparseStride()
	readLimit := h.sparseReadLimit()
	if !historyAccessorSupportsSparse(h.version) || h.sparseLen < 8 || h.sparseLen > readLimit || h.sparseLen > h.blockDirLen {
		return nil, errors.New("snapshots: invalid sparse directory length")
	}
	end := h.headerSize + h.blockDirLen - h.sparseLen
	raw := make([]byte, h.sparseLen)
	if _, err := r.ReadAt(raw, int64(end)); err != nil {
		return nil, err
	}
	if binary.BigEndian.Uint32(raw[len(raw)-4:]) != crc32.ChecksumIEEE(raw[:len(raw)-4]) {
		return nil, errors.New("snapshots: sparse directory checksum mismatch")
	}
	count := uint64(binary.BigEndian.Uint32(raw))
	if count != ceilDiv(h.blockCount, stride) || count > uint64(len(raw)-8)/15 {
		return nil, errors.New("snapshots: sparse directory count mismatch")
	}
	pos := 4
	next := h.headerSize + h.blockCount*8
	groups := make([]historyAccessorSparseGroup, 0, count)
	for i := uint64(0); i < count; i++ {
		if len(raw)-4-pos < 14 {
			return nil, io.ErrUnexpectedEOF
		}
		n := int(binary.BigEndian.Uint16(raw[pos:]))
		pos += 2
		if n == 0 || len(raw)-4-pos < n+12 {
			return nil, errors.New("snapshots: invalid sparse key")
		}
		key := raw[pos : pos+n]
		pos += n
		off := binary.BigEndian.Uint64(raw[pos:])
		length := uint64(binary.BigEndian.Uint32(raw[pos+8:]))
		pos += 12
		if off != next || off > end || length == 0 || length > end-off || i > 0 && bytes.Compare(groups[i-1].key, key) >= 0 {
			return nil, errors.New("snapshots: invalid sparse directory coverage/order")
		}
		groups = append(groups, historyAccessorSparseGroup{key, off, length, i * stride})
		next = off + length
	}
	if pos != len(raw)-4 || next != end {
		return nil, errors.New("snapshots: sparse directory trailing bytes or coverage gap")
	}
	return groups, nil
}

func decodeHistoryAccessorDirectoryEntryWithMaxKeys(raw []byte, maxKeys uint32) (stateDomainChangeBinaryAccessorV6Block, error) {
	var block stateDomainChangeBinaryAccessorV6Block
	if len(raw) < 2+stateDomainChangeBinaryAccessorV6BlockTail {
		return block, io.ErrUnexpectedEOF
	}
	n := int(binary.BigEndian.Uint16(raw))
	if n == 0 || len(raw) != 2+n+stateDomainChangeBinaryAccessorV6BlockTail {
		return block, errors.New("snapshots: invalid accessor directory entry length")
	}
	key := raw[2 : 2+n]
	tail := raw[2+n:]
	sum := crc32.Update(crc32.ChecksumIEEE(key), crc32.IEEETable, tail[:24])
	if sum != binary.BigEndian.Uint32(tail[24:]) {
		return block, errors.New("snapshots: accessor directory checksum mismatch")
	}
	block = stateDomainChangeBinaryAccessorV6Block{
		firstKey: key,
		dataOff:  binary.BigEndian.Uint64(tail),
		dataLen:  binary.BigEndian.Uint32(tail[8:]),
		rawLen:   binary.BigEndian.Uint32(tail[12:]),
		checksum: binary.BigEndian.Uint32(tail[16:]),
		keyCount: binary.BigEndian.Uint32(tail[20:]),
	}
	if block.keyCount == 0 || block.keyCount > maxKeys {
		return block, errors.New("snapshots: invalid accessor directory key count")
	}
	return block, nil
}

func readHistoryAccessorDirectoryGroup(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, g historyAccessorSparseGroup) ([]stateDomainChangeBinaryAccessorV6Block, error) {
	if g.length > h.sparseReadLimit() {
		return nil, errors.New("snapshots: accessor directory group exceeds read budget")
	}
	raw := make([]byte, g.length)
	if _, err := r.ReadAt(raw, int64(g.offset)); err != nil {
		return nil, err
	}
	count := min(h.sparseStride(), h.blockCount-g.index)
	maxKeys := h.effectiveBlockKeys()
	blocks := make([]stateDomainChangeBinaryAccessorV6Block, 0, count)
	pos := 0
	for i := uint64(0); i < count; i++ {
		if len(raw)-pos < 2 {
			return nil, io.ErrUnexpectedEOF
		}
		n := 2 + int(binary.BigEndian.Uint16(raw[pos:])) + stateDomainChangeBinaryAccessorV6BlockTail
		if n > len(raw)-pos {
			return nil, io.ErrUnexpectedEOF
		}
		b, e := decodeHistoryAccessorDirectoryEntryWithMaxKeys(raw[pos:pos+n], maxKeys)
		if e != nil {
			return nil, e
		}
		base := (g.index + i) * uint64(maxKeys)
		if base >= h.keyCount || uint64(b.keyCount) != min(uint64(maxKeys), h.keyCount-base) {
			return nil, errors.New("snapshots: inconsistent V13 dictionary group block key count")
		}
		pos += n
		if i == 0 && !bytes.Equal(g.key, b.firstKey) || i > 0 && bytes.Compare(blocks[i-1].firstKey, b.firstKey) >= 0 {
			return nil, errors.New("snapshots: directory group key mismatch/order")
		}
		blocks = append(blocks, b)
	}
	if pos != len(raw) {
		return nil, errors.New("snapshots: directory group trailing bytes")
	}
	return blocks, nil
}

// historyAccessorKeySearch caches decoded sparse/small directory fences across
// a single batched lookup on one open descriptor.
type historyAccessorKeySearch struct {
	r                         io.ReaderAt
	h                         stateDomainChangeBinaryAccessorV6Header
	smallLoaded, sparseLoaded bool
	small                     []stateDomainChangeBinaryAccessorV6Block
	groups                    []historyAccessorSparseGroup
	groupLoaded               bool
	groupIndex                uint64
	group                     []stateDomainChangeBinaryAccessorV6Block
}

func findHistoryAccessorKeyBlock(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, key []byte) (stateDomainChangeBinaryAccessorV6Block, uint64, bool, error) {
	return (&historyAccessorKeySearch{r: r, h: h}).find(key)
}

func (s *historyAccessorKeySearch) find(key []byte) (stateDomainChangeBinaryAccessorV6Block, uint64, bool, error) {
	r, h := s.r, s.h
	var zero stateDomainChangeBinaryAccessorV6Block
	if h.blockCount == 0 {
		return zero, 0, false, nil
	}
	if h.blockCount <= h.sparseStride() && h.blockDirLen <= h.sparseReadLimit() {
		if !s.smallLoaded {
			blocks, err := readSmallHistoryAccessorDirectory(r, h)
			if err != nil {
				return zero, 0, false, err
			}
			s.small, s.smallLoaded = blocks, true
		}
		blocks := s.small
		at := sort.Search(len(blocks), func(i int) bool { return bytes.Compare(blocks[i].firstKey, key) > 0 }) - 1
		if at < 0 {
			return zero, 0, false, nil
		}
		return blocks[at], uint64(at), true, nil
	}
	if !s.sparseLoaded {
		groups, err := readHistoryAccessorSparseDirectory(r, h)
		if err != nil {
			return zero, 0, false, err
		}
		s.groups, s.sparseLoaded = groups, true
	}
	groups := s.groups
	if len(groups) > 0 {
		at := sort.Search(len(groups), func(i int) bool { return bytes.Compare(groups[i].key, key) > 0 }) - 1
		if at < 0 {
			return zero, 0, false, nil
		}
		g := groups[at]
		if g.length <= h.sparseReadLimit() {
			if !s.groupLoaded || s.groupIndex != g.index {
				blocks, e := readHistoryAccessorDirectoryGroup(r, h, g)
				if e != nil {
					return zero, 0, false, e
				}
				s.group, s.groupIndex, s.groupLoaded = blocks, g.index, true
			}
			blocks := s.group
			at := sort.Search(len(blocks), func(i int) bool { return bytes.Compare(blocks[i].firstKey, key) > 0 }) - 1
			if at < 0 {
				return zero, 0, false, errors.New("snapshots: sparse directory does not cover key")
			}
			return blocks[at], g.index + uint64(at), true, nil
		}
	}
	low, high := uint64(0), h.blockCount
	for low < high {
		mid := low + (high-low)/2
		b, e := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r, h, mid)
		if e != nil {
			return zero, 0, false, e
		}
		if bytes.Compare(b.firstKey, key) <= 0 {
			low = mid + 1
		} else {
			high = mid
		}
	}
	if low == 0 {
		return zero, 0, false, nil
	}
	b, e := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(r, h, low-1)
	return b, low - 1, e == nil, e
}

func verifyHistoryAccessorSparseDirectory(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, blocks []stateDomainChangeBinaryAccessorV6Block) error {
	groups, err := readHistoryAccessorSparseDirectory(r, h)
	if err != nil {
		return err
	}
	stride := h.sparseStride()
	off := h.headerSize + h.blockCount*8
	for i, b := range blocks {
		if len(groups) > 0 && uint64(i)%stride == 0 {
			g := groups[uint64(i)/stride]
			if g.offset != off || !bytes.Equal(g.key, b.firstKey) {
				return errors.New("snapshots: sparse directory differs from authoritative keys")
			}
		}
		off += 2 + uint64(len(b.firstKey)) + stateDomainChangeBinaryAccessorV6BlockTail
	}
	return nil
}

func readSmallHistoryAccessorDirectory(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header) ([]stateDomainChangeBinaryAccessorV6Block, error) {
	size := h.blockDirLen - h.sparseLen
	if size > h.sparseReadLimit() || size < h.blockCount*8 {
		return nil, errors.New("snapshots: invalid small directory bounds")
	}
	raw := make([]byte, size)
	if _, err := r.ReadAt(raw, int64(h.headerSize)); err != nil {
		return nil, err
	}
	maxKeys := h.effectiveBlockKeys()
	blocks := make([]stateDomainChangeBinaryAccessorV6Block, 0, h.blockCount)
	next := h.blockCount * 8
	for i := uint64(0); i < h.blockCount; i++ {
		off := binary.BigEndian.Uint64(raw[i*8:])
		end := h.headerSize + size
		if i+1 < h.blockCount {
			end = binary.BigEndian.Uint64(raw[(i+1)*8:])
		}
		if off < h.headerSize || off-h.headerSize != next || end <= off || end > h.headerSize+size {
			return nil, errors.New("snapshots: invalid small directory offsets")
		}
		b, err := decodeHistoryAccessorDirectoryEntryWithMaxKeys(raw[off-h.headerSize:end-h.headerSize], maxKeys)
		if err != nil {
			return nil, err
		}
		base := i * uint64(maxKeys)
		if base >= h.keyCount || uint64(b.keyCount) != min(uint64(maxKeys), h.keyCount-base) {
			return nil, errors.New("snapshots: inconsistent V13 small dictionary block key count")
		}
		if i > 0 && bytes.Compare(blocks[i-1].firstKey, b.firstKey) >= 0 {
			return nil, errors.New("snapshots: small directory is not sorted")
		}
		blocks = append(blocks, b)
		next = end - h.headerSize
	}
	if next != size {
		return nil, errors.New("snapshots: small directory trailing bytes")
	}
	return blocks, nil
}

// loadHistoryETLContext preserves cancellation causes during cooperative ETL stops.
func loadHistoryETLContext(ctx context.Context, collector *etl.Collector, writer ethdb.KeyValueWriter) (etl.Stats, error) {
	stats, err := collector.LoadInterruptible(writer, func() bool { return contextError(ctx) != nil })
	if errors.Is(err, etl.ErrLoadInterrupted) {
		if ctxErr := contextError(ctx); ctxErr != nil {
			err = ctxErr
		}
	}
	return stats, err
}

func probeHistorySegmentMagic(dir string, ref SegmentRef) ([8]byte, bool, error) {
	var magic [8]byte
	if ref.Path == "" {
		return magic, false, nil
	}
	f, err := os.Open(filepath.Join(dir, ref.Path))
	if err != nil {
		return magic, false, err
	}
	_, readErr := io.ReadFull(f, magic[:])
	closeErr := f.Close()
	if readErr != nil {
		if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
			return magic, false, nil
		}
		return magic, false, readErr
	}
	if closeErr != nil {
		return magic, false, closeErr
	}
	return magic, true, nil
}

// mixHistoryV7RecordHash computes an independent 128-bit SplitMix64 digest over
// one canonical history tuple (keyID, txNum, txSubSeq, prevExists, prev).
func mixHistoryV7RecordHash(keyID uint32, txNum uint64, txSubSeq uint32, prevExists bool, prev []byte) (uint64, uint64) {
	var flag uint64
	if prevExists {
		flag = 1
	}
	a := txNum ^ (uint64(keyID) * 0x9e3779b97f4a7c15) ^ (uint64(txSubSeq) * 0xbf58476d1ce4e5b9) ^ (flag << 63) ^ uint64(len(prev))
	b := (uint64(keyID) + 0x9e3779b97f4a7c15) ^ (txNum * 0x94d049bb133111eb) ^ (uint64(txSubSeq) * 0x517cc1b727220a95) ^ (flag * 0xd6e8feb86659fd93) ^ (uint64(len(prev)) << 17)

	i := 0
	for ; i+8 <= len(prev); i += 8 {
		w := binary.LittleEndian.Uint64(prev[i : i+8])
		a = (a ^ w) * 0xbf58476d1ce4e5b9
		a ^= a >> 27
		b = (b ^ (w + 0x9e3779b97f4a7c15)) * 0x94d049bb133111eb
		b ^= b >> 31
	}
	if i < len(prev) {
		var tail uint64
		for shift := uint(0); i < len(prev); i, shift = i+1, shift+8 {
			tail |= uint64(prev[i]) << shift
		}
		a = (a ^ tail) * 0xbf58476d1ce4e5b9
		b = (b ^ (tail + 0x517cc1b727220a95)) * 0x94d049bb133111eb
	}

	a = (a ^ (a >> 30)) * 0xbf58476d1ce4e5b9
	a = (a ^ (a >> 27)) * 0x94d049bb133111eb
	a ^= a >> 31

	b = (b ^ (b >> 30)) * 0x94d049bb133111eb
	b = (b ^ (b >> 27)) * 0xbf58476d1ce4e5b9
	b ^= b >> 31
	return a, b
}

// historyPairIdentity validates a self-indexed V7+V13 state-domain-change pair
// (history .seg + self-indexed accessor .kv). Standalone legacy .idx trios are
// rejected fail-closed in v1.0.
func historyPairIdentity(refs []SegmentRef) (history, index, accessor SegmentRef, cfg DomainCfg, err error) {
	var ok bool
	cfg, ok = DefaultDomainRegistry().Dataset(SegmentDatasetStateDomainChange)
	if !ok {
		return history, index, accessor, cfg, errors.New("snapshots: state-domain-change dataset unavailable")
	}
	if len(refs) != 2 {
		if len(refs) == 3 {
			return history, index, accessor, cfg, unsupportedLegacyHistorySegmentError("standalone .idx trio")
		}
		return history, index, accessor, cfg, errors.New("snapshots: expected a self-indexed V7+V13 history pair")
	}
	var seenHistory, seenAccessor bool
	for _, ref := range refs {
		if ref.NormalizedDataset() != SegmentDatasetStateDomainChange {
			return history, index, accessor, cfg, errors.New("snapshots: unexpected dataset in history pair")
		}
		switch ref.Kind {
		case SegmentHistory:
			if seenHistory {
				return history, index, accessor, cfg, errors.New("snapshots: duplicate history ref in pair")
			}
			history, seenHistory = ref, true
		case SegmentAccessor:
			if seenAccessor {
				return history, index, accessor, cfg, errors.New("snapshots: duplicate accessor ref in pair")
			}
			accessor, seenAccessor = ref, true
		case SegmentInverted:
			return history, index, accessor, cfg, unsupportedLegacyHistorySegmentError("standalone .idx companion")
		default:
			return history, index, accessor, cfg, fmt.Errorf("snapshots: unexpected ref kind %q in history pair", ref.Kind)
		}
	}
	if !seenHistory || !seenAccessor || !accessor.SelfIndexed {
		return history, index, accessor, cfg, errors.New("snapshots: incomplete self-indexed V7+V13 history pair")
	}
	if history.FromTxNum != accessor.FromTxNum || history.ToTxNum != accessor.ToTxNum || history.ToTxNum < history.FromTxNum {
		return history, index, accessor, cfg, errors.New("snapshots: mismatched tx range in history pair")
	}
	if !isStateDomainChangeBinarySegmentPath(history.Path) || accessor.Path != cfg.HistoryAccessorPathFor(history.Path) {
		return history, index, accessor, cfg, errors.New("snapshots: mismatched companion path in history pair")
	}
	return history, SegmentRef{}, accessor, cfg, nil
}

// verifyStateDomainChangeBinaryV6DictionaryPair verifies that a V7 history
// segment and its V13 accessor share identical record count, key count, and
// dictionary digest.
func verifyStateDomainChangeBinaryV6DictionaryPair(segment, accessor io.ReaderAt, accessorSize uint64) error {
	kc := unwrapHistoryKeyClusteredSegmentReader(segment)
	if kc == nil {
		return unsupportedLegacyHistorySegmentError("pre-V7 segment reader")
	}
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(accessor, accessorSize)
	if err != nil {
		return err
	}
	if kc.header.count != h.recordCount || kc.keyCount != h.keyCount || kc.dictDigest != h.dictionaryDigest {
		return errors.New("snapshots: V7/V13 dictionary commitment mismatch")
	}
	return nil
}
