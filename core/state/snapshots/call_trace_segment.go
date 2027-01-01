package snapshots

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/rawdb/etl"
)

const (
	callTraceSegVersion        = uint32(1)
	callTraceSegHeader         = 192
	callTraceSegETLBufferLimit = 64 << 20
	callTraceSegETLKeyBytes    = common.AccountIDLength + 8 + 1 // addr(20) || relTxNum(8) || role(1)

	callTraceKeyBlockKeys   = 256
	callTraceKeyDirEntry    = 48 // firstKey(20)+dataOff(8)+dataLen(4)+rawLen(4)+keyCount(4)+crc32c(4)+aggRole(1)+pad(3)
	callTracePackedFrameMax = 16 << 10
	callTracePackedDirEntry = 16 // dataOff(8)+dataLen(4)+crc32c(4)
	callTraceBigChunkRows   = 4096
	callTraceBigDirEntry    = 48 // firstRelTx(8)+lastRelTx(8)+dataOff(8)+dataLen(4)+rawLen(4)+count(4)+cumCount(4)+aggRole(1)+pad(3)+crc32c(4)
	callTraceStoredRawBit   = uint32(1 << 31)

	callTraceTagInline = uint8(0)
	callTraceTagPacked = uint8(1)
	callTraceTagBig    = uint8(2)

	callTraceMaxFileSize = uint64(16 << 30)
)

var (
	callTraceSegMagic = [8]byte{'g', 't', 'c', 't', 'i', 'x', '1', '\n'}
	castagnoliTable   = crc32.MakeTable(crc32.Castagnoli)
)

type callTraceSegHeaderData struct {
	fromBlock              uint64
	toBlock                uint64
	fromTxNum              uint64
	toTxNum                uint64
	precompilePresenceMask uint64
	keyCount               uint64
	postingCount           uint64
	blockTxTableOff        uint64
	blockTxTableLen        uint64
	keyBlockDirOff         uint64
	keyBlockDirLen         uint64
	keyDataOff             uint64
	keyDataLen             uint64
	packedFrameDirOff      uint64
	packedFrameDirLen      uint64
	packedDataOff          uint64
	packedDataLen          uint64
	bigChunkDirOff         uint64
	bigChunkDirLen         uint64
	bigChunkDataOff        uint64
	bigChunkDataLen        uint64
}

type callTraceKeyDir struct {
	firstKey [common.AccountIDLength]byte
	dataOff  uint64
	dataLen  uint32 // MSB = callTraceStoredRawBit
	rawLen   uint32
	keyCount uint32
	crc32c   uint32
	aggRole  rawdb.CallTraceRole
}

type callTracePackedFrame struct {
	dataOff uint64
	dataLen uint32 // MSB = callTraceStoredRawBit
	crc32c  uint32
}

type callTraceBigChunk struct {
	firstRelTx uint64
	lastRelTx  uint64
	dataOff    uint64
	dataLen    uint32 // MSB = callTraceStoredRawBit
	rawLen     uint32
	count      uint32
	cumCount   uint32
	aggRole    rawdb.CallTraceRole
	crc32c     uint32
}

type callTracePosting struct {
	relTxNum uint64
	role     rawdb.CallTraceRole
}

type callTraceKeyEntry struct {
	addr          common.AccountID
	tag           uint8
	count         uint64
	aggRole       rawdb.CallTraceRole
	inlineRelTx   uint64
	inlineRole    rawdb.CallTraceRole
	packedRawOff  uint64
	packedRawLen  uint64
	firstChunkIdx uint64
	chunkCount    uint64
}

type callTraceBlockTxEntry struct {
	beginTxNum uint64
	txCount    uint32
}

// CallTraceSegment is an immutable, pread-only reader over a cold .cti file.
// It uses zero mmap and keeps only lightweight header/directory metadata in RAM.
// blockTxTable is validated fail-closed on open and decoded lazily on first query.
type CallTraceSegment struct {
	file         *os.File
	size         uint64
	ref          SegmentRef
	header       callTraceSegHeaderData
	blockTxMu    sync.Mutex
	closed       atomic.Bool
	blockTxTable atomic.Pointer[[]callTraceBlockTxEntry]
	keyDirs      []callTraceKeyDir
	packedFrames []callTracePackedFrame
	bigChunks    []callTraceBigChunk
}

// CallTraceSegmentRelPath builds the canonical relative path inside state-snapshots/.
func CallTraceSegmentRelPath(fromBlock, toBlock uint64, checksumHex string) string {
	short := checksumHex
	if len(short) > 16 {
		short = short[:16]
	}
	return filepath.ToSlash(filepath.Join("traces", fmt.Sprintf("call-trace-%010d-%010d-%s.cti", fromBlock, toBlock, short)))
}

func compressCallTracePayload(raw []byte) ([]byte, uint32, error) {
	stored, _, storedLen, err := compressCallTracePayloadInto(make([]byte, 0, len(raw)/2), raw)
	return stored, storedLen, err
}

// dst must be disjoint from raw. Keep the encoder's scratch even on raw
// fallback, when stored aliases raw and must never be reused as scratch.
func compressCallTracePayloadInto(dst, raw []byte) (stored, nextScratch []byte, storedLen uint32, err error) {
	if len(raw) == 0 {
		return nil, dst[:0], callTraceStoredRawBit, nil
	}
	enc, _, err := cbBetterCodec()
	if err != nil {
		return nil, dst[:0], 0, err
	}
	comp := enc.EncodeAll(raw, dst[:0])
	if len(comp) < len(raw) && uint64(len(comp)) < uint64(callTraceStoredRawBit) {
		return comp, comp[:0], uint32(len(comp)), nil
	}
	if uint64(len(raw)) >= uint64(callTraceStoredRawBit) {
		return nil, comp[:0], 0, errors.New("snapshots: call-trace payload exceeds uint31 limit")
	}
	return raw, comp[:0], uint32(len(raw)) | callTraceStoredRawBit, nil
}

func decompressCallTracePayload(stored []byte, storedLen uint32, maxRawLen int, wantCRC uint32) ([]byte, error) {
	return decompressCallTracePayloadInto(stored, storedLen, maxRawLen, wantCRC, nil, false)
}

func decompressCallTracePayloadInto(stored []byte, storedLen uint32, maxRawLen int, wantCRC uint32, dstBuf *[]byte, copyRaw bool) ([]byte, error) {
	if maxRawLen < 0 {
		return nil, errors.New("snapshots: negative call-trace max raw length")
	}
	var raw []byte
	if storedLen&callTraceStoredRawBit != 0 {
		if len(stored) > maxRawLen {
			return nil, fmt.Errorf("snapshots: call-trace raw payload length %d exceeds max %d", len(stored), maxRawLen)
		}
		if copyRaw {
			if dstBuf != nil {
				if cap(*dstBuf) < len(stored) {
					*dstBuf = make([]byte, len(stored))
				}
				raw = (*dstBuf)[:len(stored)]
				copy(raw, stored)
			} else {
				raw = append([]byte(nil), stored...)
			}
		} else {
			raw = stored
		}
	} else {
		_, dec, err := cbBetterCodec()
		if err != nil {
			return nil, err
		}
		var out []byte
		if maxRawLen > 0 {
			if dstBuf != nil {
				if cap(*dstBuf) < maxRawLen {
					*dstBuf = make([]byte, 0, maxRawLen)
				}
				// Enforce exact maxRawLen cap while keeping *dstBuf's full owning capacity.
				out = (*dstBuf)[:0:maxRawLen]
			} else {
				out = make([]byte, 0, maxRawLen)
			}
		}
		var errDec error
		raw, errDec = dec.DecodeAll(stored, out)
		if errDec != nil {
			return nil, fmt.Errorf("snapshots: decompress call-trace payload: %w", errDec)
		}
	}
	if crc32.Checksum(raw, castagnoliTable) != wantCRC {
		return nil, errors.New("snapshots: call-trace payload CRC32C mismatch")
	}
	return raw, nil
}

func finalizeEncodedBlockTxTable(raw []byte) ([]byte, error) {
	if uint64(len(raw)) > math.MaxUint32 {
		return nil, errors.New("snapshots: call-trace blockTxTable exceeds uint32 raw limit")
	}
	stored, storedLen, err := compressCallTracePayload(raw)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 12+len(stored))
	binary.BigEndian.PutUint32(out[0:4], storedLen)
	binary.BigEndian.PutUint32(out[4:8], uint32(len(raw)))
	binary.BigEndian.PutUint32(out[8:12], crc32.Checksum(raw, castagnoliTable))
	copy(out[12:], stored)
	return out, nil
}

func encodeBlockTxTable(fromTxNum uint64, blocks []callTraceBlockTxEntry) ([]byte, error) {
	raw := make([]byte, 0, 16+len(blocks)*3)
	raw = binary.AppendUvarint(raw, uint64(len(blocks)))
	prevBegin := fromTxNum
	for i, b := range blocks {
		if b.beginTxNum < prevBegin {
			return nil, fmt.Errorf("snapshots: call-trace blockTxTable non-monotonic beginTxNum at block offset %d", i)
		}
		raw = binary.AppendUvarint(raw, b.beginTxNum-prevBegin)
		raw = binary.AppendUvarint(raw, uint64(b.txCount))
		prevBegin = b.beginTxNum
	}
	return finalizeEncodedBlockTxTable(raw)
}

func encodeBlockTxTableFromSegments(mergedFromTx, totalBlocks uint64, segs []*CallTraceSegment) ([]byte, error) {
	capHint := 16
	if totalBlocks <= uint64((math.MaxInt-16)/3) {
		capHint += int(totalBlocks) * 3
	}
	raw := make([]byte, 0, capHint)
	raw = binary.AppendUvarint(raw, totalBlocks)
	mergedPrevBegin := mergedFromTx
	var written uint64
	for _, seg := range segs {
		expectedBlocks := seg.header.toBlock - seg.header.fromBlock + 1
		segRaw, err := seg.readBlockTxTableRaw()
		if err != nil {
			return nil, err
		}
		count, n := binary.Uvarint(segRaw)
		if n <= 0 || count != expectedBlocks {
			return nil, fmt.Errorf("snapshots: call-trace blockTxTable count %d != expected %d", count, expectedBlocks)
		}
		pos := n
		segPrevBegin := seg.header.fromTxNum
		for i := uint64(0); i < count; i++ {
			delta, dn := binary.Uvarint(segRaw[pos:])
			if dn <= 0 {
				return nil, errors.New("snapshots: truncated call-trace blockTxTable begin delta")
			}
			pos += dn
			txCount, tn := binary.Uvarint(segRaw[pos:])
			if tn <= 0 || txCount > math.MaxUint32 {
				return nil, errors.New("snapshots: invalid call-trace blockTxTable txCount")
			}
			pos += tn
			if math.MaxUint64-segPrevBegin < delta {
				return nil, errors.New("snapshots: call-trace blockTxTable beginTxNum overflow")
			}
			segPrevBegin += delta
			if segPrevBegin < mergedPrevBegin {
				return nil, fmt.Errorf("snapshots: call-trace blockTxTable non-monotonic beginTxNum at block offset %d", written)
			}
			raw = binary.AppendUvarint(raw, segPrevBegin-mergedPrevBegin)
			raw = binary.AppendUvarint(raw, txCount)
			mergedPrevBegin = segPrevBegin
			written++
		}
		if pos != len(segRaw) {
			return nil, errors.New("snapshots: trailing bytes in call-trace blockTxTable")
		}
	}
	if written != totalBlocks {
		return nil, fmt.Errorf("snapshots: call-trace blockTxTable merged count %d != expected %d", written, totalBlocks)
	}
	return finalizeEncodedBlockTxTable(raw)
}

func decodeBlockTxTableRaw(data []byte) ([]byte, error) {
	if len(data) < 12 {
		return nil, errors.New("snapshots: truncated call-trace blockTxTable")
	}
	storedLen := binary.BigEndian.Uint32(data[0:4])
	rawLen := binary.BigEndian.Uint32(data[4:8])
	wantCRC := binary.BigEndian.Uint32(data[8:12])
	physLen := int(storedLen &^ callTraceStoredRawBit)
	if len(data)-12 != physLen {
		return nil, fmt.Errorf("snapshots: call-trace blockTxTable length mismatch %d != %d", len(data)-12, physLen)
	}
	raw, err := decompressCallTracePayload(data[12:], storedLen, int(rawLen), wantCRC)
	if err != nil {
		return nil, err
	}
	if uint64(len(raw)) != uint64(rawLen) {
		return nil, fmt.Errorf("snapshots: call-trace blockTxTable raw length mismatch %d != %d", len(raw), rawLen)
	}
	return raw, nil
}

func validateBlockTxTable(fromTxNum uint64, expectedBlocks uint64, data []byte) error {
	raw, err := decodeBlockTxTableRaw(data)
	if err != nil {
		return err
	}
	count, n := binary.Uvarint(raw)
	if n <= 0 || count != expectedBlocks {
		return fmt.Errorf("snapshots: call-trace blockTxTable count %d != expected %d", count, expectedBlocks)
	}
	if count > math.MaxInt {
		return errors.New("snapshots: call-trace blockTxTable count overflows int")
	}
	pos := n
	prevBegin := fromTxNum
	for i := uint64(0); i < count; i++ {
		delta, dn := binary.Uvarint(raw[pos:])
		if dn <= 0 {
			return errors.New("snapshots: truncated call-trace blockTxTable begin delta")
		}
		pos += dn
		txCount, tn := binary.Uvarint(raw[pos:])
		if tn <= 0 || txCount > math.MaxUint32 {
			return errors.New("snapshots: invalid call-trace blockTxTable txCount")
		}
		pos += tn
		if math.MaxUint64-prevBegin < delta {
			return errors.New("snapshots: call-trace blockTxTable beginTxNum overflow")
		}
		prevBegin += delta
	}
	if pos != len(raw) {
		return errors.New("snapshots: trailing bytes in call-trace blockTxTable")
	}
	return nil
}

func decodeBlockTxTable(fromTxNum uint64, expectedBlocks uint64, data []byte) ([]callTraceBlockTxEntry, error) {
	raw, err := decodeBlockTxTableRaw(data)
	if err != nil {
		return nil, err
	}
	count, n := binary.Uvarint(raw)
	if n <= 0 || count != expectedBlocks {
		return nil, fmt.Errorf("snapshots: call-trace blockTxTable count %d != expected %d", count, expectedBlocks)
	}
	if count > math.MaxInt {
		return nil, errors.New("snapshots: call-trace blockTxTable count overflows int")
	}
	pos := n
	out := make([]callTraceBlockTxEntry, int(count))
	prevBegin := fromTxNum
	for i := uint64(0); i < count; i++ {
		delta, dn := binary.Uvarint(raw[pos:])
		if dn <= 0 {
			return nil, errors.New("snapshots: truncated call-trace blockTxTable begin delta")
		}
		pos += dn
		txCount, tn := binary.Uvarint(raw[pos:])
		if tn <= 0 || txCount > math.MaxUint32 {
			return nil, errors.New("snapshots: invalid call-trace blockTxTable txCount")
		}
		pos += tn
		if math.MaxUint64-prevBegin < delta {
			return nil, errors.New("snapshots: call-trace blockTxTable beginTxNum overflow")
		}
		prevBegin += delta
		out[i] = callTraceBlockTxEntry{beginTxNum: prevBegin, txCount: uint32(txCount)}
	}
	if pos != len(raw) {
		return nil, errors.New("snapshots: trailing bytes in call-trace blockTxTable")
	}
	return out, nil
}

func encodePostingRun(postings []callTracePosting) ([]byte, rawdb.CallTraceRole, error) {
	return appendEncodedPostingRun(nil, postings)
}

func appendEncodedPostingRun(dst []byte, postings []callTracePosting) ([]byte, rawdb.CallTraceRole, error) {
	if len(postings) == 0 {
		return nil, 0, errors.New("snapshots: empty call-trace posting run")
	}
	// Count one varint byte and one role per posting up front. Only the
	// first transaction can be zero. Each additional 7 bits costs a byte.
	prev := postings[0].relTxNum
	agg := postings[0].role
	size := 2*len(postings) + (bits.Len64(prev|1)-1)/7
	for _, p := range postings[1:] {
		if p.relTxNum <= prev {
			return nil, 0, errors.New("snapshots: call-trace postings not strictly ascending")
		}
		if delta := p.relTxNum - prev; delta >= 128 {
			size += (bits.Len64(delta) - 1) / 7
		}
		prev = p.relTxNum
		agg |= p.role
	}
	pos := len(dst)
	dst = slices.Grow(dst, size)[:pos+size]
	roles := dst[len(dst)-len(postings):]
	prev = 0
	for i, p := range postings {
		pos += binary.PutUvarint(dst[pos:], p.relTxNum-prev)
		roles[i] = byte(p.role)
		prev = p.relTxNum
	}
	return dst, agg, nil
}

func decodePostingRun(raw []byte, count int) ([]callTracePosting, error) {
	return appendDecodedPostingRun(nil, raw, count, 0)
}

func appendDecodedPostingRun(dst []callTracePosting, raw []byte, count int, shift uint64) ([]callTracePosting, error) {
	if count <= 0 || len(raw) < count {
		return nil, errors.New("snapshots: invalid call-trace posting run")
	}
	start := len(dst)
	dst = slices.Grow(dst, count)
	dst = dst[:start+count]
	pos := 0
	var prev uint64
	for i := 0; i < count; i++ {
		delta, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return nil, errors.New("snapshots: truncated call-trace posting relTxNum")
		}
		pos += n
		if i == 0 {
			prev = delta
		} else {
			if delta == 0 {
				return nil, errors.New("snapshots: duplicate call-trace posting relTxNum")
			}
			if math.MaxUint64-prev < delta {
				return nil, errors.New("snapshots: call-trace posting relTxNum overflow")
			}
			prev += delta
		}
		if math.MaxUint64-prev < shift {
			return nil, errors.New("snapshots: call-trace shifted relTxNum overflow")
		}
		dst[start+i].relTxNum = prev + shift
	}
	if len(raw)-pos != count {
		return nil, fmt.Errorf("snapshots: call-trace posting role bytes %d != count %d", len(raw)-pos, count)
	}
	for i := 0; i < count; i++ {
		dst[start+i].role = rawdb.CallTraceRole(raw[pos+i])
	}
	return dst, nil
}

type callTracePackedWriter struct {
	file    *os.File
	buf     []byte
	compBuf []byte // scratch for a single 16 KiB frame
	frames  []callTracePackedFrame
	rawLen  uint64
	dataOff uint64
}

func (w *callTracePackedWriter) write(p []byte) error {
	for len(p) > 0 {
		space := callTracePackedFrameMax - len(w.buf)
		take := min(space, len(p))
		w.buf = append(w.buf, p[:take]...)
		p = p[take:]
		w.rawLen += uint64(take)
		if len(w.buf) == callTracePackedFrameMax {
			if err := w.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *callTracePackedWriter) flush() error {
	if len(w.buf) == 0 {
		return nil
	}
	stored, scratch, storedLen, err := compressCallTracePayloadInto(w.compBuf, w.buf)
	if err != nil {
		return err
	}
	w.compBuf = scratch
	if _, err := w.file.Write(stored); err != nil {
		return err
	}
	w.frames = append(w.frames, callTracePackedFrame{
		dataOff: w.dataOff,
		dataLen: storedLen,
		crc32c:  crc32.Checksum(w.buf, castagnoliTable),
	})
	w.dataOff += uint64(storedLen &^ callTraceStoredRawBit)
	w.buf = w.buf[:0]
	return nil
}

// CallTraceSortedKeyPostings is one sorted address's complete posting list fed
// into BuildCallTraceSegmentStream.
type CallTraceSortedKeyPostings struct {
	Addr     common.AccountID
	Postings []callTracePosting
}

// BuildCallTraceSegmentFromRecords writes an immutable cold .cti segment for
// [fromBlock, toBlock] from per-block CallTraceBlockRecord entries and their
// corresponding beginTxNums.
func BuildCallTraceSegmentFromRecords(
	dir string,
	fromBlock, toBlock uint64,
	sourceBlockHash common.Hash,
	records []*rawdb.CallTraceBlockRecord,
	beginTxNums []uint64,
) (SegmentRef, error) {
	if toBlock < fromBlock {
		return SegmentRef{}, errors.New("snapshots: inverted call-trace segment block range")
	}
	blockCount := toBlock - fromBlock + 1
	if uint64(len(beginTxNums)) != blockCount {
		return SegmentRef{}, fmt.Errorf("snapshots: beginTxNums length %d != blockCount %d", len(beginTxNums), blockCount)
	}
	blockTable := make([]callTraceBlockTxEntry, int(blockCount))
	var precompileMask uint64
	fromTxNum := beginTxNums[0]
	toTxNum := fromTxNum

	byAddr := make(map[common.AccountID][]callTracePosting)
	for i := uint64(0); i < blockCount; i++ {
		var rec *rawdb.CallTraceBlockRecord
		if i < uint64(len(records)) {
			rec = records[i]
		}
		var txCount uint32
		if rec != nil {
			txCount = rec.TxCount
			precompileMask |= rec.PrecompilePresenceMask
		}
		bTx := beginTxNums[i]
		blockTable[i] = callTraceBlockTxEntry{beginTxNum: bTx, txCount: txCount}
		endTx := bTx
		if txCount > 0 {
			endTx = bTx + uint64(txCount) - 1
		}
		if endTx > toTxNum {
			toTxNum = endTx
		}
		if rec == nil || len(rec.Entries) == 0 {
			continue
		}
		for _, e := range rec.Entries {
			absTx := bTx + uint64(e.TxIndex)
			if absTx < fromTxNum {
				return SegmentRef{}, fmt.Errorf("snapshots: txNum %d < segment fromTxNum %d", absTx, fromTxNum)
			}
			rel := absTx - fromTxNum
			if absTx > toTxNum {
				toTxNum = absTx
			}
			list := byAddr[e.Addr]
			if n := len(list); n > 0 && list[n-1].relTxNum == rel {
				list[n-1].role |= e.Role
			} else {
				byAddr[e.Addr] = append(list, callTracePosting{relTxNum: rel, role: e.Role})
			}
		}
	}

	keys := make([]common.AccountID, 0, len(byAddr))
	for addr := range byAddr {
		keys = append(keys, addr)
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i][:], keys[j][:]) < 0
	})

	idx := 0
	return buildCallTraceSegmentStream(dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceBlockHash, 1, blockTable, nil, func() (common.AccountID, []callTracePosting, bool, error) {
		if idx >= len(keys) {
			return common.AccountID{}, nil, false, nil
		}
		k := keys[idx]
		idx++
		return k, byAddr[k], true, nil
	})
}

// BuildCallTraceSegmentFromRawDB builds one immutable cold .cti segment for
// [fromBlock, toBlock] by streaming hot call-trace-block-v1 rows block-by-block
// through a bounded-memory disk-backed ETL collector (~64 MiB buffer cap), so
// even dense 65,536-block mainnet epochs stay comfortably within RAM budget.
func BuildCallTraceSegmentFromRawDB(
	ctx context.Context,
	db ethdb.KeyValueReader,
	dir string,
	fromBlock, toBlock uint64,
	txBeginFn func(blockNum uint64) (uint64, error),
	blockHashFn func(blockNum uint64) (common.Hash, error),
) (SegmentRef, error) {
	if db == nil {
		return SegmentRef{}, errors.New("snapshots: nil db for BuildCallTraceSegmentFromRawDB")
	}
	if toBlock < fromBlock {
		return SegmentRef{}, errors.New("snapshots: inverted call-trace block range")
	}
	if txBeginFn == nil || blockHashFn == nil {
		return SegmentRef{}, errors.New("snapshots: nil txBeginFn or blockHashFn")
	}
	sourceHash, err := blockHashFn(toBlock)
	if err != nil {
		return SegmentRef{}, fmt.Errorf("snapshots: resolve terminal block hash %d: %w", toBlock, err)
	}

	collector, err := etl.NewCollector(etl.Options{
		TempDir:     filepath.Join(dir, "etl"),
		BufferLimit: callTraceSegETLBufferLimit,
	})
	if err != nil {
		return SegmentRef{}, err
	}
	defer collector.Close()

	blockCount := toBlock - fromBlock + 1
	blockTable := make([]callTraceBlockTxEntry, int(blockCount))
	var (
		precompileMask uint64
		fromTxNum      uint64
		toTxNum        uint64
	)
	for i := uint64(0); i < blockCount; i++ {
		if ctx != nil && i&255 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return SegmentRef{}, err
			}
		}
		blk := fromBlock + i
		beginTx, err := txBeginFn(blk)
		if err != nil {
			return SegmentRef{}, fmt.Errorf("snapshots: resolve beginTxNum for block %d: %w", blk, err)
		}
		if i == 0 {
			fromTxNum = beginTx
			toTxNum = beginTx
		}
		rec, ok, err := rawdb.ReadCallTraceBlock(db, blk)
		if err != nil {
			return SegmentRef{}, fmt.Errorf("snapshots: read call-trace block %d: %w", blk, err)
		}
		if !ok || rec == nil {
			return SegmentRef{}, fmt.Errorf("snapshots: missing hot call-trace block %d in [%d,%d]", blk, fromBlock, toBlock)
		}
		txCount := rec.TxCount
		precompileMask |= rec.PrecompilePresenceMask
		blockTable[i] = callTraceBlockTxEntry{beginTxNum: beginTx, txCount: txCount}
		endTx := beginTx
		if txCount > 0 {
			endTx = beginTx + uint64(txCount) - 1
		}
		if endTx > toTxNum {
			toTxNum = endTx
		}
		if len(rec.Entries) == 0 {
			continue
		}
		for _, e := range rec.Entries {
			absTx := beginTx + uint64(e.TxIndex)
			if absTx < fromTxNum {
				return SegmentRef{}, fmt.Errorf("snapshots: txNum %d < segment fromTxNum %d", absTx, fromTxNum)
			}
			rel := absTx - fromTxNum
			if absTx > toTxNum {
				toTxNum = absTx
			}
			addr := e.Addr
			role := e.Role
			if err := collector.PutEncoded(callTraceSegETLKeyBytes, 0, func(k, _ []byte) {
				copy(k[0:common.AccountIDLength], addr[:])
				binary.BigEndian.PutUint64(k[common.AccountIDLength:common.AccountIDLength+8], rel)
				k[common.AccountIDLength+8] = byte(role)
			}); err != nil {
				return SegmentRef{}, err
			}
		}
	}

	builder, err := newCallTraceSegmentBuilder(dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceHash, 1, blockTable)
	if err != nil {
		return SegmentRef{}, err
	}
	defer builder.close()

	var (
		hasCur      bool
		curAddr     common.AccountID
		curPostings []callTracePosting
		emittedKeys uint64
	)
	if _, err := collector.Iterate(func(k, _ []byte) error {
		if len(k) != callTraceSegETLKeyBytes {
			return fmt.Errorf("snapshots: corrupt call-trace ETL record length %d", len(k))
		}
		var addr common.AccountID
		copy(addr[:], k[0:common.AccountIDLength])
		rel := binary.BigEndian.Uint64(k[common.AccountIDLength : common.AccountIDLength+8])
		role := rawdb.CallTraceRole(k[common.AccountIDLength+8])

		if hasCur && addr != curAddr {
			if ctx != nil {
				if emittedKeys&255 == 0 {
					if err := yieldForForegroundContext(ctx); err != nil {
						return err
					}
				} else if err := ctx.Err(); err != nil {
					return err
				}
			}
			emittedKeys++
			if err := builder.writeKey(curAddr, curPostings); err != nil {
				return err
			}
			curPostings = curPostings[:0]
		}
		curAddr = addr
		hasCur = true
		if n := len(curPostings); n > 0 && curPostings[n-1].relTxNum == rel {
			curPostings[n-1].role |= role
		} else {
			curPostings = append(curPostings, callTracePosting{relTxNum: rel, role: role})
		}
		return nil
	}); err != nil {
		return SegmentRef{}, err
	}
	if hasCur {
		if err := builder.writeKey(curAddr, curPostings); err != nil {
			return SegmentRef{}, err
		}
	}
	return builder.finish(ctx)
}

type callTraceBigChunkJob struct {
	raw        []byte
	firstRelTx uint64
	lastRelTx  uint64
	count      uint32
	cumCount   uint32
	aggRole    rawdb.CallTraceRole
	resCh      chan callTraceBigChunkResult
}

type callTraceBigChunkResult struct {
	stored     []byte
	storedLen  uint32
	rawLen     uint32
	firstRelTx uint64
	lastRelTx  uint64
	count      uint32
	cumCount   uint32
	aggRole    rawdb.CallTraceRole
	crc32c     uint32
	err        error
}

type callTraceBigChunkPipeline struct {
	b         *callTraceSegmentBuilder
	ctx       context.Context
	cancel    context.CancelFunc
	jobs      chan callTraceBigChunkJob
	order     chan chan callTraceBigChunkResult
	workerWG  sync.WaitGroup
	sinkWG    sync.WaitGroup
	closeOnce sync.Once
	errMu     sync.Mutex
	firstErr  error
}

func newCallTraceBigChunkPipeline(b *callTraceSegmentBuilder, ctx context.Context, workers int) *callTraceBigChunkPipeline {
	if ctx == nil {
		ctx = context.Background()
	}
	if workers < 2 {
		workers = 2
	}
	if workers > maxIdleHistoryCompressionWorkers {
		workers = maxIdleHistoryCompressionWorkers
	}
	pipeCtx, cancel := context.WithCancel(ctx)
	queueDepth := workers * 2
	p := &callTraceBigChunkPipeline{
		b:      b,
		ctx:    pipeCtx,
		cancel: cancel,
		jobs:   make(chan callTraceBigChunkJob, queueDepth),
		order:  make(chan chan callTraceBigChunkResult, queueDepth),
	}
	p.workerWG.Add(workers)
	for range workers {
		go p.runWorker()
	}
	p.sinkWG.Add(1)
	go p.runSink()
	return p
}

func (p *callTraceBigChunkPipeline) recordErr(err error) {
	if err == nil {
		return
	}
	p.errMu.Lock()
	if p.firstErr == nil {
		p.firstErr = err
	}
	p.errMu.Unlock()
	p.cancel()
}

func (p *callTraceBigChunkPipeline) getErr() error {
	p.errMu.Lock()
	err := p.firstErr
	p.errMu.Unlock()
	return err
}

func (p *callTraceBigChunkPipeline) runWorker() {
	defer p.workerWG.Done()
	for job := range p.jobs {
		if err := p.ctx.Err(); err != nil {
			job.resCh <- callTraceBigChunkResult{err: err}
			continue
		}
		stored, storedLen, err := compressCallTracePayload(job.raw)
		if err != nil {
			job.resCh <- callTraceBigChunkResult{err: err}
			continue
		}
		job.resCh <- callTraceBigChunkResult{
			stored:     stored,
			storedLen:  storedLen,
			rawLen:     uint32(len(job.raw)),
			firstRelTx: job.firstRelTx,
			lastRelTx:  job.lastRelTx,
			count:      job.count,
			cumCount:   job.cumCount,
			aggRole:    job.aggRole,
			crc32c:     crc32.Checksum(job.raw, castagnoliTable),
		}
	}
}

func (p *callTraceBigChunkPipeline) runSink() {
	defer p.sinkWG.Done()
	for resCh := range p.order {
		res := <-resCh
		if res.err != nil {
			p.recordErr(res.err)
			continue
		}
		if p.getErr() != nil {
			continue
		}
		if _, err := p.b.bigFile.Write(res.stored); err != nil {
			p.recordErr(err)
			continue
		}
		p.b.bigChunks = append(p.b.bigChunks, callTraceBigChunk{
			firstRelTx: res.firstRelTx,
			lastRelTx:  res.lastRelTx,
			dataOff:    p.b.bigDataOff,
			dataLen:    res.storedLen,
			rawLen:     res.rawLen,
			count:      res.count,
			cumCount:   res.cumCount,
			aggRole:    res.aggRole,
			crc32c:     res.crc32c,
		})
		p.b.bigDataOff += uint64(res.storedLen &^ callTraceStoredRawBit)
	}
}

func (p *callTraceBigChunkPipeline) submit(ctx context.Context, raw []byte, firstRelTx, lastRelTx uint64, count, cumCount uint32, aggRole rawdb.CallTraceRole) error {
	if err := p.getErr(); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			p.recordErr(err)
			return err
		}
	}
	resCh := make(chan callTraceBigChunkResult, 1)
	job := callTraceBigChunkJob{
		raw:        raw,
		firstRelTx: firstRelTx,
		lastRelTx:  lastRelTx,
		count:      count,
		cumCount:   cumCount,
		aggRole:    aggRole,
		resCh:      resCh,
	}
	select {
	case p.order <- resCh:
	case <-p.ctx.Done():
		if err := p.getErr(); err != nil {
			return err
		}
		return p.ctx.Err()
	}
	select {
	case p.jobs <- job:
		return nil
	case <-p.ctx.Done():
		resCh <- callTraceBigChunkResult{err: p.ctx.Err()}
		if err := p.getErr(); err != nil {
			return err
		}
		return p.ctx.Err()
	}
}

func (p *callTraceBigChunkPipeline) finish() error {
	p.closeOnce.Do(func() {
		close(p.jobs)
		p.workerWG.Wait()
		close(p.order)
		p.sinkWG.Wait()
		p.cancel()
	})
	return p.getErr()
}

func (p *callTraceBigChunkPipeline) abort() {
	p.closeOnce.Do(func() {
		p.cancel()
		close(p.jobs)
		p.workerWG.Wait()
		close(p.order)
		p.sinkWG.Wait()
	})
}

type callTraceSegmentBuilder struct {
	ctx               context.Context
	cpuWorkers        int
	dir               string
	tracesDir         string
	fromBlock         uint64
	toBlock           uint64
	fromTxNum         uint64
	toTxNum           uint64
	precompileMask    uint64
	sourceBlockHash   common.Hash
	aggregationSteps  uint64
	blockTable        []callTraceBlockTxEntry
	preEncodedBlockTx []byte

	keyDataFile *os.File
	keyDataName string
	packedFile  *os.File
	packedName  string
	bigFile     *os.File
	bigName     string
	pw          *callTracePackedWriter
	bigPipe     *callTraceBigChunkPipeline

	keyDirs      []callTraceKeyDir
	keyDataOff   uint64
	bigChunks    []callTraceBigChunk
	bigDataOff   uint64
	bigChunkNext uint64 // tracks logical next bigChunk index even while bigPipe runs asynchronously
	keyCount     uint64
	postingCount uint64
	prevKey      common.AccountID
	hasPrevKey   bool

	// Streaming per-key state (bounds RAM to <= callTraceBigChunkRows postings).
	curKeyActive     bool
	curKeyAddr       common.AccountID
	curKeyBigMode    bool
	curKeyFirstChunk uint64
	curKeyChunkCount uint64
	curKeyCumCount   uint32
	curKeyTotalCount uint64
	curKeyAggRole    rawdb.CallTraceRole
	curKeyBuf        []callTracePosting
	curKeyLastRelTx  uint64
	curKeyHasLast    bool

	// Synchronous scratch is bounded by a single run (4096 x 11 bytes)
	// or a key block (256 keys). Pipeline jobs always own their buffers.
	postingEncBuf   []byte
	keyBlockCompBuf []byte
	bigChunkCompBuf []byte

	blockBuf   []byte
	blockFirst common.AccountID
	blockPrev  common.AccountID
	blockCount uint32
	blockRole  rawdb.CallTraceRole
}

func newCallTraceSegmentBuilder(
	dir string,
	fromBlock, toBlock, fromTxNum, toTxNum, precompileMask uint64,
	sourceBlockHash common.Hash,
	aggregationSteps uint64,
	blockTable []callTraceBlockTxEntry,
) (*callTraceSegmentBuilder, error) {
	return newCallTraceSegmentBuilderWithWorkers(context.Background(), dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceBlockHash, aggregationSteps, blockTable, 1)
}

func newCallTraceSegmentBuilderWithWorkers(
	ctx context.Context,
	dir string,
	fromBlock, toBlock, fromTxNum, toTxNum, precompileMask uint64,
	sourceBlockHash common.Hash,
	aggregationSteps uint64,
	blockTable []callTraceBlockTxEntry,
	cpuWorkers int,
) (*callTraceSegmentBuilder, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cpuWorkers <= 0 {
		cpuWorkers = 1
	}
	if cpuWorkers > maxIdleHistoryCompressionWorkers {
		cpuWorkers = maxIdleHistoryCompressionWorkers
	}
	tracesDir := filepath.Join(dir, "traces")
	if err := os.MkdirAll(tracesDir, 0o755); err != nil {
		return nil, err
	}
	b := &callTraceSegmentBuilder{
		ctx:              ctx,
		cpuWorkers:       cpuWorkers,
		dir:              dir,
		tracesDir:        tracesDir,
		fromBlock:        fromBlock,
		toBlock:          toBlock,
		fromTxNum:        fromTxNum,
		toTxNum:          toTxNum,
		precompileMask:   precompileMask,
		sourceBlockHash:  sourceBlockHash,
		aggregationSteps: aggregationSteps,
		blockTable:       blockTable,
	}
	var err error
	if b.keyDataFile, err = os.CreateTemp(tracesDir, ".cti-keys-*.tmp"); err != nil {
		b.close()
		return nil, err
	}
	b.keyDataName = b.keyDataFile.Name()
	if b.packedFile, err = os.CreateTemp(tracesDir, ".cti-packed-*.tmp"); err != nil {
		b.close()
		return nil, err
	}
	b.packedName = b.packedFile.Name()
	if b.bigFile, err = os.CreateTemp(tracesDir, ".cti-big-*.tmp"); err != nil {
		b.close()
		return nil, err
	}
	b.bigName = b.bigFile.Name()
	b.pw = &callTracePackedWriter{file: b.packedFile}
	return b, nil
}

func (b *callTraceSegmentBuilder) close() {
	if b == nil {
		return
	}
	if b.bigPipe != nil {
		b.bigPipe.abort()
		b.bigPipe = nil
	}
	if b.keyDataFile != nil {
		_ = b.keyDataFile.Close()
		b.keyDataFile = nil
	}
	if b.keyDataName != "" {
		_ = os.Remove(b.keyDataName)
		b.keyDataName = ""
	}
	if b.packedFile != nil {
		_ = b.packedFile.Close()
		b.packedFile = nil
	}
	if b.packedName != "" {
		_ = os.Remove(b.packedName)
		b.packedName = ""
	}
	if b.bigFile != nil {
		_ = b.bigFile.Close()
		b.bigFile = nil
	}
	if b.bigName != "" {
		_ = os.Remove(b.bigName)
		b.bigName = ""
	}
}

func (b *callTraceSegmentBuilder) flushKeyBlock() error {
	if b.blockCount == 0 {
		return nil
	}
	stored, scratch, storedLen, err := compressCallTracePayloadInto(b.keyBlockCompBuf, b.blockBuf)
	if err != nil {
		return err
	}
	b.keyBlockCompBuf = scratch
	if _, err := b.keyDataFile.Write(stored); err != nil {
		return err
	}
	b.keyDirs = append(b.keyDirs, callTraceKeyDir{
		firstKey: b.blockFirst,
		dataOff:  b.keyDataOff,
		dataLen:  storedLen,
		rawLen:   uint32(len(b.blockBuf)),
		keyCount: b.blockCount,
		crc32c:   crc32.Checksum(b.blockBuf, castagnoliTable),
		aggRole:  b.blockRole,
	})
	b.keyDataOff += uint64(storedLen &^ callTraceStoredRawBit)
	b.blockBuf = b.blockBuf[:0]
	b.blockCount = 0
	b.blockRole = 0
	return nil
}

func (b *callTraceSegmentBuilder) emitBigChunk(ctx context.Context, slice []callTracePosting) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	var (
		raw []byte
		agg rawdb.CallTraceRole
		err error
	)
	if b.cpuWorkers > 1 {
		raw, agg, err = encodePostingRun(slice)
	} else {
		raw, agg, err = appendEncodedPostingRun(b.postingEncBuf[:0], slice)
	}
	if err != nil {
		return err
	}
	firstRel := slice[0].relTxNum
	lastRel := slice[len(slice)-1].relTxNum
	cnt := uint32(len(slice))
	cum := b.curKeyCumCount
	b.curKeyCumCount += cnt
	b.curKeyAggRole |= agg
	b.curKeyChunkCount++
	b.bigChunkNext++

	if b.cpuWorkers > 1 {
		if b.bigPipe == nil {
			b.bigPipe = newCallTraceBigChunkPipeline(b, b.ctx, b.cpuWorkers)
		}
		return b.bigPipe.submit(ctx, raw, firstRel, lastRel, cnt, cum, agg)
	}

	b.postingEncBuf = raw[:0]
	stored, scratch, storedLen, err := compressCallTracePayloadInto(b.bigChunkCompBuf, raw)
	if err != nil {
		return err
	}
	b.bigChunkCompBuf = scratch
	if _, err := b.bigFile.Write(stored); err != nil {
		return err
	}
	b.bigChunks = append(b.bigChunks, callTraceBigChunk{
		firstRelTx: firstRel,
		lastRelTx:  lastRel,
		dataOff:    b.bigDataOff,
		dataLen:    storedLen,
		rawLen:     uint32(len(raw)),
		count:      cnt,
		cumCount:   cum,
		aggRole:    agg,
		crc32c:     crc32.Checksum(raw, castagnoliTable),
	})
	b.bigDataOff += uint64(storedLen &^ callTraceStoredRawBit)
	return nil
}

func (b *callTraceSegmentBuilder) beginKey(addr common.AccountID) error {
	if b.curKeyActive {
		return errors.New("snapshots: call-trace builder nested beginKey")
	}
	if b.hasPrevKey && bytes.Compare(b.prevKey[:], addr[:]) >= 0 {
		return errors.New("snapshots: call-trace keys not strictly sorted")
	}
	b.curKeyActive = true
	b.curKeyAddr = addr
	b.curKeyBigMode = false
	b.curKeyFirstChunk = 0
	b.curKeyChunkCount = 0
	b.curKeyCumCount = 0
	b.curKeyTotalCount = 0
	b.curKeyAggRole = 0
	b.curKeyBuf = b.curKeyBuf[:0]
	b.curKeyLastRelTx = 0
	b.curKeyHasLast = false
	return nil
}

// appendKeyPostings streams ascending postings for the currently active key
// while keeping in-memory buffering strictly bounded to callTraceBigChunkRows
// (4096 postings = 64 KiB) even for hot contracts with millions of postings.
func (b *callTraceSegmentBuilder) appendKeyPostings(ctx context.Context, postings []callTracePosting) error {
	if !b.curKeyActive {
		return errors.New("snapshots: call-trace appendKeyPostings without beginKey")
	}
	if len(postings) == 0 {
		return nil
	}
	for len(postings) > 0 {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		// Enforce strictly ascending relTxNum across streaming chunks.
		if b.curKeyHasLast && postings[0].relTxNum <= b.curKeyLastRelTx {
			return errors.New("snapshots: call-trace postings not strictly ascending")
		}
		if len(b.curKeyBuf) == callTraceBigChunkRows {
			if !b.curKeyBigMode {
				b.curKeyBigMode = true
				b.curKeyFirstChunk = b.bigChunkNext
			}
			if err := b.emitBigChunk(ctx, b.curKeyBuf); err != nil {
				return err
			}
			b.curKeyBuf = b.curKeyBuf[:0]
		}
		space := callTraceBigChunkRows - len(b.curKeyBuf)
		if len(b.curKeyBuf) == 0 && len(postings) > callTraceBigChunkRows {
			// Fast path: emit full 4096-row chunk directly without extra copy.
			if !b.curKeyBigMode {
				b.curKeyBigMode = true
				b.curKeyFirstChunk = b.bigChunkNext
			}
			chunk := postings[:callTraceBigChunkRows]
			if err := b.emitBigChunk(ctx, chunk); err != nil {
				return err
			}
			b.curKeyTotalCount += uint64(len(chunk))
			b.curKeyLastRelTx = chunk[len(chunk)-1].relTxNum
			b.curKeyHasLast = true
			postings = postings[callTraceBigChunkRows:]
			continue
		}
		take := min(space, len(postings))
		if cap(b.curKeyBuf) < len(b.curKeyBuf)+take {
			newCap := min(callTraceBigChunkRows, max(cap(b.curKeyBuf)*2, len(b.curKeyBuf)+take))
			grown := make([]callTracePosting, len(b.curKeyBuf), newCap)
			copy(grown, b.curKeyBuf)
			b.curKeyBuf = grown
		}
		b.curKeyBuf = append(b.curKeyBuf, postings[:take]...)
		b.curKeyTotalCount += uint64(take)
		b.curKeyLastRelTx = postings[take-1].relTxNum
		b.curKeyHasLast = true
		postings = postings[take:]
	}
	return nil
}

func (b *callTraceSegmentBuilder) endKey(ctx context.Context) error {
	if !b.curKeyActive {
		return nil
	}
	b.curKeyActive = false
	if b.curKeyTotalCount == 0 {
		return nil
	}
	addr := b.curKeyAddr
	b.prevKey = addr
	b.hasPrevKey = true
	b.keyCount++
	b.postingCount += b.curKeyTotalCount

	var entry callTraceKeyEntry
	entry.addr = addr
	entry.count = b.curKeyTotalCount

	switch {
	case !b.curKeyBigMode && len(b.curKeyBuf) == 1:
		entry.tag = callTraceTagInline
		entry.inlineRelTx = b.curKeyBuf[0].relTxNum
		entry.inlineRole = b.curKeyBuf[0].role
		entry.aggRole = b.curKeyBuf[0].role

	case !b.curKeyBigMode:
		raw, agg, err := appendEncodedPostingRun(b.postingEncBuf[:0], b.curKeyBuf)
		if err != nil {
			return err
		}
		b.postingEncBuf = raw[:0] // pw.write copies the run synchronously.
		entry.tag = callTraceTagPacked
		entry.aggRole = agg
		entry.packedRawOff = b.pw.rawLen
		entry.packedRawLen = uint64(len(raw))
		if err := b.pw.write(raw); err != nil {
			return err
		}

	default:
		if len(b.curKeyBuf) > 0 {
			if err := b.emitBigChunk(ctx, b.curKeyBuf); err != nil {
				return err
			}
		}
		entry.tag = callTraceTagBig
		entry.firstChunkIdx = b.curKeyFirstChunk
		entry.chunkCount = b.curKeyChunkCount
		entry.aggRole = b.curKeyAggRole
	}
	b.curKeyBuf = b.curKeyBuf[:0]

	// Front-code key into current key block.
	var prefixLen int
	if b.blockCount == 0 {
		b.blockFirst = addr
	} else {
		for prefixLen < common.AccountIDLength && b.blockPrev[prefixLen] == addr[prefixLen] {
			prefixLen++
		}
	}
	b.blockPrev = addr
	b.blockBuf = binary.AppendUvarint(b.blockBuf, uint64(prefixLen))
	suffix := addr[prefixLen:]
	b.blockBuf = binary.AppendUvarint(b.blockBuf, uint64(len(suffix)))
	b.blockBuf = append(b.blockBuf, suffix...)
	b.blockBuf = append(b.blockBuf, entry.tag)
	switch entry.tag {
	case callTraceTagInline:
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.inlineRelTx)
		b.blockBuf = append(b.blockBuf, byte(entry.inlineRole))
	case callTraceTagPacked:
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.count)
		b.blockBuf = append(b.blockBuf, byte(entry.aggRole))
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.packedRawOff)
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.packedRawLen)
	case callTraceTagBig:
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.count)
		b.blockBuf = append(b.blockBuf, byte(entry.aggRole))
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.firstChunkIdx)
		b.blockBuf = binary.AppendUvarint(b.blockBuf, entry.chunkCount)
	}
	b.blockRole |= entry.aggRole
	b.blockCount++
	if b.blockCount == callTraceKeyBlockKeys {
		return b.flushKeyBlock()
	}
	return nil
}

func (b *callTraceSegmentBuilder) writeKey(addr common.AccountID, postings []callTracePosting) error {
	if len(postings) == 0 {
		return nil
	}
	if err := b.beginKey(addr); err != nil {
		return err
	}
	if err := b.appendKeyPostings(b.ctx, postings); err != nil {
		return err
	}
	return b.endKey(b.ctx)
}

func (b *callTraceSegmentBuilder) finish(ctx context.Context) (SegmentRef, error) {
	if b.bigPipe != nil {
		pipeErr := b.bigPipe.finish()
		b.bigPipe = nil
		if pipeErr != nil {
			return SegmentRef{}, pipeErr
		}
	}
	if err := b.flushKeyBlock(); err != nil {
		return SegmentRef{}, err
	}
	if err := b.pw.flush(); err != nil {
		return SegmentRef{}, err
	}

	var (
		blockTxBytes []byte
		err          error
	)
	if len(b.preEncodedBlockTx) > 0 {
		blockTxBytes = b.preEncodedBlockTx
	} else {
		blockTxBytes, err = encodeBlockTxTable(b.fromTxNum, b.blockTable)
		if err != nil {
			return SegmentRef{}, err
		}
	}

	// Compute exact section offsets.
	off := uint64(callTraceSegHeader)
	h := callTraceSegHeaderData{
		fromBlock:              b.fromBlock,
		toBlock:                b.toBlock,
		fromTxNum:              b.fromTxNum,
		toTxNum:                b.toTxNum,
		precompilePresenceMask: b.precompileMask,
		keyCount:               b.keyCount,
		postingCount:           b.postingCount,
		blockTxTableOff:        off,
		blockTxTableLen:        uint64(len(blockTxBytes)),
	}
	off += h.blockTxTableLen
	h.keyBlockDirOff = off
	h.keyBlockDirLen = uint64(len(b.keyDirs)) * callTraceKeyDirEntry
	off += h.keyBlockDirLen
	h.keyDataOff = off
	h.keyDataLen = b.keyDataOff
	off += h.keyDataLen
	h.packedFrameDirOff = off
	h.packedFrameDirLen = uint64(len(b.pw.frames)) * callTracePackedDirEntry
	off += h.packedFrameDirLen
	h.packedDataOff = off
	h.packedDataLen = b.pw.dataOff
	off += h.packedDataLen
	h.bigChunkDirOff = off
	h.bigChunkDirLen = uint64(len(b.bigChunks)) * callTraceBigDirEntry
	off += h.bigChunkDirLen
	h.bigChunkDataOff = off
	h.bigChunkDataLen = b.bigDataOff

	var hdrRaw [callTraceSegHeader]byte
	copy(hdrRaw[0:8], callTraceSegMagic[:])
	binary.BigEndian.PutUint32(hdrRaw[8:12], callTraceSegVersion)
	binary.BigEndian.PutUint32(hdrRaw[12:16], 0)
	binary.BigEndian.PutUint64(hdrRaw[16:24], h.fromBlock)
	binary.BigEndian.PutUint64(hdrRaw[24:32], h.toBlock)
	binary.BigEndian.PutUint64(hdrRaw[32:40], h.fromTxNum)
	binary.BigEndian.PutUint64(hdrRaw[40:48], h.toTxNum)
	binary.BigEndian.PutUint64(hdrRaw[48:56], h.precompilePresenceMask)
	binary.BigEndian.PutUint64(hdrRaw[56:64], h.keyCount)
	binary.BigEndian.PutUint64(hdrRaw[64:72], h.postingCount)
	binary.BigEndian.PutUint64(hdrRaw[72:80], h.blockTxTableOff)
	binary.BigEndian.PutUint64(hdrRaw[80:88], h.blockTxTableLen)
	binary.BigEndian.PutUint64(hdrRaw[88:96], h.keyBlockDirOff)
	binary.BigEndian.PutUint64(hdrRaw[96:104], h.keyBlockDirLen)
	binary.BigEndian.PutUint64(hdrRaw[104:112], h.keyDataOff)
	binary.BigEndian.PutUint64(hdrRaw[112:120], h.keyDataLen)
	binary.BigEndian.PutUint64(hdrRaw[120:128], h.packedFrameDirOff)
	binary.BigEndian.PutUint64(hdrRaw[128:136], h.packedFrameDirLen)
	binary.BigEndian.PutUint64(hdrRaw[136:144], h.packedDataOff)
	binary.BigEndian.PutUint64(hdrRaw[144:152], h.packedDataLen)
	binary.BigEndian.PutUint64(hdrRaw[152:160], h.bigChunkDirOff)
	binary.BigEndian.PutUint64(hdrRaw[160:168], h.bigChunkDirLen)
	binary.BigEndian.PutUint64(hdrRaw[168:176], h.bigChunkDataOff)
	binary.BigEndian.PutUint64(hdrRaw[176:184], h.bigChunkDataLen)
	binary.BigEndian.PutUint32(hdrRaw[184:188], crc32.Checksum(hdrRaw[:184], castagnoliTable))

	outTmp, err := os.CreateTemp(b.tracesDir, ".call-trace-*.cti.tmp")
	if err != nil {
		return SegmentRef{}, err
	}
	outTmpName := outTmp.Name()
	defer func() {
		if outTmp != nil {
			_ = outTmp.Close()
		}
		if outTmpName != "" {
			_ = os.Remove(outTmpName)
		}
	}()

	mw := newSnapshotMetadataWriter(outTmp)
	if _, err := mw.Write(hdrRaw[:]); err != nil {
		return SegmentRef{}, err
	}
	if _, err := mw.Write(blockTxBytes); err != nil {
		return SegmentRef{}, err
	}

	var kdBuf [callTraceKeyDirEntry]byte
	for _, kd := range b.keyDirs {
		copy(kdBuf[0:20], kd.firstKey[:])
		binary.BigEndian.PutUint64(kdBuf[20:28], kd.dataOff)
		binary.BigEndian.PutUint32(kdBuf[28:32], kd.dataLen)
		binary.BigEndian.PutUint32(kdBuf[32:36], kd.rawLen)
		binary.BigEndian.PutUint32(kdBuf[36:40], kd.keyCount)
		binary.BigEndian.PutUint32(kdBuf[40:44], kd.crc32c)
		kdBuf[44] = byte(kd.aggRole)
		kdBuf[45], kdBuf[46], kdBuf[47] = 0, 0, 0
		if _, err := mw.Write(kdBuf[:]); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := copyTempFileToWriter(b.keyDataFile, mw); err != nil {
		return SegmentRef{}, err
	}

	var pfBuf [callTracePackedDirEntry]byte
	for _, pf := range b.pw.frames {
		binary.BigEndian.PutUint64(pfBuf[0:8], pf.dataOff)
		binary.BigEndian.PutUint32(pfBuf[8:12], pf.dataLen)
		binary.BigEndian.PutUint32(pfBuf[12:16], pf.crc32c)
		if _, err := mw.Write(pfBuf[:]); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := copyTempFileToWriter(b.packedFile, mw); err != nil {
		return SegmentRef{}, err
	}

	var bcBuf [callTraceBigDirEntry]byte
	for _, bc := range b.bigChunks {
		binary.BigEndian.PutUint64(bcBuf[0:8], bc.firstRelTx)
		binary.BigEndian.PutUint64(bcBuf[8:16], bc.lastRelTx)
		binary.BigEndian.PutUint64(bcBuf[16:24], bc.dataOff)
		binary.BigEndian.PutUint32(bcBuf[24:28], bc.dataLen)
		binary.BigEndian.PutUint32(bcBuf[28:32], bc.rawLen)
		binary.BigEndian.PutUint32(bcBuf[32:36], bc.count)
		binary.BigEndian.PutUint32(bcBuf[36:40], bc.cumCount)
		bcBuf[40] = byte(bc.aggRole)
		bcBuf[41], bcBuf[42], bcBuf[43] = 0, 0, 0
		binary.BigEndian.PutUint32(bcBuf[44:48], bc.crc32c)
		if _, err := mw.Write(bcBuf[:]); err != nil {
			return SegmentRef{}, err
		}
	}
	if err := copyTempFileToWriter(b.bigFile, mw); err != nil {
		return SegmentRef{}, err
	}

	if err := outTmp.Sync(); err != nil {
		return SegmentRef{}, err
	}
	if err := outTmp.Close(); err != nil {
		outTmp = nil
		return SegmentRef{}, err
	}
	outTmp = nil

	meta := mw.Metadata()
	checksumHex := hex.EncodeToString(meta.checksum[:])
	relPath := CallTraceSegmentRelPath(b.fromBlock, b.toBlock, checksumHex)
	ref := SegmentRef{
		Rows:             b.postingCount,
		Dataset:          SegmentDatasetCallTraces,
		Kind:             SegmentCallTraceIndex,
		FromTxNum:        b.fromBlock,
		ToTxNum:          b.toBlock,
		AggregationSteps: b.aggregationSteps,
		Path:             relPath,
		Size:             meta.size,
		Checksum:         "sha256:" + checksumHex,
	}
	if b.sourceBlockHash != (common.Hash{}) {
		ref.SourceBlockHash = b.sourceBlockHash.Hex()
	}
	return installCallTraceOutput(ctx, b.dir, ref, outTmpName)
}

func buildCallTraceSegmentStream(
	dir string,
	fromBlock, toBlock, fromTxNum, toTxNum, precompileMask uint64,
	sourceBlockHash common.Hash,
	aggregationSteps uint64,
	blockTable []callTraceBlockTxEntry,
	preEncodedBlockTx []byte,
	nextKey func() (common.AccountID, []callTracePosting, bool, error),
) (SegmentRef, error) {
	return buildCallTraceSegmentStreamWithWorkers(context.Background(), dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceBlockHash, aggregationSteps, blockTable, preEncodedBlockTx, 1, nextKey)
}

func buildCallTraceSegmentStreamWithWorkers(
	ctx context.Context,
	dir string,
	fromBlock, toBlock, fromTxNum, toTxNum, precompileMask uint64,
	sourceBlockHash common.Hash,
	aggregationSteps uint64,
	blockTable []callTraceBlockTxEntry,
	preEncodedBlockTx []byte,
	cpuWorkers int,
	nextKey func() (common.AccountID, []callTracePosting, bool, error),
) (SegmentRef, error) {
	builder, err := newCallTraceSegmentBuilderWithWorkers(ctx, dir, fromBlock, toBlock, fromTxNum, toTxNum, precompileMask, sourceBlockHash, aggregationSteps, blockTable, cpuWorkers)
	if err != nil {
		return SegmentRef{}, err
	}
	builder.preEncodedBlockTx = preEncodedBlockTx
	defer builder.close()
	for {
		addr, postings, ok, err := nextKey()
		if err != nil {
			return SegmentRef{}, err
		}
		if !ok {
			break
		}
		if err := builder.writeKey(addr, postings); err != nil {
			return SegmentRef{}, err
		}
	}
	return builder.finish(ctx)
}

func copyTempFileToWriter(f *os.File, dst io.Writer) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	_, err := io.Copy(dst, f)
	return err
}

// OpenCallTraceSegment opens an immutable .cti segment with full header and
// directory validation (100% pread, zero mmap).
func OpenCallTraceSegment(dir string, ref SegmentRef) (*CallTraceSegment, error) {
	if ref.Kind != SegmentCallTraceIndex {
		return nil, fmt.Errorf("snapshots: expected %s segment, got %s", SegmentCallTraceIndex, ref.Kind)
	}
	abs := filepath.Join(dir, filepath.FromSlash(ref.Path))
	f, err := os.Open(abs)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	size := uint64(info.Size())
	if size < callTraceSegHeader || size > callTraceMaxFileSize || (ref.Size > 0 && size != ref.Size) {
		_ = f.Close()
		return nil, fmt.Errorf("snapshots: invalid call-trace segment size %d (ref %d)", size, ref.Size)
	}

	var hdrRaw [callTraceSegHeader]byte
	if _, err := f.ReadAt(hdrRaw[:], 0); err != nil {
		_ = f.Close()
		return nil, err
	}
	if !bytes.Equal(hdrRaw[0:8], callTraceSegMagic[:]) {
		_ = f.Close()
		return nil, errors.New("snapshots: invalid call-trace segment magic")
	}
	if binary.BigEndian.Uint32(hdrRaw[8:12]) != callTraceSegVersion {
		_ = f.Close()
		return nil, errors.New("snapshots: unsupported call-trace segment version")
	}
	if binary.BigEndian.Uint32(hdrRaw[184:188]) != crc32.Checksum(hdrRaw[:184], castagnoliTable) {
		_ = f.Close()
		return nil, errors.New("snapshots: call-trace segment header CRC32C mismatch")
	}
	h := callTraceSegHeaderData{
		fromBlock:              binary.BigEndian.Uint64(hdrRaw[16:24]),
		toBlock:                binary.BigEndian.Uint64(hdrRaw[24:32]),
		fromTxNum:              binary.BigEndian.Uint64(hdrRaw[32:40]),
		toTxNum:                binary.BigEndian.Uint64(hdrRaw[40:48]),
		precompilePresenceMask: binary.BigEndian.Uint64(hdrRaw[48:56]),
		keyCount:               binary.BigEndian.Uint64(hdrRaw[56:64]),
		postingCount:           binary.BigEndian.Uint64(hdrRaw[64:72]),
		blockTxTableOff:        binary.BigEndian.Uint64(hdrRaw[72:80]),
		blockTxTableLen:        binary.BigEndian.Uint64(hdrRaw[80:88]),
		keyBlockDirOff:         binary.BigEndian.Uint64(hdrRaw[88:96]),
		keyBlockDirLen:         binary.BigEndian.Uint64(hdrRaw[96:104]),
		keyDataOff:             binary.BigEndian.Uint64(hdrRaw[104:112]),
		keyDataLen:             binary.BigEndian.Uint64(hdrRaw[112:120]),
		packedFrameDirOff:      binary.BigEndian.Uint64(hdrRaw[120:128]),
		packedFrameDirLen:      binary.BigEndian.Uint64(hdrRaw[128:136]),
		packedDataOff:          binary.BigEndian.Uint64(hdrRaw[136:144]),
		packedDataLen:          binary.BigEndian.Uint64(hdrRaw[144:152]),
		bigChunkDirOff:         binary.BigEndian.Uint64(hdrRaw[152:160]),
		bigChunkDirLen:         binary.BigEndian.Uint64(hdrRaw[160:168]),
		bigChunkDataOff:        binary.BigEndian.Uint64(hdrRaw[168:176]),
		bigChunkDataLen:        binary.BigEndian.Uint64(hdrRaw[176:184]),
	}
	if h.toBlock < h.fromBlock || h.toBlock-h.fromBlock == math.MaxUint64 || h.fromBlock != ref.FromTxNum || h.toBlock != ref.ToTxNum || h.toTxNum < h.fromTxNum {
		_ = f.Close()
		return nil, errors.New("snapshots: call-trace header range mismatch")
	}
	if h.keyBlockDirLen%callTraceKeyDirEntry != 0 ||
		h.packedFrameDirLen%callTracePackedDirEntry != 0 ||
		h.bigChunkDirLen%callTraceBigDirEntry != 0 ||
		h.blockTxTableLen > math.MaxInt ||
		h.keyBlockDirLen > math.MaxInt ||
		h.packedFrameDirLen > math.MaxInt ||
		h.bigChunkDirLen > math.MaxInt ||
		h.blockTxTableOff > size || h.blockTxTableLen > size-h.blockTxTableOff ||
		h.keyBlockDirOff > size || h.keyBlockDirLen > size-h.keyBlockDirOff ||
		h.keyDataOff > size || h.keyDataLen > size-h.keyDataOff ||
		h.packedFrameDirOff > size || h.packedFrameDirLen > size-h.packedFrameDirOff ||
		h.packedDataOff > size || h.packedDataLen > size-h.packedDataOff ||
		h.bigChunkDirOff > size || h.bigChunkDirLen > size-h.bigChunkDirOff ||
		h.bigChunkDataOff > size || h.bigChunkDataLen > size-h.bigChunkDataOff ||
		h.bigChunkDataOff+h.bigChunkDataLen != size {
		_ = f.Close()
		return nil, errors.New("snapshots: call-trace section bounds mismatch")
	}

	// Validate blockTxTable fail-closed without retaining the decoded slice in RAM.
	btRaw := make([]byte, int(h.blockTxTableLen))
	if _, err := f.ReadAt(btRaw, int64(h.blockTxTableOff)); err != nil {
		_ = f.Close()
		return nil, err
	}
	if err := validateBlockTxTable(h.fromTxNum, h.toBlock-h.fromBlock+1, btRaw); err != nil {
		_ = f.Close()
		return nil, err
	}

	// Read key block directory.
	keyBlockCount := int(h.keyBlockDirLen / callTraceKeyDirEntry)
	keyDirs := make([]callTraceKeyDir, keyBlockCount)
	if keyBlockCount > 0 {
		raw := make([]byte, int(h.keyBlockDirLen))
		if _, err := f.ReadAt(raw, int64(h.keyBlockDirOff)); err != nil {
			_ = f.Close()
			return nil, err
		}
		for i := 0; i < keyBlockCount; i++ {
			off := i * callTraceKeyDirEntry
			copy(keyDirs[i].firstKey[:], raw[off:off+20])
			keyDirs[i].dataOff = binary.BigEndian.Uint64(raw[off+20 : off+28])
			keyDirs[i].dataLen = binary.BigEndian.Uint32(raw[off+28 : off+32])
			keyDirs[i].rawLen = binary.BigEndian.Uint32(raw[off+32 : off+36])
			keyDirs[i].keyCount = binary.BigEndian.Uint32(raw[off+36 : off+40])
			keyDirs[i].crc32c = binary.BigEndian.Uint32(raw[off+40 : off+44])
			keyDirs[i].aggRole = rawdb.CallTraceRole(raw[off+44])
			physLen := uint64(keyDirs[i].dataLen &^ callTraceStoredRawBit)
			if keyDirs[i].keyCount == 0 || keyDirs[i].keyCount > callTraceKeyBlockKeys || keyDirs[i].rawLen > callTraceKeyBlockKeys*128 || physLen > uint64(keyDirs[i].rawLen) || keyDirs[i].dataOff > h.keyDataLen || physLen > h.keyDataLen-keyDirs[i].dataOff ||
				(keyDirs[i].dataLen&callTraceStoredRawBit != 0 && physLen != uint64(keyDirs[i].rawLen)) {
				_ = f.Close()
				return nil, errors.New("snapshots: call-trace key block directory bounds mismatch")
			}
		}
	}

	// Read packed frame directory.
	pfCount := int(h.packedFrameDirLen / callTracePackedDirEntry)
	packedFrames := make([]callTracePackedFrame, pfCount)
	if pfCount > 0 {
		raw := make([]byte, int(h.packedFrameDirLen))
		if _, err := f.ReadAt(raw, int64(h.packedFrameDirOff)); err != nil {
			_ = f.Close()
			return nil, err
		}
		for i := 0; i < pfCount; i++ {
			off := i * callTracePackedDirEntry
			packedFrames[i].dataOff = binary.BigEndian.Uint64(raw[off : off+8])
			packedFrames[i].dataLen = binary.BigEndian.Uint32(raw[off+8 : off+12])
			packedFrames[i].crc32c = binary.BigEndian.Uint32(raw[off+12 : off+16])
			physLen := uint64(packedFrames[i].dataLen &^ callTraceStoredRawBit)
			if physLen > callTracePackedFrameMax || packedFrames[i].dataOff > h.packedDataLen || physLen > h.packedDataLen-packedFrames[i].dataOff ||
				(packedFrames[i].dataLen&callTraceStoredRawBit != 0 && physLen > callTracePackedFrameMax) {
				_ = f.Close()
				return nil, errors.New("snapshots: call-trace packed frame directory bounds mismatch")
			}
		}
	}

	// Read big chunk directory.
	bcCount := int(h.bigChunkDirLen / callTraceBigDirEntry)
	bigChunks := make([]callTraceBigChunk, bcCount)
	if bcCount > 0 {
		raw := make([]byte, int(h.bigChunkDirLen))
		if _, err := f.ReadAt(raw, int64(h.bigChunkDirOff)); err != nil {
			_ = f.Close()
			return nil, err
		}
		for i := 0; i < bcCount; i++ {
			off := i * callTraceBigDirEntry
			bigChunks[i].firstRelTx = binary.BigEndian.Uint64(raw[off : off+8])
			bigChunks[i].lastRelTx = binary.BigEndian.Uint64(raw[off+8 : off+16])
			bigChunks[i].dataOff = binary.BigEndian.Uint64(raw[off+16 : off+24])
			bigChunks[i].dataLen = binary.BigEndian.Uint32(raw[off+24 : off+28])
			bigChunks[i].rawLen = binary.BigEndian.Uint32(raw[off+28 : off+32])
			bigChunks[i].count = binary.BigEndian.Uint32(raw[off+32 : off+36])
			bigChunks[i].cumCount = binary.BigEndian.Uint32(raw[off+36 : off+40])
			bigChunks[i].aggRole = rawdb.CallTraceRole(raw[off+40])
			bigChunks[i].crc32c = binary.BigEndian.Uint32(raw[off+44 : off+48])
			physLen := uint64(bigChunks[i].dataLen &^ callTraceStoredRawBit)
			if bigChunks[i].count > callTraceBigChunkRows || bigChunks[i].rawLen > callTraceBigChunkRows*11 || physLen > uint64(bigChunks[i].rawLen) || bigChunks[i].dataOff > h.bigChunkDataLen || physLen > h.bigChunkDataLen-bigChunks[i].dataOff ||
				(bigChunks[i].dataLen&callTraceStoredRawBit != 0 && physLen != uint64(bigChunks[i].rawLen)) {
				_ = f.Close()
				return nil, errors.New("snapshots: call-trace big chunk directory bounds mismatch")
			}
		}
	}

	return &CallTraceSegment{
		file:         f,
		size:         size,
		ref:          ref,
		header:       h,
		keyDirs:      keyDirs,
		packedFrames: packedFrames,
		bigChunks:    bigChunks,
	}, nil
}

func (s *CallTraceSegment) Close() error {
	if s == nil {
		return nil
	}
	s.blockTxMu.Lock()
	defer s.blockTxMu.Unlock()
	if s.closed.Load() || s.file == nil {
		return nil
	}
	s.closed.Store(true)
	s.blockTxTable.Store(nil)
	return s.file.Close()
}

func (s *CallTraceSegment) readBlockTxTableRaw() ([]byte, error) {
	if s == nil {
		return nil, errors.New("snapshots: nil call-trace segment")
	}
	s.blockTxMu.Lock()
	defer s.blockTxMu.Unlock()
	if s.closed.Load() || s.file == nil {
		return nil, os.ErrClosed
	}
	btRaw := make([]byte, int(s.header.blockTxTableLen))
	if _, err := s.file.ReadAt(btRaw, int64(s.header.blockTxTableOff)); err != nil {
		return nil, err
	}
	return decodeBlockTxTableRaw(btRaw)
}

func (s *CallTraceSegment) ensureBlockTxTable() ([]callTraceBlockTxEntry, error) {
	if s == nil {
		return nil, errors.New("snapshots: nil call-trace segment")
	}
	if s.closed.Load() {
		return nil, os.ErrClosed
	}
	if tbl := s.blockTxTable.Load(); tbl != nil {
		return *tbl, nil
	}
	s.blockTxMu.Lock()
	defer s.blockTxMu.Unlock()
	if s.closed.Load() || s.file == nil {
		return nil, os.ErrClosed
	}
	if tbl := s.blockTxTable.Load(); tbl != nil {
		return *tbl, nil
	}
	btRaw := make([]byte, int(s.header.blockTxTableLen))
	if _, err := s.file.ReadAt(btRaw, int64(s.header.blockTxTableOff)); err != nil {
		return nil, err
	}
	decoded, err := decodeBlockTxTable(s.header.fromTxNum, s.header.toBlock-s.header.fromBlock+1, btRaw)
	if err != nil {
		return nil, err
	}
	s.blockTxTable.Store(&decoded)
	return decoded, nil
}

func (s *CallTraceSegment) PrecompilePresenceMask() uint64 {
	if s == nil {
		return 0
	}
	return s.header.precompilePresenceMask
}

func (s *CallTraceSegment) FromBlock() uint64 { return s.header.fromBlock }
func (s *CallTraceSegment) ToBlock() uint64   { return s.header.toBlock }
func (s *CallTraceSegment) FromTxNum() uint64 { return s.header.fromTxNum }
func (s *CallTraceSegment) ToTxNum() uint64   { return s.header.toTxNum }

const callTraceSegmentBaseChargeBytes = 32 << 10

// CachedBytes returns an estimated Go heap footprint for s, including its
// lazily materialized blockTxTable when resident.
func (s *CallTraceSegment) CachedBytes() int {
	if s == nil {
		return 0
	}
	// callTraceKeyDir (~56B), callTracePackedFrame (16B), callTraceBigChunk (48B),
	// callTraceBlockTxEntry (16B).
	bytes := callTraceSegmentBaseChargeBytes +
		len(s.keyDirs)*56 +
		len(s.packedFrames)*16 +
		len(s.bigChunks)*48
	if tbl := s.blockTxTable.Load(); tbl != nil {
		bytes += len(*tbl) * 16
	}
	return bytes
}

// ResolveTxNum maps an absolute global txNum inside this segment back to
// (blockNum, txIndex) via binary search on blockTxTable.
func (s *CallTraceSegment) ResolveTxNum(absTxNum uint64) (uint64, uint32, bool) {
	tbl, err := s.ensureBlockTxTable()
	if err != nil {
		return 0, 0, false
	}
	return s.resolveTxNumInTable(tbl, absTxNum)
}

func (s *CallTraceSegment) resolveTxNumInTable(tbl []callTraceBlockTxEntry, absTxNum uint64) (uint64, uint32, bool) {
	n := len(tbl)
	if n == 0 || absTxNum < s.header.fromTxNum {
		return 0, 0, false
	}
	idx := sort.Search(n, func(i int) bool {
		return tbl[i].beginTxNum > absTxNum
	}) - 1
	if idx < 0 {
		return 0, 0, false
	}
	b := tbl[idx]
	if absTxNum < b.beginTxNum {
		return 0, 0, false
	}
	txIdx := absTxNum - b.beginTxNum
	if txIdx >= uint64(b.txCount) || txIdx > math.MaxUint32 {
		return 0, 0, false
	}
	return s.header.fromBlock + uint64(idx), uint32(txIdx), true
}

func (s *CallTraceSegment) BlockRangeRelTxBounds(fromBlock, toBlock uint64) (minRelTx, maxRelTx uint64, ok bool) {
	if s == nil || s.closed.Load() {
		return 0, 0, false
	}
	if fromBlock < s.header.fromBlock {
		fromBlock = s.header.fromBlock
	}
	if toBlock > s.header.toBlock {
		toBlock = s.header.toBlock
	}
	if toBlock < fromBlock {
		return 0, 0, false
	}
	tbl, err := s.ensureBlockTxTable()
	if err != nil {
		return 0, 0, false
	}
	return s.blockRangeRelTxBoundsInTable(tbl, fromBlock, toBlock)
}

func (s *CallTraceSegment) blockRangeRelTxBoundsInTable(tbl []callTraceBlockTxEntry, fromBlock, toBlock uint64) (minRelTx, maxRelTx uint64, ok bool) {
	if fromBlock < s.header.fromBlock {
		fromBlock = s.header.fromBlock
	}
	if toBlock > s.header.toBlock {
		toBlock = s.header.toBlock
	}
	if toBlock < fromBlock || len(tbl) == 0 {
		return 0, 0, false
	}
	first := tbl[fromBlock-s.header.fromBlock]
	last := tbl[toBlock-s.header.fromBlock]
	minRel := first.beginTxNum - s.header.fromTxNum
	var maxAbs uint64
	if last.txCount > 0 {
		maxAbs = last.beginTxNum + uint64(last.txCount) - 1
	} else {
		maxAbs = last.beginTxNum
	}
	if maxAbs < s.header.fromTxNum {
		return 0, 0, false
	}
	return minRel, maxAbs - s.header.fromTxNum, true
}

func (s *CallTraceSegment) readKeyBlock(blockIdx int) ([]callTraceKeyEntry, error) {
	return s.readKeyBlockInto(blockIdx, nil, nil, nil)
}

func (s *CallTraceSegment) readKeyBlockInto(blockIdx int, storedScratch, rawScratch *[]byte, entriesBuf []callTraceKeyEntry) ([]callTraceKeyEntry, error) {
	if s.closed.Load() {
		return nil, os.ErrClosed
	}
	kd := s.keyDirs[blockIdx]
	physLen := int(kd.dataLen &^ callTraceStoredRawBit)
	var stored []byte
	if storedScratch != nil && cap(*storedScratch) >= physLen {
		stored = (*storedScratch)[:physLen]
	} else {
		stored = make([]byte, physLen)
	}
	if _, err := s.file.ReadAt(stored, int64(s.header.keyDataOff+kd.dataOff)); err != nil {
		return nil, err
	}
	if storedScratch != nil {
		if cap(stored) <= 4<<20 {
			*storedScratch = stored
		} else {
			*storedScratch = nil
		}
	}
	raw, err := decompressCallTracePayloadInto(stored, kd.dataLen, int(kd.rawLen), kd.crc32c, rawScratch, false)
	if err != nil {
		if rawScratch != nil && cap(*rawScratch) > 4<<20 {
			*rawScratch = nil
		}
		return nil, err
	}
	if rawScratch != nil && cap(*rawScratch) > 4<<20 {
		*rawScratch = nil
	}
	if uint64(len(raw)) != uint64(kd.rawLen) {
		return nil, fmt.Errorf("snapshots: call-trace key block raw length mismatch %d != %d", len(raw), kd.rawLen)
	}
	nKeys := int(kd.keyCount)
	var entries []callTraceKeyEntry
	if cap(entriesBuf) >= nKeys {
		entries = entriesBuf[:nKeys]
	} else {
		entries = make([]callTraceKeyEntry, nKeys)
	}
	pos := 0
	var prev common.AccountID
	for i := 0; i < int(kd.keyCount); i++ {
		prefixLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 || prefixLen > common.AccountIDLength {
			return nil, errors.New("snapshots: corrupt call-trace key prefixLen")
		}
		pos += n
		suffixLen, n := binary.Uvarint(raw[pos:])
		if n <= 0 || prefixLen+suffixLen != common.AccountIDLength || len(raw)-pos-n < int(suffixLen)+1 {
			return nil, errors.New("snapshots: corrupt call-trace key suffix")
		}
		pos += n
		var addr common.AccountID
		copy(addr[:prefixLen], prev[:prefixLen])
		copy(addr[prefixLen:], raw[pos:pos+int(suffixLen)])
		pos += int(suffixLen)
		prev = addr

		tag := raw[pos]
		pos++
		e := callTraceKeyEntry{addr: addr, tag: tag}
		switch tag {
		case callTraceTagInline:
			rel, n := binary.Uvarint(raw[pos:])
			if n <= 0 || len(raw)-pos-n < 1 {
				return nil, errors.New("snapshots: corrupt call-trace inline posting")
			}
			pos += n
			e.count = 1
			e.inlineRelTx = rel
			e.inlineRole = rawdb.CallTraceRole(raw[pos])
			e.aggRole = e.inlineRole
			pos++
		case callTraceTagPacked:
			cnt, n1 := binary.Uvarint(raw[pos:])
			if n1 <= 0 || len(raw)-pos-n1 < 1 {
				return nil, errors.New("snapshots: corrupt call-trace packed count")
			}
			pos += n1
			e.count = cnt
			e.aggRole = rawdb.CallTraceRole(raw[pos])
			pos++
			pOff, n2 := binary.Uvarint(raw[pos:])
			if n2 <= 0 {
				return nil, errors.New("snapshots: corrupt call-trace packed off")
			}
			pos += n2
			pLen, n3 := binary.Uvarint(raw[pos:])
			if n3 <= 0 {
				return nil, errors.New("snapshots: corrupt call-trace packed len")
			}
			pos += n3
			e.packedRawOff = pOff
			if cnt == 0 || cnt > callTraceBigChunkRows || pLen == 0 || pLen > cnt*11 || pOff > math.MaxUint64-pLen || (pOff+pLen-1)/callTracePackedFrameMax >= uint64(len(s.packedFrames)) {
				return nil, errors.New("snapshots: invalid call-trace packed range")
			}
			e.packedRawLen = pLen
		case callTraceTagBig:
			cnt, n1 := binary.Uvarint(raw[pos:])
			if n1 <= 0 || len(raw)-pos-n1 < 1 {
				return nil, errors.New("snapshots: corrupt call-trace big count")
			}
			pos += n1
			e.count = cnt
			e.aggRole = rawdb.CallTraceRole(raw[pos])
			pos++
			firstIdx, n2 := binary.Uvarint(raw[pos:])
			if n2 <= 0 {
				return nil, errors.New("snapshots: corrupt call-trace big firstIdx")
			}
			pos += n2
			chCnt, n3 := binary.Uvarint(raw[pos:])
			if n3 <= 0 {
				return nil, errors.New("snapshots: corrupt call-trace big chunkCount")
			}
			pos += n3
			e.firstChunkIdx = firstIdx
			e.chunkCount = chCnt
			if !s.validChunkRange(e) {
				return nil, errors.New("snapshots: invalid call-trace chunk range")
			}
		default:
			return nil, fmt.Errorf("snapshots: unknown call-trace key tag %d", tag)
		}
		entries[i] = e
	}
	if pos != len(raw) || len(entries) == 0 || entries[0].addr != kd.firstKey {
		return nil, errors.New("snapshots: call-trace key block boundary mismatch")
	}
	return entries, nil
}

func (s *CallTraceSegment) lookupKey(addr common.AccountID) (callTraceKeyEntry, bool, error) {
	if len(s.keyDirs) == 0 {
		return callTraceKeyEntry{}, false, nil
	}
	blockIdx := sort.Search(len(s.keyDirs), func(i int) bool {
		return bytes.Compare(s.keyDirs[i].firstKey[:], addr[:]) > 0
	}) - 1
	if blockIdx < 0 {
		return callTraceKeyEntry{}, false, nil
	}
	entries, err := s.readKeyBlock(blockIdx)
	if err != nil {
		return callTraceKeyEntry{}, false, err
	}
	idx := sort.Search(len(entries), func(i int) bool {
		return bytes.Compare(entries[i].addr[:], addr[:]) >= 0
	})
	if idx < len(entries) && entries[idx].addr == addr {
		return entries[idx], true, nil
	}
	return callTraceKeyEntry{}, false, nil
}

func (s *CallTraceSegment) readPackedPostings(e callTraceKeyEntry) ([]callTracePosting, error) {
	if s.closed.Load() {
		return nil, os.ErrClosed
	}
	if e.packedRawLen == 0 {
		return nil, nil
	}
	raw := make([]byte, 0, int(e.packedRawLen))
	rem := e.packedRawLen
	curOff := e.packedRawOff
	for rem > 0 {
		frameIdx := int(curOff / callTracePackedFrameMax)
		inFrameOff := int(curOff % callTracePackedFrameMax)
		if frameIdx >= len(s.packedFrames) {
			return nil, errors.New("snapshots: call-trace packed frame index out of range")
		}
		pf := s.packedFrames[frameIdx]
		physLen := int(pf.dataLen &^ callTraceStoredRawBit)
		stored := make([]byte, physLen)
		if _, err := s.file.ReadAt(stored, int64(s.header.packedDataOff+pf.dataOff)); err != nil {
			return nil, err
		}
		frameBytes, err := decompressCallTracePayload(stored, pf.dataLen, callTracePackedFrameMax, pf.crc32c)
		if err != nil {
			return nil, err
		}
		if inFrameOff >= len(frameBytes) {
			return nil, errors.New("snapshots: call-trace packed frame offset out of range")
		}
		take := min(len(frameBytes)-inFrameOff, int(rem))
		raw = append(raw, frameBytes[inFrameOff:inFrameOff+take]...)
		curOff += uint64(take)
		rem -= uint64(take)
	}
	return decodePostingRun(raw, int(e.count))
}

func (s *CallTraceSegment) readBigChunk(chunkIdx uint64) ([]callTracePosting, error) {
	if s.closed.Load() {
		return nil, os.ErrClosed
	}
	if chunkIdx >= uint64(len(s.bigChunks)) {
		return nil, errors.New("snapshots: call-trace big chunk index out of range")
	}
	bc := s.bigChunks[chunkIdx]
	physLen := int(bc.dataLen &^ callTraceStoredRawBit)
	stored := make([]byte, physLen)
	if _, err := s.file.ReadAt(stored, int64(s.header.bigChunkDataOff+bc.dataOff)); err != nil {
		return nil, err
	}
	raw, err := decompressCallTracePayload(stored, bc.dataLen, int(bc.rawLen), bc.crc32c)
	if err != nil {
		return nil, err
	}
	if uint64(len(raw)) != uint64(bc.rawLen) {
		return nil, fmt.Errorf("snapshots: call-trace big chunk raw length mismatch %d != %d", len(raw), bc.rawLen)
	}
	return decodePostingRun(raw, int(bc.count))
}

// IterateAddress streams hits for addr inside [fromBlock, toBlock] in ascending
// (!desc) or descending (desc) global txNum order with BigChunk binary-search
// skipping and aggRoleMask pruning.
func (s *CallTraceSegment) IterateAddress(
	ctx context.Context,
	addr common.AccountID,
	fromBlock, toBlock uint64,
	roleFilter rawdb.CallTraceRole,
	desc bool,
	cursorTxNum uint64,
	useCursor bool,
	fn func(rawdb.CallTraceHit) (bool, error),
) (bool, error) {
	if s == nil || s.closed.Load() {
		return false, os.ErrClosed
	}
	if toBlock < fromBlock || toBlock < s.header.fromBlock || fromBlock > s.header.toBlock {
		return true, nil
	}
	if useCursor {
		if !desc && cursorTxNum >= s.header.toTxNum {
			return true, nil
		}
		if desc && cursorTxNum <= s.header.fromTxNum {
			return true, nil
		}
	}

	entry, found, err := s.lookupKey(addr)
	if err != nil {
		return false, err
	}
	if !found {
		return true, nil
	}
	if roleFilter != 0 && entry.aggRole&roleFilter == 0 {
		return true, nil
	}

	tbl, err := s.ensureBlockTxTable()
	if err != nil {
		return false, err
	}
	minRel, maxRel, ok := s.blockRangeRelTxBoundsInTable(tbl, fromBlock, toBlock)
	if !ok {
		return true, nil
	}
	if useCursor {
		if !desc {
			if cursorTxNum >= s.header.fromTxNum {
				cRel := cursorTxNum - s.header.fromTxNum + 1
				if cRel > minRel {
					minRel = cRel
				}
			}
		} else {
			if cursorTxNum <= s.header.toTxNum {
				cRel := cursorTxNum - s.header.fromTxNum - 1
				if cRel < maxRel {
					maxRel = cRel
				}
			}
		}
		if maxRel < minRel {
			return true, nil
		}
	}

	emit := func(p callTracePosting) (bool, error) {
		if p.relTxNum < minRel || p.relTxNum > maxRel {
			return true, nil
		}
		if roleFilter != 0 && p.role&roleFilter == 0 {
			return true, nil
		}
		absTx := s.header.fromTxNum + p.relTxNum
		blk, txIdx, ok := s.resolveTxNumInTable(tbl, absTx)
		if !ok || blk < fromBlock || blk > toBlock {
			return true, nil
		}
		return fn(rawdb.CallTraceHit{
			BlockNum: blk,
			TxIndex:  txIdx,
			TxNum:    absTx,
			Role:     p.role,
		})
	}

	switch entry.tag {
	case callTraceTagInline:
		return emit(callTracePosting{relTxNum: entry.inlineRelTx, role: entry.inlineRole})

	case callTraceTagPacked:
		postings, err := s.readPackedPostings(entry)
		if err != nil {
			return false, err
		}
		if !desc {
			start := sort.Search(len(postings), func(i int) bool { return postings[i].relTxNum >= minRel })
			for i := start; i < len(postings); i++ {
				if postings[i].relTxNum > maxRel {
					break
				}
				cont, err := emit(postings[i])
				if err != nil || !cont {
					return false, err
				}
			}
			return true, nil
		}
		end := sort.Search(len(postings), func(i int) bool { return postings[i].relTxNum > maxRel })
		for i := end - 1; i >= 0; i-- {
			if postings[i].relTxNum < minRel {
				break
			}
			cont, err := emit(postings[i])
			if err != nil || !cont {
				return false, err
			}
		}
		return true, nil

	case callTraceTagBig:
		if !s.validChunkRange(entry) {
			return false, errors.New("snapshots: invalid call-trace chunk range")
		}
		chunks := s.bigChunks[entry.firstChunkIdx : entry.firstChunkIdx+entry.chunkCount]
		// Binary search first and last overlapping chunks.
		firstIdx := sort.Search(len(chunks), func(i int) bool { return chunks[i].lastRelTx >= minRel })
		lastExcl := sort.Search(len(chunks), func(i int) bool { return chunks[i].firstRelTx > maxRel })
		if firstIdx >= lastExcl {
			return true, nil
		}
		if !desc {
			for i := firstIdx; i < lastExcl; i++ {
				if ctx != nil {
					if err := ctx.Err(); err != nil {
						return false, err
					}
				}
				if roleFilter != 0 && chunks[i].aggRole&roleFilter == 0 {
					continue
				}
				postings, err := s.readBigChunk(entry.firstChunkIdx + uint64(i))
				if err != nil {
					return false, err
				}
				start := 0
				if chunks[i].firstRelTx < minRel {
					start = sort.Search(len(postings), func(j int) bool { return postings[j].relTxNum >= minRel })
				}
				for j := start; j < len(postings); j++ {
					if postings[j].relTxNum > maxRel {
						return true, nil
					}
					cont, err := emit(postings[j])
					if err != nil || !cont {
						return false, err
					}
				}
			}
			return true, nil
		}
		for i := lastExcl - 1; i >= firstIdx; i-- {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return false, err
				}
			}
			if roleFilter != 0 && chunks[i].aggRole&roleFilter == 0 {
				continue
			}
			postings, err := s.readBigChunk(entry.firstChunkIdx + uint64(i))
			if err != nil {
				return false, err
			}
			end := len(postings)
			if chunks[i].lastRelTx > maxRel {
				end = sort.Search(len(postings), func(j int) bool { return postings[j].relTxNum > maxRel })
			}
			for j := end - 1; j >= 0; j-- {
				if postings[j].relTxNum < minRel {
					return true, nil
				}
				cont, err := emit(postings[j])
				if err != nil || !cont {
					return false, err
				}
			}
		}
		return true, nil
	}
	return true, nil
}

// ForEachKey streams every sorted AccountID and its aggregate roleMask in this
// segment (used by GTCTRT01 routing builder and CheckCallTraceSegment).
func (s *CallTraceSegment) ForEachKey(fn func(addr common.AccountID, aggRole rawdb.CallTraceRole) error) error {
	if s == nil || s.closed.Load() {
		return os.ErrClosed
	}
	var (
		storedScratch []byte
		rawScratch    []byte
		entriesBuf    []callTraceKeyEntry
	)
	for bi := range s.keyDirs {
		var err error
		entriesBuf, err = s.readKeyBlockInto(bi, &storedScratch, &rawScratch, entriesBuf[:0])
		if err != nil {
			return err
		}
		for _, e := range entriesBuf {
			if err := fn(e.addr, e.aggRole); err != nil {
				return err
			}
		}
	}
	return nil
}

// CheckCallTraceSegment verifies checksum, header, blockTxTable, and all key
// block / posting section integrity for a .cti segment.
func CheckCallTraceSegment(dir string, ref SegmentRef) error {
	abs := filepath.Join(dir, filepath.FromSlash(ref.Path))
	if ref.Checksum != "" {
		if hook := testDuringImmutableFileHashHook; hook != nil {
			hook(abs)
		}
		f, err := os.Open(abs)
		if err != nil {
			return err
		}
		h := sha256.New()
		n, err := io.Copy(h, f)
		closeErr := f.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if ref.Size > 0 && uint64(n) != ref.Size {
			return fmt.Errorf("snapshots: call-trace segment size mismatch %d != %d", n, ref.Size)
		}
		want := "sha256:" + hex.EncodeToString(h.Sum(nil))
		if want != ref.Checksum {
			return fmt.Errorf("snapshots: call-trace segment checksum mismatch %s != %s", want, ref.Checksum)
		}
	}
	seg, err := OpenCallTraceSegment(dir, ref)
	if err != nil {
		return err
	}
	defer seg.Close()
	// Verify every key block CRC and ordering.
	var prev common.AccountID
	seen := uint64(0)
	cursor := ctiKeyCursor{seg: seg, cachedFrameIdx: -1}
	var scratch []callTracePosting
	var postings uint64
	for i := range seg.keyDirs {
		entries, err := seg.readKeyBlock(i)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if seen > 0 && bytes.Compare(prev[:], e.addr[:]) >= 0 {
				return errors.New("snapshots: call-trace segment keys out of order")
			}
			prev = e.addr
			seen++
			var count uint64
			if err := cursor.streamPostings(nil, e, &scratch, func(p []callTracePosting) error { count += uint64(len(p)); return nil }); err != nil {
				return err
			}
			if count != e.count {
				return errors.New("snapshots: call-trace posting count mismatch")
			}
			postings += count
		}
	}
	if postings != seg.header.postingCount {
		return errors.New("snapshots: call-trace segment posting count mismatch")
	}
	if seen != seg.header.keyCount {
		return fmt.Errorf("snapshots: call-trace key count %d != header %d", seen, seg.header.keyCount)
	}
	return nil
}

// ── Streaming k-way compaction/merge of consecutive .cti segments ────────────

type ctiKeyCursor struct {
	seg              *CallTraceSegment
	segIdx           int
	blockIdx         int
	entries          []callTraceKeyEntry
	entryIdx         int
	txBaseDiff       uint64 // seg.fromTxNum - mergedFromTxNum
	inlineBuf        [1]callTracePosting
	storedScratch    []byte
	rawScratch       []byte
	packedRawScratch []byte
	cachedFrameIdx   int // -1 = none
	cachedFrameBuf   []byte
	cachedFrameBytes []byte
}

func (c *ctiKeyCursor) current() (callTraceKeyEntry, bool) {
	if c.entryIdx >= len(c.entries) {
		return callTraceKeyEntry{}, false
	}
	return c.entries[c.entryIdx], true
}

func (c *ctiKeyCursor) advance() error {
	c.entryIdx++
	for c.entryIdx >= len(c.entries) {
		c.blockIdx++
		if c.blockIdx >= len(c.seg.keyDirs) {
			c.entries = c.entries[:0]
			return nil
		}
		entries, err := c.seg.readKeyBlockInto(c.blockIdx, &c.storedScratch, &c.rawScratch, c.entries[:0])
		if err != nil {
			return err
		}
		c.entries = entries
		c.entryIdx = 0
	}
	return nil
}

func (c *ctiKeyCursor) loadPackedFrame(frameIdx int) ([]byte, error) {
	if c.seg.closed.Load() {
		return nil, os.ErrClosed
	}
	if c.cachedFrameIdx == frameIdx {
		return c.cachedFrameBytes, nil
	}
	if frameIdx < 0 || frameIdx >= len(c.seg.packedFrames) {
		return nil, errors.New("snapshots: call-trace packed frame index out of range")
	}
	pf := c.seg.packedFrames[frameIdx]
	physLen := int(pf.dataLen &^ callTraceStoredRawBit)
	var stored []byte
	if cap(c.storedScratch) >= physLen {
		stored = c.storedScratch[:physLen]
	} else {
		stored = make([]byte, physLen)
	}
	if _, err := c.seg.file.ReadAt(stored, int64(c.seg.header.packedDataOff+pf.dataOff)); err != nil {
		return nil, err
	}
	if cap(stored) <= 4<<20 {
		c.storedScratch = stored
	} else {
		c.storedScratch = nil
	}
	// Invalidate cache before decompressing into cachedFrameBuf in case decode/CRC fails.
	c.cachedFrameIdx = -1
	c.cachedFrameBytes = nil
	frameBytes, err := decompressCallTracePayloadInto(stored, pf.dataLen, callTracePackedFrameMax, pf.crc32c, &c.cachedFrameBuf, true)
	if err != nil {
		if cap(c.cachedFrameBuf) > 4<<20 {
			c.cachedFrameBuf = nil
		}
		return nil, err
	}
	if len(frameBytes) > callTracePackedFrameMax {
		c.cachedFrameBuf = nil
		return nil, fmt.Errorf("snapshots: call-trace packed frame length %d exceeds max %d", len(frameBytes), callTracePackedFrameMax)
	}
	if cap(c.cachedFrameBuf) > 4<<20 {
		// Copy into an exact-sized slice before dropping an oversized scratch backing.
		frameBytes = append([]byte(nil), frameBytes...)
		c.cachedFrameBuf = nil
	}
	c.cachedFrameIdx = frameIdx
	c.cachedFrameBytes = frameBytes
	return frameBytes, nil
}

func (c *ctiKeyCursor) readPackedPostingsInto(e callTraceKeyEntry, dst []callTracePosting) ([]callTracePosting, error) {
	if e.packedRawLen == 0 {
		return dst, nil
	}
	if e.packedRawLen > uint64(math.MaxInt) || e.count > uint64(math.MaxInt) {
		return nil, errors.New("snapshots: call-trace packed posting length overflows int")
	}
	endOff := e.packedRawOff + e.packedRawLen - 1
	if endOff < e.packedRawOff {
		return nil, errors.New("snapshots: call-trace packed offset overflow")
	}
	firstFrameU := e.packedRawOff / callTracePackedFrameMax
	lastFrameU := endOff / callTracePackedFrameMax
	if firstFrameU >= uint64(len(c.seg.packedFrames)) || lastFrameU >= uint64(len(c.seg.packedFrames)) {
		return nil, errors.New("snapshots: call-trace packed frame index out of range")
	}
	if firstFrameU == lastFrameU {
		frameBytes, err := c.loadPackedFrame(int(firstFrameU))
		if err != nil {
			return nil, err
		}
		inFrameOff := int(e.packedRawOff % callTracePackedFrameMax)
		if inFrameOff >= len(frameBytes) || len(frameBytes)-inFrameOff < int(e.packedRawLen) {
			return nil, errors.New("snapshots: call-trace packed frame offset out of range")
		}
		return appendDecodedPostingRun(dst, frameBytes[inFrameOff:inFrameOff+int(e.packedRawLen)], int(e.count), c.txBaseDiff)
	}

	raw := c.packedRawScratch[:0]
	if cap(raw) < int(e.packedRawLen) {
		raw = make([]byte, 0, int(e.packedRawLen))
	}
	rem := e.packedRawLen
	curOff := e.packedRawOff
	for rem > 0 {
		frameU := curOff / callTracePackedFrameMax
		if frameU >= uint64(len(c.seg.packedFrames)) {
			return nil, errors.New("snapshots: call-trace packed frame index out of range")
		}
		frameBytes, err := c.loadPackedFrame(int(frameU))
		if err != nil {
			return nil, err
		}
		inFrameOff := int(curOff % callTracePackedFrameMax)
		if inFrameOff >= len(frameBytes) {
			return nil, errors.New("snapshots: call-trace packed frame offset out of range")
		}
		take := min(len(frameBytes)-inFrameOff, int(rem))
		raw = append(raw, frameBytes[inFrameOff:inFrameOff+take]...)
		curOff += uint64(take)
		rem -= uint64(take)
	}
	if cap(raw) <= 4<<20 {
		c.packedRawScratch = raw
	} else {
		c.packedRawScratch = nil
	}
	return appendDecodedPostingRun(dst, raw, int(e.count), c.txBaseDiff)
}

func (c *ctiKeyCursor) readBigChunkInto(chunkIdx uint64, dst []callTracePosting) ([]callTracePosting, error) {
	if c.seg.closed.Load() {
		return nil, os.ErrClosed
	}
	if chunkIdx >= uint64(len(c.seg.bigChunks)) {
		return nil, errors.New("snapshots: call-trace big chunk index out of range")
	}
	bc := c.seg.bigChunks[chunkIdx]
	physLen := int(bc.dataLen &^ callTraceStoredRawBit)
	var stored []byte
	if cap(c.storedScratch) >= physLen {
		stored = c.storedScratch[:physLen]
	} else {
		stored = make([]byte, physLen)
	}
	if _, err := c.seg.file.ReadAt(stored, int64(c.seg.header.bigChunkDataOff+bc.dataOff)); err != nil {
		return nil, err
	}
	if cap(stored) <= 4<<20 {
		c.storedScratch = stored
	} else {
		c.storedScratch = nil
	}
	raw, err := decompressCallTracePayloadInto(stored, bc.dataLen, int(bc.rawLen), bc.crc32c, &c.rawScratch, false)
	if err != nil {
		if cap(c.rawScratch) > 4<<20 {
			c.rawScratch = nil
		}
		return nil, err
	}
	if cap(c.rawScratch) > 4<<20 {
		c.rawScratch = nil
	}
	if uint64(len(raw)) != uint64(bc.rawLen) {
		return nil, fmt.Errorf("snapshots: call-trace big chunk raw length mismatch %d != %d", len(raw), bc.rawLen)
	}
	return appendDecodedPostingRun(dst, raw, int(bc.count), c.txBaseDiff)
}

// streamPostings lends each chunk to emit only until emit returns. Callers
// must consume or copy it synchronously before the next buffer reuse.
func (c *ctiKeyCursor) streamPostings(ctx context.Context, e callTraceKeyEntry, chunkBuf *[]callTracePosting, emit func([]callTracePosting) error) error {
	shift := c.txBaseDiff
	switch e.tag {
	case callTraceTagInline:
		if math.MaxUint64-e.inlineRelTx < shift {
			return errors.New("snapshots: call-trace shifted relTxNum overflow")
		}
		c.inlineBuf[0] = callTracePosting{relTxNum: e.inlineRelTx + shift, role: e.inlineRole}
		return emit(c.inlineBuf[:])
	case callTraceTagPacked:
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		buf, err := c.readPackedPostingsInto(e, (*chunkBuf)[:0])
		if err != nil {
			return err
		}
		if cap(buf) <= callTraceBigChunkRows {
			*chunkBuf = buf[:0]
		} else {
			*chunkBuf = nil
		}
		return emit(buf)
	case callTraceTagBig:
		if e.firstChunkIdx > uint64(len(c.seg.bigChunks)) || e.chunkCount > uint64(len(c.seg.bigChunks))-e.firstChunkIdx {
			return errors.New("snapshots: call-trace big chunk index out of range")
		}
		for ci := uint64(0); ci < e.chunkCount; ci++ {
			if ctx != nil {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			buf, err := c.readBigChunkInto(e.firstChunkIdx+ci, (*chunkBuf)[:0])
			if err != nil {
				return err
			}
			if err := emit(buf); err != nil {
				return err
			}
			if cap(buf) <= callTraceBigChunkRows {
				*chunkBuf = buf[:0]
			} else {
				*chunkBuf = nil
			}
		}
		return nil
	default:
		return fmt.Errorf("snapshots: unknown tag %d in merge", e.tag)
	}
}

type ctiCursorHeap []*ctiKeyCursor

func (h ctiCursorHeap) Len() int { return len(h) }
func (h ctiCursorHeap) Less(i, j int) bool {
	ei, _ := h[i].current()
	ej, _ := h[j].current()
	if cmp := bytes.Compare(ei.addr[:], ej.addr[:]); cmp != 0 {
		return cmp < 0
	}
	return h[i].segIdx < h[j].segIdx
}
func (h ctiCursorHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *ctiCursorHeap) Push(x any)   { *h = append(*h, x.(*ctiKeyCursor)) }
func (h *ctiCursorHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// MergeCallTraceSegments performs a bounded-memory streaming k-way merge of
// contiguous sorted .cti source segments into a single compacted .cti segment.
func MergeCallTraceSegments(ctx context.Context, dir string, sources []SegmentRef) (SegmentRef, error) {
	return MergeCallTraceSegmentsWithWorkers(ctx, dir, sources, 1)
}

// MergeCallTraceSegmentsWithWorkers performs a bounded-memory streaming k-way
// merge of contiguous sorted .cti source segments using up to cpuWorkers for
// BigChunk Zstd compression, keeping per-address posting buffers bounded to
// callTraceBigChunkRows (4096 postings = 64 KiB) even for hot contracts.
func MergeCallTraceSegmentsWithWorkers(ctx context.Context, dir string, sources []SegmentRef, cpuWorkers int) (SegmentRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return SegmentRef{}, err
	}
	if len(sources) < 2 {
		return SegmentRef{}, errors.New("snapshots: MergeCallTraceSegments requires at least 2 sources")
	}
	segs := make([]*CallTraceSegment, 0, len(sources))
	defer func() {
		for _, s := range segs {
			_ = s.Close()
		}
	}()

	var (
		totalBlocks    uint64
		totalSteps     uint64
		precompileMask uint64
		mergedFromBlk  uint64
		mergedToBlk    uint64
		mergedFromTx   uint64
		mergedToTx     uint64
		sourceHash     common.Hash
	)
	for i, ref := range sources {
		if err := ctx.Err(); err != nil {
			return SegmentRef{}, err
		}
		if i > 0 && ref.FromTxNum != sources[i-1].ToTxNum+1 {
			return SegmentRef{}, fmt.Errorf("snapshots: non-contiguous call-trace merge [%d..%d] -> [%d..%d]",
				sources[i-1].FromTxNum, sources[i-1].ToTxNum, ref.FromTxNum, ref.ToTxNum)
		}
		seg, err := OpenCallTraceSegment(dir, ref)
		if err != nil {
			return SegmentRef{}, err
		}
		segs = append(segs, seg)
		if i == 0 {
			mergedFromBlk = seg.header.fromBlock
			mergedFromTx = seg.header.fromTxNum
		}
		mergedToBlk = seg.header.toBlock
		if seg.header.toTxNum > mergedToTx {
			mergedToTx = seg.header.toTxNum
		}
		precompileMask |= seg.header.precompilePresenceMask
		segBlocks := seg.header.toBlock - seg.header.fromBlock + 1
		if math.MaxUint64-totalBlocks < segBlocks {
			return SegmentRef{}, errors.New("snapshots: call-trace merge totalBlocks overflow")
		}
		totalBlocks += segBlocks
		totalSteps += ref.effectiveAggregationSteps()
		if i == len(sources)-1 && ref.SourceBlockHash != "" {
			h, err := parseEventSourceBlockHash(ref.SourceBlockHash)
			if err != nil {
				return SegmentRef{}, err
			}
			sourceHash = h
		}
	}

	encodedBlockTx, err := encodeBlockTxTableFromSegments(mergedFromTx, totalBlocks, segs)
	if err != nil {
		return SegmentRef{}, err
	}
	var h ctiCursorHeap
	for i, seg := range segs {
		if seg.header.fromTxNum < mergedFromTx {
			return SegmentRef{}, fmt.Errorf("snapshots: call-trace merge non-monotonic fromTxNum %d < %d", seg.header.fromTxNum, mergedFromTx)
		}
		cur := &ctiKeyCursor{
			seg:            seg,
			segIdx:         i,
			blockIdx:       -1,
			txBaseDiff:     seg.header.fromTxNum - mergedFromTx,
			cachedFrameIdx: -1,
		}
		if err := cur.advance(); err != nil {
			return SegmentRef{}, err
		}
		if _, ok := cur.current(); ok {
			h = append(h, cur)
		}
	}
	heap.Init(&h)

	builder, err := newCallTraceSegmentBuilderWithWorkers(ctx, dir, mergedFromBlk, mergedToBlk, mergedFromTx, mergedToTx, precompileMask, sourceHash, totalSteps, nil, cpuWorkers)
	if err != nil {
		return SegmentRef{}, err
	}
	builder.preEncodedBlockTx = encodedBlockTx
	defer builder.close()

	var (
		chunkBuf   []callTracePosting
		mergedKeys uint64
	)
	for len(h) > 0 {
		if mergedKeys&255 == 0 {
			if err := yieldForForegroundContext(ctx); err != nil {
				return SegmentRef{}, err
			}
		} else if err := ctx.Err(); err != nil {
			return SegmentRef{}, err
		}
		mergedKeys++

		first := heap.Pop(&h).(*ctiKeyCursor)
		e0, _ := first.current()
		target := e0.addr

		if err := builder.beginKey(target); err != nil {
			return SegmentRef{}, err
		}
		if err := first.streamPostings(ctx, e0, &chunkBuf, func(chunk []callTracePosting) error {
			return builder.appendKeyPostings(ctx, chunk)
		}); err != nil {
			return SegmentRef{}, err
		}
		if err := first.advance(); err != nil {
			return SegmentRef{}, err
		}
		if _, ok := first.current(); ok {
			heap.Push(&h, first)
		}

		for len(h) > 0 {
			top := h[0]
			et, _ := top.current()
			if et.addr != target {
				break
			}
			heap.Pop(&h)
			if err := top.streamPostings(ctx, et, &chunkBuf, func(chunk []callTracePosting) error {
				return builder.appendKeyPostings(ctx, chunk)
			}); err != nil {
				return SegmentRef{}, err
			}
			if err := top.advance(); err != nil {
				return SegmentRef{}, err
			}
			if _, ok := top.current(); ok {
				heap.Push(&h, top)
			}
		}
		if err := builder.endKey(ctx); err != nil {
			return SegmentRef{}, err
		}
	}
	return builder.finish(ctx)
}

func installCallTraceOutput(ctx context.Context, dir string, ref SegmentRef, tmp string) (SegmentRef, error) {
	scope := newPendingOutputScope(dir)
	defer scope.Release()
	if _, err := installImmutableSnapshotFile(dir, ref.Path, tmp, ref.Size, ref.Checksum, scope); err != nil {
		created := scope.ReleaseForCleanup()
		queueOrReclaimUnreferencedBuiltOutputs(ctx, dir, nil, created...)
		return SegmentRef{}, err
	}
	handoffPendingOutputsToContext(ctx, dir, scope, ref)
	return ref, nil
}

func (s *CallTraceSegment) validChunkRange(e callTraceKeyEntry) bool {
	return e.chunkCount > 0 && e.firstChunkIdx <= uint64(len(s.bigChunks)) && e.chunkCount <= uint64(len(s.bigChunks))-e.firstChunkIdx
}
