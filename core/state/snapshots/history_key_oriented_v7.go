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
	"sort"
	"sync"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

const (
	stateDomainChangeBinaryAccessorV7HeaderSize    = uint64(120)
	stateDomainChangeBinaryAccessorV7FramePostings = uint32(128)
	stateDomainChangeBinaryAccessorV7FrameDirSize  = uint64(24)
	stateDomainChangeBinaryAccessorV7Single        = byte(0)
	stateDomainChangeBinaryAccessorV7Framed        = byte(1)
	stateDomainChangeBinaryAccessorV7SingleReadMax = int(stateDomainChangeBinaryAccessorV7FramePostings)*3*binary.MaxVarintLen64 + 4
)

type stateDomainChangeBinaryAccessorV7SingleReadBuffer [stateDomainChangeBinaryAccessorV7SingleReadMax]byte

var stateDomainChangeBinaryAccessorV7SingleReadBufferPool = sync.Pool{
	New: func() any { return new(stateDomainChangeBinaryAccessorV7SingleReadBuffer) },
}

type stateDomainChangeBinaryAccessorV7Frame struct {
	firstTx uint64
	dataOff uint32
	dataLen uint32
	count   uint16
	crc     uint32
}

type stateDomainChangeBinaryAccessorV7PostingDirectory struct {
	base       uint64
	frameCount uint64
	prefixLen  uint64
	dataStart  uint64
	single     bool
}

func decodeStateDomainChangeBinaryAccessorV7Header(r io.ReaderAt, fileSize uint64) (stateDomainChangeBinaryAccessorV6Header, error) {
	if h, ok, err := cachedHistoryFramedHeader(r, fileSize); ok || err != nil {
		return h, err
	}
	if fileSize > math.MaxInt64 {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: accessor size exceeds int64")
	}
	if fileSize < stateDomainChangeBinaryAccessorV7HeaderSize {
		return stateDomainChangeBinaryAccessorV6Header{}, io.ErrUnexpectedEOF
	}
	var raw [stateDomainChangeBinaryAccessorV7HeaderSize]byte
	if _, err := r.ReadAt(raw[:], 0); err != nil {
		return stateDomainChangeBinaryAccessorV6Header{}, err
	}
	if !bytes.Equal(raw[:8], stateDomainChangeBinaryAccessorMagic[:]) || !isStateDomainChangeFramedAccessor(binary.BigEndian.Uint32(raw[8:12])) {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: invalid state-domain-change V7 accessor magic/version")
	}
	if binary.BigEndian.Uint32(raw[36:40]) != stateDomainChangeBinaryAccessorV6BlockKeys || binary.BigEndian.Uint32(raw[112:116]) != stateDomainChangeAccessorHeaderCRC(raw[:], binary.BigEndian.Uint32(raw[8:12])) || binary.BigEndian.Uint32(raw[8:12]) == stateDomainChangeBinaryVersionV7 && !bytes.Equal(raw[116:120], []byte{0, 0, 0, 0}) {
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: invalid state-domain-change V7 accessor header")
	}
	h := stateDomainChangeBinaryAccessorV6Header{
		version: binary.BigEndian.Uint32(raw[8:12]), headerSize: stateDomainChangeBinaryAccessorV7HeaderSize,
		fromTxNum: binary.BigEndian.Uint64(raw[12:20]), toTxNum: binary.BigEndian.Uint64(raw[20:28]),
		recordCount: binary.BigEndian.Uint64(raw[28:36]), keyCount: binary.BigEndian.Uint64(raw[40:48]),
		blockCount: binary.BigEndian.Uint64(raw[48:56]), blockDirLen: binary.BigEndian.Uint64(raw[56:64]),
		keyDataLen: binary.BigEndian.Uint64(raw[64:72]), postingLen: binary.BigEndian.Uint64(raw[104:112]),
	}
	copy(h.dictionaryDigest[:], raw[72:104])
	if isHistoryInlineAccessor(h.version) {
		h.sparseLen = uint64(binary.BigEndian.Uint32(raw[116:120]))
		if h.fromTxNum > h.toTxNum || h.sparseLen > historyAccessorDirectoryReadLimit || h.sparseLen > h.blockDirLen || h.sparseLen != 0 && (h.sparseLen < 8 || h.blockCount <= historyAccessorSparseStride) {
			return h, errors.New("snapshots: invalid V8 sparse directory header")
		}
	}
	if h.recordCount > math.MaxUint32 || h.keyCount > math.MaxUint32 || h.blockCount != ceilDiv(h.keyCount, stateDomainChangeBinaryAccessorV6BlockKeys) || h.blockCount > math.MaxUint64/8 || h.blockDirLen-h.sparseLen < h.blockCount*8 {
		return h, errors.New("snapshots: invalid state-domain-change V7 accessor counts")
	}
	total, overflow := checkedAdd(h.headerSize, h.blockDirLen)
	if !overflow {
		total, overflow = checkedAdd(total, h.keyDataLen)
	}
	if !overflow {
		total, overflow = checkedAdd(total, h.postingLen)
	}
	if !overflow && isHistoryOffsetAccessor(h.version) {
		prefixSize := fileSize
		if isHistoryTxAccessor(h.version) {
			var err error
			h.txRuns, err = decodeHistoryTxFooter(r, fileSize, h)
			if err != nil {
				return h, err
			}
			prefixSize = h.txRuns.prefix
		}
		if h.version == stateDomainChangeBinaryAccessorVersionV10 || h.txRuns != nil && h.txRuns.owners {
			var err error
			h.owners, err = decodeHistoryOwnerFooter(r, prefixSize)
			if err != nil {
				return h, err
			}
			if h.owners.count > h.keyCount {
				return h, errors.New("snapshots: owner count exceeds key count")
			}
			prefixSize = h.owners.prefixSize
		}
		if err := decodeHistoryOffsetFooter(r, prefixSize, total, &h); err != nil {
			return h, err
		}
		total = fileSize
	}
	if overflow || total != fileSize {
		return h, errors.New("snapshots: invalid state-domain-change V7 accessor length")
	}
	rememberHistoryFramedHeader(r, fileSize, h)
	return h, nil
}

func decodeStateDomainChangeBinaryAccessorKeyHeader(r io.ReaderAt, fileSize uint64) (stateDomainChangeBinaryAccessorV6Header, error) {
	var raw [12]byte
	if _, err := r.ReadAt(raw[:], 0); err != nil {
		return stateDomainChangeBinaryAccessorV6Header{}, err
	}
	switch binary.BigEndian.Uint32(raw[8:12]) {
	case stateDomainChangeBinaryVersionV6:
		return decodeStateDomainChangeBinaryAccessorV6Header(r, fileSize)
	case stateDomainChangeBinaryVersionV7, stateDomainChangeBinaryAccessorVersionV8, stateDomainChangeBinaryAccessorVersionV9, stateDomainChangeBinaryAccessorVersionV10, stateDomainChangeBinaryAccessorVersionV11, stateDomainChangeBinaryAccessorVersionV12:
		return decodeStateDomainChangeBinaryAccessorV7Header(r, fileSize)
	case stateDomainChangeBinaryAccessorVersionV13:
		return decodeStateDomainChangeBinaryAccessorV13Header(r, fileSize)
	default:
		return stateDomainChangeBinaryAccessorV6Header{}, errors.New("snapshots: unsupported key-oriented accessor version")
	}
}

func stateDomainChangeBinaryAccessorV7Lookup(r io.ReaderAt, fileSize uint64, lookup []byte) (stateDomainChangeBinaryAccessorV6Header, stateDomainChangeBinaryAccessorV6Record, bool, error) {
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(r, fileSize)
	if err != nil {
		return h, stateDomainChangeBinaryAccessorV6Record{}, false, err
	}
	block, blockIndex, ok, err := findHistoryAccessorKeyBlock(r, h, lookup)
	if err != nil || !ok {
		return h, stateDomainChangeBinaryAccessorV6Record{}, false, err
	}

	records, err := stateDomainChangeBinaryAccessorV6ReadBlock(r, fileSize, h, block, uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys))
	if err != nil {
		return h, stateDomainChangeBinaryAccessorV6Record{}, false, err
	}
	pos := sort.Search(len(records), func(i int) bool { return bytes.Compare(records[i].key, lookup) >= 0 })
	if pos == len(records) || !bytes.Equal(records[pos].key, lookup) {
		return h, stateDomainChangeBinaryAccessorV6Record{}, false, nil
	}
	return h, records[pos], true, nil
}

func encodeStateDomainChangeBinaryAccessorV7PostingList(fromTxNum uint64, postings []stateDomainChangeBinaryAccessorV6Posting) ([]byte, error) {
	return encodeStateDomainChangeBinaryAccessorPostingListVersion(fromTxNum, postings, stateDomainChangeBinaryVersionV7)
}

func encodeStateDomainChangeBinaryAccessorPostingListVersion(fromTxNum uint64, postings []stateDomainChangeBinaryAccessorV6Posting, version uint32) ([]byte, error) {
	if len(postings) == 0 {
		return nil, errors.New("snapshots: empty V7 accessor posting list")
	}
	frames := make([][]byte, 0, ceilDiv(uint64(len(postings)), uint64(stateDomainChangeBinaryAccessorV7FramePostings)))
	firstTx := make([]uint64, 0, cap(frames))
	counts := make([]uint16, 0, cap(frames))
	for start := 0; start < len(postings); start += int(stateDomainChangeBinaryAccessorV7FramePostings) {
		end := min(start+int(stateDomainChangeBinaryAccessorV7FramePostings), len(postings))
		var encoded []byte
		var previous stateDomainChangeBinaryAccessorV6Posting
		for i := start; i < end; i++ {
			posting := postings[i]
			if posting.txNum < fromTxNum || posting.offset > stateDomainChangeBinaryAccessorV5MaxOffset || i > start && (posting.txNum < previous.txNum || posting.offset <= previous.offset || posting.recordIndex <= previous.recordIndex) {
				return nil, errors.New("snapshots: invalid V7 accessor posting order")
			}
			if i == start {
				if !isHistoryTxAccessor(version) {
					encoded = binary.AppendUvarint(encoded, posting.txNum-fromTxNum)
				}
				if !isHistoryOffsetAccessor(version) {
					encoded = binary.AppendUvarint(encoded, posting.offset)
				}
				encoded = binary.AppendUvarint(encoded, uint64(posting.recordIndex))
			} else {
				if !isHistoryTxAccessor(version) {
					encoded = binary.AppendUvarint(encoded, posting.txNum-previous.txNum)
				}
				if !isHistoryOffsetAccessor(version) {
					encoded = binary.AppendUvarint(encoded, posting.offset-previous.offset)
				}
				encoded = binary.AppendUvarint(encoded, uint64(posting.recordIndex-previous.recordIndex))
			}
			previous = posting
		}
		frames = append(frames, encoded)
		firstTx = append(firstTx, postings[start].txNum)
		counts = append(counts, uint16(end-start))
	}
	if len(frames) == 1 {
		out := append([]byte{stateDomainChangeBinaryAccessorV7Single}, frames[0]...)
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], crc32.ChecksumIEEE(frames[0]))
		return append(out, sum[:]...), nil
	}
	var out []byte
	out = append(out, stateDomainChangeBinaryAccessorV7Framed)
	out = binary.AppendUvarint(out, uint64(len(frames)))
	directoryStart := len(out)
	directoryBytes := len(frames) * int(stateDomainChangeBinaryAccessorV7FrameDirSize)
	out = append(out, make([]byte, directoryBytes)...)
	for i, frame := range frames {
		if len(out) > math.MaxUint32 || len(frame) > math.MaxUint32 {
			return nil, errors.New("snapshots: V7 accessor posting list exceeds uint32 offsets")
		}
		dir := out[directoryStart+i*int(stateDomainChangeBinaryAccessorV7FrameDirSize):]
		binary.BigEndian.PutUint64(dir[0:8], firstTx[i])
		binary.BigEndian.PutUint32(dir[8:12], uint32(len(out)))
		binary.BigEndian.PutUint32(dir[12:16], uint32(len(frame)))
		binary.BigEndian.PutUint16(dir[16:18], counts[i])
		binary.BigEndian.PutUint32(dir[20:24], crc32.ChecksumIEEE(frame))
		out = append(out, frame...)
	}
	return out, nil
}

// writeStateDomainChangeBinaryAccessorV7PostingFrames publishes one key's
// already encoded frames from bounded scratch storage. Only the small frame
// directory remains resident even for an exceptionally hot key.
func writeStateDomainChangeBinaryAccessorV7PostingFrames(dst io.Writer, scratch *historyPostingScratch, frames []stateDomainChangeBinaryAccessorV7Frame) (uint64, uint32, error) {
	if dst == nil || scratch == nil || len(frames) == 0 {
		return 0, 0, errors.New("snapshots: invalid V7 posting frame writer")
	}
	var count uint64
	var dataLen uint64
	for i, frame := range frames {
		if frame.count == 0 || frame.dataLen == 0 || uint64(frame.dataOff) != dataLen || i > 0 && frame.firstTx < frames[i-1].firstTx {
			return 0, 0, errors.New("snapshots: invalid V7 posting scratch frames")
		}
		count += uint64(frame.count)
		dataLen += uint64(frame.dataLen)
	}
	if count > math.MaxUint32 {
		return 0, 0, errors.New("snapshots: V7 key posting count exceeds uint32")
	}
	if dataLen != scratch.size {
		return 0, 0, errors.New("snapshots: V7 posting scratch length mismatch")
	}
	if len(frames) == 1 {
		if _, err := dst.Write([]byte{stateDomainChangeBinaryAccessorV7Single}); err != nil {
			return 0, 0, err
		}
		if _, err := scratch.WriteTo(dst); err != nil {
			return 0, 0, err
		}
		var sum [4]byte
		binary.BigEndian.PutUint32(sum[:], frames[0].crc)
		if _, err := dst.Write(sum[:]); err != nil {
			return 0, 0, err
		}
		return 1 + dataLen + 4, uint32(count), nil
	}
	var prefix []byte
	prefix = append(prefix, stateDomainChangeBinaryAccessorV7Framed)
	prefix = binary.AppendUvarint(prefix, uint64(len(frames)))
	directoryStart := len(prefix)
	prefix = append(prefix, make([]byte, len(frames)*int(stateDomainChangeBinaryAccessorV7FrameDirSize))...)
	dataStart := uint64(len(prefix))
	if dataStart+dataLen > math.MaxUint32 {
		return 0, 0, errors.New("snapshots: V7 key posting stream exceeds uint32")
	}
	for i, frame := range frames {
		dir := prefix[directoryStart+i*int(stateDomainChangeBinaryAccessorV7FrameDirSize):]
		binary.BigEndian.PutUint64(dir[0:8], frame.firstTx)
		binary.BigEndian.PutUint32(dir[8:12], uint32(dataStart+uint64(frame.dataOff)))
		binary.BigEndian.PutUint32(dir[12:16], frame.dataLen)
		binary.BigEndian.PutUint16(dir[16:18], frame.count)
		binary.BigEndian.PutUint32(dir[20:24], frame.crc)
	}
	if _, err := dst.Write(prefix); err != nil {
		return 0, 0, err
	}
	if _, err := scratch.WriteTo(dst); err != nil {
		return 0, 0, err
	}
	return dataStart + dataLen, uint32(count), nil
}

func decodeStateDomainChangeBinaryAccessorV7Frame(raw []byte, fromTxNum uint64, count uint16) ([]stateDomainChangeBinaryAccessorV6Posting, error) {
	return decodeStateDomainChangeBinaryAccessorFrameVersion(raw, fromTxNum, count, stateDomainChangeBinaryVersionV7)
}

func decodeStateDomainChangeBinaryAccessorFrameVersion(raw []byte, fromTxNum uint64, count uint16, version uint32) ([]stateDomainChangeBinaryAccessorV6Posting, error) {
	postings := make([]stateDomainChangeBinaryAccessorV6Posting, 0, count)
	pos := 0
	read := func() (uint64, error) {
		if pos >= len(raw) {
			return 0, io.ErrUnexpectedEOF
		}
		value, n := binary.Uvarint(raw[pos:])
		if n <= 0 {
			return 0, errors.New("snapshots: invalid V7 accessor posting varint")
		}
		pos += n
		return value, nil
	}
	var previous stateDomainChangeBinaryAccessorV6Posting
	for i := uint16(0); i < count; i++ {
		var a uint64
		var err error
		if !isHistoryTxAccessor(version) {
			a, err = read()
			if err != nil {
				return nil, err
			}
		}
		var b uint64
		if !isHistoryOffsetAccessor(version) {
			b, err = read()
			if err != nil {
				return nil, err
			}
		}
		c, err := read()
		if err != nil {
			return nil, err
		}
		var posting stateDomainChangeBinaryAccessorV6Posting
		if i == 0 {
			if a > math.MaxUint64-fromTxNum || c > math.MaxUint32 {
				return nil, errors.New("snapshots: V7 accessor posting base overflows")
			}
			posting = stateDomainChangeBinaryAccessorV6Posting{txNum: fromTxNum + a, offset: b, recordIndex: uint32(c)}
		} else {
			if previous.txNum > math.MaxUint64-a || previous.offset > math.MaxUint64-b || c > math.MaxUint32-uint64(previous.recordIndex) || !isHistoryOffsetAccessor(version) && b == 0 || c == 0 {
				return nil, errors.New("snapshots: V7 accessor posting delta overflows")
			}
			posting = stateDomainChangeBinaryAccessorV6Posting{txNum: previous.txNum + a, offset: previous.offset + b, recordIndex: previous.recordIndex + uint32(c)}
		}
		if posting.offset > stateDomainChangeBinaryAccessorV5MaxOffset || i > 0 && (posting.txNum < previous.txNum || !isHistoryOffsetAccessor(version) && posting.offset <= previous.offset || posting.recordIndex <= previous.recordIndex) {
			return nil, errors.New("snapshots: invalid V7 accessor posting")
		}
		postings = append(postings, posting)
		previous = posting
	}
	if pos != len(raw) {
		return nil, errors.New("snapshots: V7 accessor posting frame trailing bytes")
	}
	return postings, nil
}

func stateDomainChangeBinaryAccessorV7PostingFrames(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record) ([]stateDomainChangeBinaryAccessorV7Frame, error) {
	if record.inline {
		return []stateDomainChangeBinaryAccessorV7Frame{{firstTx: record.inlinePosting.txNum, count: 1}}, nil
	}
	directory, err := stateDomainChangeBinaryAccessorV7OpenPostingDirectory(r, h, record)
	if err != nil {
		return nil, err
	}
	if directory.single {
		return []stateDomainChangeBinaryAccessorV7Frame{{count: uint16(record.postings), dataOff: 1}}, nil
	}
	frames := make([]stateDomainChangeBinaryAccessorV7Frame, directory.frameCount)
	var total uint64
	var previousTx uint64
	dataEnd := directory.dataStart
	for i := uint64(0); i < directory.frameCount; i++ {
		frame, err := stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(r, h, record, directory, i)
		if err != nil {
			return nil, err
		}
		if uint64(frame.dataOff) != dataEnd || i > 0 && frame.firstTx < previousTx {
			return nil, errors.New("snapshots: invalid V7 accessor posting frame directory")
		}
		frames[i] = frame
		total += uint64(frame.count)
		dataEnd += uint64(frame.dataLen)
		previousTx = frame.firstTx
	}
	if total != uint64(record.postings) {
		return nil, errors.New("snapshots: V7 accessor posting frame count mismatch")
	}
	return frames, nil
}

func stateDomainChangeBinaryAccessorV7OpenPostingDirectory(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record) (stateDomainChangeBinaryAccessorV7PostingDirectory, error) {
	if record.inline {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{frameCount: 1, single: true}, nil
	}
	base := h.headerSize + h.blockDirLen + h.keyDataLen + record.postingOff
	if record.postingOff >= h.postingLen {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: V7 accessor posting offset outside section")
	}
	var marker [1]byte
	if _, err := r.ReadAt(marker[:], int64(base)); err != nil {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, err
	}
	if marker[0] == stateDomainChangeBinaryAccessorV7Single {
		if record.postings > stateDomainChangeBinaryAccessorV7FramePostings {
			return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: oversized V7 single posting frame")
		}
		return stateDomainChangeBinaryAccessorV7PostingDirectory{base: base, frameCount: 1, prefixLen: 1, dataStart: 1, single: true}, nil
	}
	if marker[0] != stateDomainChangeBinaryAccessorV7Framed {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: invalid V7 accessor posting marker")
	}
	reader := io.NewSectionReader(r, int64(base+1), int64(h.postingLen-record.postingOff-1))
	frameCount, err := binary.ReadUvarint(&readerByteReader{r: reader})
	if err != nil || frameCount < 2 || frameCount != ceilDiv(uint64(record.postings), uint64(stateDomainChangeBinaryAccessorV7FramePostings)) || frameCount > math.MaxUint32 {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: invalid V7 accessor posting frame count")
	}
	prefixLen := uint64(1 + uvarintLen(frameCount))
	if frameCount > (h.postingLen-record.postingOff-prefixLen)/stateDomainChangeBinaryAccessorV7FrameDirSize {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: V7 accessor posting directory exceeds section")
	}
	dataStart := prefixLen + frameCount*stateDomainChangeBinaryAccessorV7FrameDirSize
	if dataStart > math.MaxUint32 {
		return stateDomainChangeBinaryAccessorV7PostingDirectory{}, errors.New("snapshots: V7 accessor posting directory is too large")
	}
	return stateDomainChangeBinaryAccessorV7PostingDirectory{base: base, frameCount: frameCount, prefixLen: prefixLen, dataStart: dataStart}, nil
}

func stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, directory stateDomainChangeBinaryAccessorV7PostingDirectory, index uint64) (stateDomainChangeBinaryAccessorV7Frame, error) {
	if record.inline {
		if index != 0 {
			return stateDomainChangeBinaryAccessorV7Frame{}, io.EOF
		}
		return stateDomainChangeBinaryAccessorV7Frame{firstTx: record.inlinePosting.txNum, count: 1}, nil
	}
	if directory.single {
		if index != 0 {
			return stateDomainChangeBinaryAccessorV7Frame{}, io.EOF
		}
		return stateDomainChangeBinaryAccessorV7Frame{count: uint16(record.postings), dataOff: 1}, nil
	}
	if index >= directory.frameCount {
		return stateDomainChangeBinaryAccessorV7Frame{}, io.EOF
	}
	var raw [stateDomainChangeBinaryAccessorV7FrameDirSize]byte
	if _, err := r.ReadAt(raw[:], int64(directory.base+directory.prefixLen+index*stateDomainChangeBinaryAccessorV7FrameDirSize)); err != nil {
		return stateDomainChangeBinaryAccessorV7Frame{}, err
	}
	if raw[18] != 0 || raw[19] != 0 {
		return stateDomainChangeBinaryAccessorV7Frame{}, errors.New("snapshots: non-zero V7 accessor frame reserved bytes")
	}
	frame := stateDomainChangeBinaryAccessorV7Frame{firstTx: binary.BigEndian.Uint64(raw[0:8]), dataOff: binary.BigEndian.Uint32(raw[8:12]), dataLen: binary.BigEndian.Uint32(raw[12:16]), count: binary.BigEndian.Uint16(raw[16:18]), crc: binary.BigEndian.Uint32(raw[20:24])}
	consumed := index * uint64(stateDomainChangeBinaryAccessorV7FramePostings)
	wantCount := min(uint64(stateDomainChangeBinaryAccessorV7FramePostings), uint64(record.postings)-consumed)
	sectionLen := h.postingLen - record.postingOff
	if uint64(frame.count) != wantCount || uint64(frame.dataOff) < directory.dataStart || uint64(frame.dataOff) > sectionLen || uint64(frame.dataLen) > sectionLen-uint64(frame.dataOff) || index == 0 && uint64(frame.dataOff) != directory.dataStart {
		return stateDomainChangeBinaryAccessorV7Frame{}, errors.New("snapshots: invalid V7 accessor posting frame directory")
	}
	return frame, nil
}

type readerByteReader struct{ r io.Reader }

func (r *readerByteReader) ReadByte() (byte, error) {
	var b [1]byte
	_, err := io.ReadFull(r.r, b[:])
	return b[0], err
}

func stateDomainChangeBinaryAccessorV7ReadFrame(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, frame stateDomainChangeBinaryAccessorV7Frame) ([]stateDomainChangeBinaryAccessorV6Posting, error) {
	postings, _, err := stateDomainChangeBinaryAccessorV7ReadFrameWithLength(r, h, record, frame)
	return postings, err
}

// stateDomainChangeBinaryAccessorV7ReadFrameWithLength returns the verified
// postings and the end of this frame relative to the start of its key's
// posting list. Validation uses the latter to prove contiguous key posting
// streams without scanning a single-frame varint payload a second time.
func stateDomainChangeBinaryAccessorV7ReadFrameWithLength(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, frame stateDomainChangeBinaryAccessorV7Frame) ([]stateDomainChangeBinaryAccessorV6Posting, uint64, error) {
	rows, end, err := readHistoryAccessorRawFrame(r, h, record, frame)
	if err == nil && isHistoryOffsetAccessor(h.version) && (!record.inline || isHistoryCompactSingletonAccessor(h.version)) {
		resolver := newHistoryAccessorOffsetResolver(r, h)
		for i := range rows {
			rows[i].offset, err = resolver.Offset(rows[i].recordIndex)
			if err != nil {
				return nil, 0, err
			}
		}
	}
	return rows, end, err
}

func readHistoryAccessorRawFrame(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, frame stateDomainChangeBinaryAccessorV7Frame) ([]stateDomainChangeBinaryAccessorV6Posting, uint64, error) {
	rows, end, err := readHistoryAccessorOrdinalFrame(r, h, record, frame)
	if err == nil && h.txRuns != nil && (!record.inline || isHistoryCompactSingletonAccessor(h.version)) {
		for i := range rows {
			rows[i].txNum, err = h.txRuns.TxNum(rows[i].recordIndex)
			if err != nil {
				return nil, 0, err
			}
		}
	}
	return rows, end, err
}
func readHistoryAccessorOrdinalFrame(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, frame stateDomainChangeBinaryAccessorV7Frame) ([]stateDomainChangeBinaryAccessorV6Posting, uint64, error) {
	if record.inline {
		if !isHistoryInlineAccessor(h.version) || record.postings != 1 || frame.count != 1 {
			return nil, 0, errors.New("snapshots: invalid inline posting frame")
		}
		return []stateDomainChangeBinaryAccessorV6Posting{record.inlinePosting}, 0, nil
	}
	base := h.headerSize + h.blockDirLen + h.keyDataLen + record.postingOff
	if frame.dataOff == 1 { // single frame: decode at most 128 triples, then checksum
		scratch := stateDomainChangeBinaryAccessorV7SingleReadBufferPool.Get().(*stateDomainChangeBinaryAccessorV7SingleReadBuffer)
		defer stateDomainChangeBinaryAccessorV7SingleReadBufferPool.Put(scratch)
		raw, listLength, err := stateDomainChangeBinaryAccessorV7ReadSingleFrameData(r, h, record, frame.count, scratch[:])
		if err != nil {
			return nil, 0, err
		}
		postings, err := decodeStateDomainChangeBinaryAccessorFrameVersion(raw, h.fromTxNum, frame.count, h.version)
		return postings, listLength, err
	}
	raw := make([]byte, frame.dataLen)
	if _, err := r.ReadAt(raw, int64(base+uint64(frame.dataOff))); err != nil {
		return nil, 0, err
	}
	if crc32.ChecksumIEEE(raw) != frame.crc {
		return nil, 0, errors.New("snapshots: V7 accessor posting frame checksum mismatch")
	}
	postings, err := decodeStateDomainChangeBinaryAccessorFrameVersion(raw, h.fromTxNum, frame.count, h.version)
	if err == nil && len(postings) > 0 {
		firstTx := postings[0].txNum
		if h.txRuns != nil {
			firstTx, err = h.txRuns.TxNum(postings[0].recordIndex)
			if err != nil {
				return nil, 0, err
			}
		}
		if firstTx != frame.firstTx {
			return nil, 0, errors.New("snapshots: V7 accessor posting frame first tx mismatch")
		}
	}
	return postings, uint64(frame.dataOff) + uint64(frame.dataLen), err
}

// stateDomainChangeBinaryAccessorV7ReadSingleFrameData reads one complete
// single-frame posting payload with a single bounded ReaderAt operation. The
// layout omits an explicit payload length, but a frame contains at most 128
// triples and every uint64 varint is at most ten bytes, so reading through that
// strict maximum plus the checksum is enough to find the exact end safely.
// Bytes belonging to the following key may be present in the scratch buffer;
// they are never included in either decoding or checksum verification.
func stateDomainChangeBinaryAccessorV7ReadSingleFrameData(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, count uint16, scratch []byte) ([]byte, uint64, error) {
	if count == 0 || uint32(count) != record.postings || uint32(count) > stateDomainChangeBinaryAccessorV7FramePostings {
		return nil, 0, errors.New("snapshots: invalid V7 single posting frame count")
	}
	postingBase := h.headerSize + h.blockDirLen + h.keyDataLen
	if record.postingOff >= h.postingLen {
		return nil, 0, errors.New("snapshots: V7 accessor posting offset outside section")
	}
	start := postingBase + record.postingOff + 1
	sectionEnd := postingBase + h.postingLen
	if start > sectionEnd || sectionEnd-start < 4 {
		return nil, 0, io.ErrUnexpectedEOF
	}
	columns := 3
	if isHistoryOffsetAccessor(h.version) {
		columns = 2
	}
	if isHistoryTxAccessor(h.version) {
		columns = 1
	}
	maxRead := uint64(count)*uint64(columns)*binary.MaxVarintLen64 + 4
	readLen := min(maxRead, sectionEnd-start)
	if uint64(len(scratch)) < readLen {
		return nil, 0, errors.New("snapshots: V7 single posting frame scratch buffer is too small")
	}
	buffer := scratch[:readLen]
	if _, err := r.ReadAt(buffer, int64(start)); err != nil {
		return nil, 0, err
	}
	pos := 0
	for i := uint16(0); i < count; i++ {
		for j := 0; j < columns; j++ {
			if pos >= len(buffer) {
				return nil, 0, io.ErrUnexpectedEOF
			}
			_, n := binary.Uvarint(buffer[pos:])
			if n == 0 {
				return nil, 0, io.ErrUnexpectedEOF
			}
			if n < 0 {
				return nil, 0, errors.New("snapshots: oversized V7 accessor varint")
			}
			pos += n
		}
	}
	if len(buffer)-pos < 4 {
		return nil, 0, io.ErrUnexpectedEOF
	}
	raw := buffer[:pos]
	if binary.BigEndian.Uint32(buffer[pos:pos+4]) != crc32.ChecksumIEEE(raw) {
		return nil, 0, errors.New("snapshots: V7 accessor single frame checksum mismatch")
	}
	return raw, 1 + uint64(pos) + 4, nil
}

type stateDomainChangeBinaryAccessorV7PostingCursor struct {
	r            io.ReaderAt
	size         uint64
	header       stateDomainChangeBinaryAccessorV6Header
	blocks       []stateDomainChangeBinaryAccessorV6Block
	block        int
	records      []stateDomainChangeBinaryAccessorV6Record
	record       int
	frames       []stateDomainChangeBinaryAccessorV7Frame
	frame        int
	postings     []stateDomainChangeBinaryAccessorV6Posting
	posting      int
	previous     []byte
	keys         uint64
	rows         uint64
	finished     bool
	deferOffsets bool
	offsets      *historyAccessorOffsetResolver
	ownerCache   *historyOwnerPageCache
}

func newStateDomainChangeBinaryAccessorV7PostingCursor(r io.ReaderAt, size uint64) (*stateDomainChangeBinaryAccessorV7PostingCursor, error) {
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(r, size)
	if err != nil {
		return nil, err
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(r, h)
	if err != nil {
		return nil, err
	}
	c := &stateDomainChangeBinaryAccessorV7PostingCursor{r: r, size: size, header: h, blocks: blocks}
	if isHistoryOffsetAccessor(h.version) {
		c.offsets = newHistoryAccessorOffsetResolver(r, h)
	}
	if h.owners != nil {
		c.ownerCache = newHistoryOwnerPageCache()
	}
	return c, nil
}

func (c *stateDomainChangeBinaryAccessorV7PostingCursor) Next() (uint32, stateDomainChangeBinaryAccessorV6Posting, bool, error) {
	for {
		if c.posting < len(c.postings) {
			p := c.postings[c.posting]
			c.posting++
			if p.txNum < c.header.fromTxNum || p.txNum > c.header.toTxNum || uint64(p.recordIndex) >= c.header.recordCount {
				return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, errors.New("snapshots: V7 accessor posting outside segment bounds")
			}
			if c.offsets != nil && !c.deferOffsets && (!c.records[c.record-1].inline || isHistoryCompactSingletonAccessor(c.header.version)) {
				var err error
				p.offset, err = c.offsets.Offset(p.recordIndex)
				if err != nil {
					return 0, p, false, err
				}
			}
			c.rows++
			return c.records[c.record-1].keyID, p, true, nil
		}
		if c.frame < len(c.frames) {
			rows, _, err := readHistoryAccessorRawFrame(c.r, c.header, c.records[c.record-1], c.frames[c.frame])
			if err != nil {
				return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, err
			}
			c.frame++
			c.postings, c.posting = rows, 0
			continue
		}
		if c.record < len(c.records) {
			record := c.records[c.record]
			if c.previous != nil && bytes.Compare(c.previous, record.key) >= 0 {
				return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, errors.New("snapshots: V7 accessor dictionary is not sorted")
			}
			frames, err := stateDomainChangeBinaryAccessorV7PostingFrames(c.r, c.header, record)
			if err != nil {
				return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, err
			}
			c.previous = record.key
			c.keys++
			c.record++
			c.frames, c.frame, c.postings, c.posting = frames, 0, nil, 0
			continue
		}
		if c.block >= len(c.blocks) {
			if !c.finished {
				c.finished = true
				if c.keys != c.header.keyCount || c.rows != c.header.recordCount {
					return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, fmt.Errorf("snapshots: V7 accessor counts keys=%d/%d postings=%d/%d", c.keys, c.header.keyCount, c.rows, c.header.recordCount)
				}
			}
			return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, nil
		}
		records, err := stateDomainChangeBinaryAccessorV6ReadBlockWithOwnerCache(c.r, c.size, c.header, c.blocks[c.block], uint32(c.block*stateDomainChangeBinaryAccessorV6BlockKeys), c.ownerCache)
		if err != nil {
			return 0, stateDomainChangeBinaryAccessorV6Posting{}, false, err
		}
		c.block++
		c.records, c.record, c.frames, c.frame, c.postings, c.posting = records, 0, nil, 0, nil, 0
	}
}

func iterateStateDomainChangeBinarySegmentByAccessorV7Record(segment io.ReaderAt, segmentSize uint64, accessor io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error), shared ...*historyAccessorOffsetResolver) error {
	return iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazy(func() (io.ReaderAt, uint64, error) {
		return segment, segmentSize, nil
	}, accessor, h, record, fromTxNum, toTxNum, fn, shared...)
}

func iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazy(openSegment func() (io.ReaderAt, uint64, error), accessor io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error), shared ...*historyAccessorOffsetResolver) error {
	return iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazyWithHydrate(openSegment, accessor, h, record, fromTxNum, toTxNum, true, fn, shared...)
}

func iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazyWithHydrate(openSegment func() (io.ReaderAt, uint64, error), accessor io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record, fromTxNum, toTxNum uint64, hydrateBlock bool, fn func(*rawdb.StateDomainChange) (bool, error), shared ...*historyAccessorOffsetResolver) error {
	var resolver *historyAccessorOffsetResolver
	if isHistoryOffsetAccessor(h.version) {
		if len(shared) > 0 {
			resolver = shared[0]
		}
		if resolver == nil {
			resolver = newHistoryAccessorOffsetResolver(accessor, h)
		}
	}
	// Inline entries already contain the authenticated key tuple. V8-V11 also
	// store full (txNum, offset) inline; V12 stores only the ordinal and
	// prunes via TxBounds before resolving txNum/offset on hit.
	if record.inline {
		p := record.inlinePosting
		if !isHistoryInlineAccessor(h.version) || record.postings != 1 || fromTxNum > toTxNum || uint64(p.recordIndex) >= h.recordCount {
			return errors.New("snapshots: invalid inline posting/range")
		}
		if isHistoryCompactSingletonAccessor(h.version) {
			if resolver == nil || h.txRuns == nil {
				return errors.New("snapshots: V12 inline singleton missing offset/tx resolver")
			}
			ordinalFrom, ordinalTo, err := resolver.TxBounds(fromTxNum, toTxNum)
			if err != nil {
				return err
			}
			if uint64(p.recordIndex) < ordinalFrom || uint64(p.recordIndex) >= ordinalTo {
				return nil
			}
			p.txNum, err = h.txRuns.TxNum(p.recordIndex)
			if err != nil {
				return err
			}
			p.offset, err = resolver.Offset(p.recordIndex)
			if err != nil {
				return err
			}
		} else {
			if p.txNum < h.fromTxNum || p.txNum > h.toTxNum {
				return errors.New("snapshots: inline posting outside segment bounds")
			}
			if p.txNum < fromTxNum || p.txNum > toTxNum {
				return nil
			}
		}
		segment, segmentSize, err := openSegment()
		if err != nil {
			return err
		}
		change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(segment, p.offset, segmentSize, uint64(p.recordIndex), hydrateBlock)
		if err != nil {
			return err
		}
		if change.TxNum != p.txNum || !bytes.Equal(stateDomainChangeBinaryAccessorKey(change), record.key) {
			return errors.New("snapshots: inline accessor posting does not match history record")
		}
		_, err = fn(change)
		return err
	}
	var ordinalFrom, ordinalTo uint64
	if h.txRuns != nil {
		var err error
		ordinalFrom, ordinalTo, err = resolver.TxBounds(fromTxNum, toTxNum)
		if err != nil {
			return err
		}
		if ordinalFrom == ordinalTo {
			return nil
		}
	}
	directory, err := stateDomainChangeBinaryAccessorV7OpenPostingDirectory(accessor, h, record)
	if err != nil {
		return err
	}
	low, high := uint64(0), directory.frameCount
	for low < high {
		mid := low + (high-low)/2
		frame, err := stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(accessor, h, record, directory, mid)
		if err != nil {
			return err
		}
		if frame.firstTx < fromTxNum {
			low = mid + 1
		} else {
			high = mid
		}
	}
	start := low
	if start > 0 {
		start--
	}
	var previous stateDomainChangeBinaryAccessorV7Frame
	havePrevious := false
	for i := start; i < directory.frameCount; i++ {
		frame, err := stateDomainChangeBinaryAccessorV7ReadPostingDirectoryFrame(accessor, h, record, directory, i)
		if err != nil {
			return err
		}
		if havePrevious && (frame.firstTx < previous.firstTx || uint64(frame.dataOff) != uint64(previous.dataOff)+uint64(previous.dataLen)) {
			return errors.New("snapshots: invalid V7 accessor posting frame sequence")
		}
		if i > start && frame.firstTx > toTxNum {
			return nil
		}
		postings, _, err := readHistoryAccessorOrdinalFrame(accessor, h, record, frame)
		if err != nil {
			return err
		}
		for _, posting := range postings {
			if h.txRuns != nil && !record.inline {
				if uint64(posting.recordIndex) < ordinalFrom {
					continue
				}
				if uint64(posting.recordIndex) >= ordinalTo {
					return nil
				}
				posting.txNum, err = h.txRuns.TxNum(posting.recordIndex)
				if err != nil {
					return err
				}
			}
			if posting.txNum < fromTxNum {
				continue
			}
			if posting.txNum > toTxNum {
				return nil
			}
			if resolver != nil && !record.inline {
				posting.offset, err = resolver.Offset(posting.recordIndex)
				if err != nil {
					return err
				}
			}
			segment, segmentSize, err := openSegment()
			if err != nil {
				return err
			}
			change, _, err := readStateDomainChangeBinaryRecordAtBoundedIndexWithHydrate(segment, posting.offset, segmentSize, uint64(posting.recordIndex), hydrateBlock)
			if err != nil {
				return err
			}
			if change.TxNum != posting.txNum || !bytes.Equal(stateDomainChangeBinaryAccessorKey(change), record.key) {
				return errors.New("snapshots: V7 accessor posting does not match history record")
			}
			cont, err := fn(change)
			if err != nil || !cont {
				return err
			}
		}
		previous, havePrevious = frame, true
	}
	return nil
}

func iterateStateDomainChangeBinarySegmentByAccessorV7Key(segment io.ReaderAt, segmentSize uint64, accessor io.ReaderAt, accessorSize uint64, lookupKey []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if err := verifyStateDomainChangeBinaryKeyDictionaryPair(segment, accessor, accessorSize); err != nil {
		return err
	}
	h, record, ok, err := stateDomainChangeBinaryAccessorV7Lookup(accessor, accessorSize, lookupKey)
	if err != nil || !ok {
		return err
	}
	return iterateStateDomainChangeBinarySegmentByAccessorV7Record(segment, segmentSize, accessor, h, record, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeBinarySegmentByAccessorV7KeysContext(ctx context.Context, segment io.ReaderAt, segmentSize uint64, accessor io.ReaderAt, accessorSize uint64, lookupKeys [][]byte, fromTxNum, toTxNum uint64, fn func([]byte, *rawdb.StateDomainChange) (bool, error)) error {
	if len(lookupKeys) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := verifyStateDomainChangeBinaryKeyDictionaryPair(segment, accessor, accessorSize); err != nil {
		return err
	}
	return iterateStateDomainChangeBinarySegmentByAccessorV7KeysLazyContext(ctx, func() (io.ReaderAt, uint64, error) {
		return segment, segmentSize, nil
	}, accessor, accessorSize, lookupKeys, fromTxNum, toTxNum, fn)
}

func iterateStateDomainChangeBinarySegmentByAccessorV7KeysLazyContext(ctx context.Context, openSegment func() (io.ReaderAt, uint64, error), accessor io.ReaderAt, accessorSize uint64, lookupKeys [][]byte, fromTxNum, toTxNum uint64, fn func([]byte, *rawdb.StateDomainChange) (bool, error)) error {
	if len(lookupKeys) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(accessor, accessorSize)
	if err != nil {
		return err
	}
	keys := make([][]byte, len(lookupKeys))
	copy(keys, lookupKeys)
	sort.Slice(keys, func(i, j int) bool { return bytes.Compare(keys[i], keys[j]) < 0 })
	// A production accessor can contain tens of thousands of key blocks. Do
	// not eagerly read its full directory for a batch of roughly one hundred
	// dynamic-property keys: on a compressed reader that turns a point lookup
	// into a multi-gigabyte directory walk. Cache only directory entries touched
	// by binary searches and key blocks that actually contain requested keys.
	pages := acquireHistoryDirectoryPages(ctx, accessor, h.headerSize, h.blockDirLen)
	defer releaseHistoryDirectoryPages(pages)
	directory := make(map[uint64]stateDomainChangeBinaryAccessorV6Block)
	readDirectory := func(index uint64) (stateDomainChangeBinaryAccessorV6Block, error) {
		if block, ok := directory[index]; ok {
			return block, nil
		}
		block, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(pages, h, index)
		if err == nil {
			directory[index] = block
		}
		return block, err
	}
	var offsets *historyAccessorOffsetResolver
	if isHistoryOffsetAccessor(h.version) {
		offsets = newHistoryAccessorOffsetResolver(accessor, h)
	}
	recordBlocks := make(map[uint64][]stateDomainChangeBinaryAccessorV6Record)
	search := historyAccessorKeySearch{r: pages, h: h}
	for _, lookupKey := range keys {
		if err := ctx.Err(); err != nil {
			return err
		}
		var blockIndex uint64
		if isHistoryInlineAccessor(h.version) {
			block, index, found, err := search.find(lookupKey)
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			blockIndex = index
			directory[index] = block
		} else {
			low, high := uint64(0), h.blockCount
			for low < high {
				mid := low + (high-low)/2
				block, err := readDirectory(mid)
				if err != nil {
					return err
				}
				if bytes.Compare(block.firstKey, lookupKey) <= 0 {
					low = mid + 1
				} else {
					high = mid
				}
			}
			if low == 0 {
				continue
			}
			blockIndex = low - 1
		}
		records, ok := recordBlocks[blockIndex]
		if !ok {
			block, err := readDirectory(blockIndex)
			if err != nil {
				return err
			}
			records, err = stateDomainChangeBinaryAccessorV6ReadBlock(accessor, accessorSize, h, block, uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys))
			if err != nil {
				return err
			}
			recordBlocks[blockIndex] = records
		}
		pos := sort.Search(len(records), func(i int) bool { return bytes.Compare(records[i].key, lookupKey) >= 0 })
		if pos == len(records) || !bytes.Equal(records[pos].key, lookupKey) {
			continue
		}
		hydrateMinTx := coldHydrateMinTxNum(ctx)
		hydrateBlock := hydrateMinTx == 0 || h.toTxNum >= hydrateMinTx
		if err := iterateStateDomainChangeBinarySegmentByAccessorV7RecordLazyWithHydrate(openSegment, accessor, h, records[pos], fromTxNum, toTxNum, hydrateBlock, func(change *rawdb.StateDomainChange) (bool, error) {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			return fn(lookupKey, change)
		}, offsets); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func iterateStateDomainChangeBinarySegmentByAccessorV7Prefix(segment io.ReaderAt, segmentSize uint64, accessor io.ReaderAt, accessorSize uint64, lookupPrefix []byte, fromTxNum, toTxNum uint64, fn func(*rawdb.StateDomainChange) (bool, error)) error {
	if err := verifyStateDomainChangeBinaryKeyDictionaryPair(segment, accessor, accessorSize); err != nil {
		return err
	}
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(accessor, accessorSize)
	if err != nil {
		return err
	}
	_, start, _, err := findHistoryAccessorKeyBlock(accessor, h, lookupPrefix)
	if err != nil {
		return err
	}

	var offsets *historyAccessorOffsetResolver
	if isHistoryOffsetAccessor(h.version) {
		offsets = newHistoryAccessorOffsetResolver(accessor, h)
	}
	for blockIndex := start; blockIndex < h.blockCount; blockIndex++ {
		block, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectoryEntry(accessor, h, blockIndex)
		if err != nil {
			return err
		}
		records, err := stateDomainChangeBinaryAccessorV6ReadBlock(accessor, accessorSize, h, block, uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys))
		if err != nil {
			return err
		}
		for _, record := range records {
			if bytes.Compare(record.key, lookupPrefix) < 0 {
				continue
			}
			if !bytes.HasPrefix(record.key, lookupPrefix) {
				return nil
			}
			if err := iterateStateDomainChangeBinarySegmentByAccessorV7Record(segment, segmentSize, accessor, h, record, fromTxNum, toTxNum, fn, offsets); err != nil {
				return err
			}
		}
	}
	return nil
}

func verifyStateDomainChangeBinaryKeyDictionaryPair(segment, accessor io.ReaderAt, accessorSize uint64) error {
	h, err := decodeStateDomainChangeBinaryAccessorKeyHeader(accessor, accessorSize)
	if err != nil {
		return err
	}
	digest, err := readStateDomainChangeBinaryV6DictionaryCommitment(segment)
	if err != nil {
		return err
	}
	if digest != h.dictionaryDigest {
		return errors.New("snapshots: history/accessor dictionary commitment mismatch")
	}
	return nil
}

func checkStateDomainChangeBinaryAccessorV7(r io.ReaderAt, fileSize uint64) error {
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(r, fileSize)
	if err != nil {
		return err
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(r, h)
	if err != nil {
		return err
	}
	if err := verifyHistoryAccessorSparseDirectory(r, h, blocks); err != nil {
		return err
	}
	if err := checkHistoryAccessorOffsets(r, h); err != nil {
		return err
	}
	if err := checkHistoryOwnerDictionary(r, h); err != nil {
		return err
	}
	if h.txRuns != nil {
		if err := h.txRuns.Check(); err != nil {
			return err
		}
	}
	var ownerCache *historyOwnerPageCache
	if h.owners != nil {
		ownerCache = newHistoryOwnerPageCache()
	}
	var keys, postings uint64
	var previous []byte
	var expectedOff uint64
	for blockIndex, block := range blocks {
		records, err := stateDomainChangeBinaryAccessorV6ReadBlockWithOwnerCache(r, fileSize, h, block, uint32(blockIndex*stateDomainChangeBinaryAccessorV6BlockKeys), ownerCache)
		if err != nil {
			return err
		}
		for _, record := range records {
			if previous != nil && bytes.Compare(previous, record.key) >= 0 {
				return errors.New("snapshots: V7 accessor dictionary is not sorted")
			}
			if !record.inline && record.postingOff != expectedOff {
				return errors.New("snapshots: V7 accessor postings are not contiguous")
			}
			frames, err := stateDomainChangeBinaryAccessorV7PostingFrames(r, h, record)
			if err != nil {
				return err
			}
			var last stateDomainChangeBinaryAccessorV6Posting
			var seen uint64
			var postingListLength uint64
			ordinalOnly := h.txRuns != nil && (!record.inline || isHistoryCompactSingletonAccessor(h.version))
			for _, frame := range frames {
				var (
					rows     []stateDomainChangeBinaryAccessorV6Posting
					frameEnd uint64
				)
				if ordinalOnly {
					rows, frameEnd, err = readHistoryAccessorOrdinalFrame(r, h, record, frame)
				} else {
					rows, frameEnd, err = readHistoryAccessorRawFrame(r, h, record, frame)
				}
				if err != nil {
					return err
				}
				postingListLength = max(postingListLength, frameEnd)
				for _, p := range rows {
					if ordinalOnly {
						// h.txRuns.Check() already proved that txRuns maps every
						// ordinal in [0, h.recordCount) monotonically into
						// [h.fromTxNum, h.toTxNum], so ordinal bounds and strict
						// order are equivalent without O(N) random tx-page lookups.
						if uint64(p.recordIndex) >= h.recordCount {
							return errors.New("snapshots: V7 accessor posting outside segment bounds")
						}
						if seen > 0 && p.recordIndex <= last.recordIndex {
							return errors.New("snapshots: V7 accessor postings are not ordered")
						}
					} else {
						if p.txNum < h.fromTxNum || p.txNum > h.toTxNum || uint64(p.recordIndex) >= h.recordCount {
							return errors.New("snapshots: V7 accessor posting outside segment bounds")
						}
						if seen > 0 && (p.txNum < last.txNum || !isHistoryOffsetAccessor(h.version) && p.offset <= last.offset || p.recordIndex <= last.recordIndex) {
							return errors.New("snapshots: V7 accessor postings are not ordered")
						}
					}
					last = p
					seen++
				}
			}
			if seen != uint64(record.postings) {
				return errors.New("snapshots: V7 accessor posting count mismatch")
			}
			expectedOff += postingListLength
			postings += seen
			keys++
			previous = record.key
		}
	}
	if keys != h.keyCount || postings != h.recordCount || expectedOff != h.postingLen {
		return fmt.Errorf("snapshots: V7 accessor counts keys=%d/%d postings=%d/%d bytes=%d/%d", keys, h.keyCount, postings, h.recordCount, expectedOff, h.postingLen)
	}
	return nil
}

func stateDomainChangeBinaryAccessorV7PostingListLength(r io.ReaderAt, h stateDomainChangeBinaryAccessorV6Header, record stateDomainChangeBinaryAccessorV6Record) (uint64, error) {
	if record.inline {
		return 0, nil
	}
	frames, err := stateDomainChangeBinaryAccessorV7PostingFrames(r, h, record)
	if err != nil {
		return 0, err
	}
	if len(frames) == 1 && frames[0].dataOff == 1 {
		scratch := stateDomainChangeBinaryAccessorV7SingleReadBufferPool.Get().(*stateDomainChangeBinaryAccessorV7SingleReadBuffer)
		defer stateDomainChangeBinaryAccessorV7SingleReadBufferPool.Put(scratch)
		_, length, err := stateDomainChangeBinaryAccessorV7ReadSingleFrameData(r, h, record, frames[0].count, scratch[:])
		return length, err
	}
	last := frames[len(frames)-1]
	return uint64(last.dataOff) + uint64(last.dataLen), nil
}

func readStateDomainChangeBinaryAccessorV7Debug(accessor io.ReaderAt, accessorSize uint64) ([]stateDomainChangeBinaryAccessorEntry, error) {
	h, err := decodeStateDomainChangeBinaryAccessorV7Header(accessor, accessorSize)
	if err != nil {
		return nil, err
	}
	blocks, err := stateDomainChangeBinaryAccessorV6ReadBlockDirectory(accessor, h)
	if err != nil {
		return nil, err
	}
	entries := make([]stateDomainChangeBinaryAccessorEntry, 0, h.recordCount)
	for bi, b := range blocks {
		records, err := stateDomainChangeBinaryAccessorV6ReadBlock(accessor, accessorSize, h, b, uint32(bi*stateDomainChangeBinaryAccessorV6BlockKeys))
		if err != nil {
			return nil, err
		}
		for _, record := range records {
			frames, err := stateDomainChangeBinaryAccessorV7PostingFrames(accessor, h, record)
			if err != nil {
				return nil, err
			}
			for _, frame := range frames {
				rows, err := stateDomainChangeBinaryAccessorV7ReadFrame(accessor, h, record, frame)
				if err != nil {
					return nil, err
				}
				for _, p := range rows {
					entries = append(entries, stateDomainChangeBinaryAccessorEntry{key: append([]byte(nil), record.key...), txNum: p.txNum, seq: uint64(p.recordIndex) + 1, offset: p.offset, recordIndex: uint64(p.recordIndex)})
				}
			}
		}
	}
	sort.Slice(entries, func(i, j int) bool { return compareStateDomainChangeBinaryAccessorEntry(entries[i], entries[j]) < 0 })
	return entries, nil
}
