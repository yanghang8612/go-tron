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
	"sort"
)

const (
	eventLogLookupV5Format = 5

	eventLogLookupV5HeaderSize       = 120
	eventLogLookupV5BlockKeys        = 256
	eventLogLookupV5BlockTail        = 36 // dataOff(8)+dataLen(4)+rawLen(4)+checksum(4)+keyCount(4)+basePostingOff(8)+entryCRC(4)
	eventLogLookupV5PackedFrameSize  = 16 << 10
	eventLogLookupV5PackedFrameShift = 14
	eventLogLookupV5PackedFrameEntry = 16 // dataOff(8)+dataLen(4)+crc32(4)
	eventLogLookupV5BigChunkRows     = 4096
	eventLogLookupV5BigChunkEntry    = 40 // firstRow(8)+lastRow(8)+dataOff(8)+dataLen(4)+rawLen(4)+count(4)+crc32(4)
	eventLogLookupV5StoredRaw        = uint32(1 << 31)

	eventLogLookupV5FlagUnifiedTopic = uint32(1 << 0)

	eventLogLookupV5TagInline = uint64(0)
	eventLogLookupV5TagPacked = uint64(1)
	eventLogLookupV5TagBig    = uint64(2)
)

var eventLogLookupV5Magic = [8]byte{'g', 't', 'e', 'v', 'l', 'i', '5', '\n'}

func eventLogLookupV5Spec(logicalKeySize int) (physicalKeySize int, unified bool) {
	if logicalKeySize == eventLogTopicLookupKeySize {
		return 32, true
	}
	return logicalKeySize, false
}

type eventLogLookupV5Header struct {
	keySize              uint32
	blockKeys            uint32
	flags                uint32
	packedFrameRawSize   uint32
	keyCount             uint64
	blockCount           uint64
	blockDirLen          uint64
	keyDataLen           uint64
	packedFrameCount     uint64
	packedFrameDirLen    uint64
	packedPostingRawLen  uint64
	packedPostingDataLen uint64
	bigChunkCount        uint64
	bigChunkDirLen       uint64
	bigChunkDataLen      uint64
}

func (h eventLogLookupV5Header) unifiedTopics() bool {
	return h.flags&eventLogLookupV5FlagUnifiedTopic != 0
}

func (h eventLogLookupV5Header) keyDataOffset(sectionOffset uint64) uint64 {
	return sectionOffset + eventLogLookupV5HeaderSize + h.blockDirLen
}

func (h eventLogLookupV5Header) packedFrameDirOffset(sectionOffset uint64) uint64 {
	return h.keyDataOffset(sectionOffset) + h.keyDataLen
}

func (h eventLogLookupV5Header) packedPostingDataOffset(sectionOffset uint64) uint64 {
	return h.packedFrameDirOffset(sectionOffset) + h.packedFrameDirLen
}

func (h eventLogLookupV5Header) bigChunkDirOffset(sectionOffset uint64) uint64 {
	return h.packedPostingDataOffset(sectionOffset) + h.packedPostingDataLen
}

func (h eventLogLookupV5Header) bigChunkDataOffset(sectionOffset uint64) uint64 {
	return h.bigChunkDirOffset(sectionOffset) + h.bigChunkDirLen
}

type eventLogLookupV5PackedFrame struct {
	dataOff uint64 // relative to packedPostingDataOffset
	dataLen uint32 // MSB = eventLogLookupV5StoredRaw
	crc32   uint32
}

type eventLogLookupV5BigChunk struct {
	firstRow uint64
	lastRow  uint64
	dataOff  uint64 // relative to bigChunkDataOffset
	dataLen  uint32 // MSB = eventLogLookupV5StoredRaw
	rawLen   uint32
	count    uint32
	crc32    uint32
}

type eventLogLookupV5PostingDesc struct {
	pos           uint64
	kind          uint64 // 0=inline, 1=packed, 2=big
	count         uint64
	inlineRow     uint64
	postingOff    uint64 // relative to packedPostingRawLen
	postingRawLen uint64
	firstChunkIdx uint64
	chunkCount    uint64
}

type eventLogLookupV5Record struct {
	key      []byte
	postings []eventLogLookupV5PostingDesc
}

type eventLogLookupV5BuildKey struct {
	key      []byte
	postings []eventLogLookupV5PostingDesc
}

type eventLogLookupV5Build struct {
	keySize       uint64
	flags         uint32
	keys          []eventLogLookupV5BuildKey
	blocks        []eventLogLookupV4Block
	keyData       *os.File
	keyName       string
	keyLen        uint64
	packedFrames  []eventLogLookupV5PackedFrame
	packedRawLen  uint64
	packedData    *os.File
	packedName    string
	packedDataLen uint64
	bigChunks     []eventLogLookupV5BigChunk
	bigChunkData  *os.File
	bigChunkName  string
	bigChunkLen   uint64
}

func (b *eventLogLookupV5Build) close() {
	if b == nil {
		return
	}
	if b.keyData != nil {
		_ = b.keyData.Close()
	}
	if b.keyName != "" {
		_ = os.Remove(b.keyName)
	}
	if b.packedData != nil {
		_ = b.packedData.Close()
	}
	if b.packedName != "" {
		_ = os.Remove(b.packedName)
	}
	if b.bigChunkData != nil {
		_ = b.bigChunkData.Close()
	}
	if b.bigChunkName != "" {
		_ = os.Remove(b.bigChunkName)
	}
}

func (b *eventLogLookupV5Build) length() uint64 {
	if b == nil {
		return 0
	}
	return eventLogLookupV5HeaderSize +
		uint64(len(b.blocks))*(b.keySize+eventLogLookupV5BlockTail) +
		b.keyLen +
		uint64(len(b.packedFrames))*eventLogLookupV5PackedFrameEntry +
		b.packedDataLen +
		uint64(len(b.bigChunks))*eventLogLookupV5BigChunkEntry +
		b.bigChunkLen
}

type eventLogLookupV5PackedFrameWriter struct {
	file    *os.File
	buf     []byte
	frames  []eventLogLookupV5PackedFrame
	rawLen  uint64
	dataOff uint64
}

func (w *eventLogLookupV5PackedFrameWriter) write(p []byte) error {
	for len(p) > 0 {
		need := eventLogLookupV5PackedFrameSize - len(w.buf)
		take := min(need, len(p))
		w.buf = append(w.buf, p[:take]...)
		p = p[take:]
		w.rawLen += uint64(take)
		if len(w.buf) == eventLogLookupV5PackedFrameSize {
			if err := w.flushFrame(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *eventLogLookupV5PackedFrameWriter) flushFrame() error {
	if len(w.buf) == 0 {
		return nil
	}
	stored, storedLen, err := compressEventLogLookupV4KeyBlock(w.buf)
	if err != nil {
		return err
	}
	if _, err := w.file.Write(stored); err != nil {
		return err
	}
	w.frames = append(w.frames, eventLogLookupV5PackedFrame{
		dataOff: w.dataOff,
		dataLen: storedLen,
		crc32:   crc32.ChecksumIEEE(w.buf),
	})
	w.dataOff += uint64(storedLen &^ eventLogLookupV5StoredRaw)
	w.buf = w.buf[:0]
	return nil
}

func encodeEventLogLookupV5DeltaRows(values []uint64) ([]byte, error) {
	if len(values) == 0 {
		return nil, errors.New("snapshots: V6 lookup empty posting slice")
	}
	raw := make([]byte, 0, len(values)*2)
	for i, value := range values {
		if i == 0 {
			raw = binary.AppendUvarint(raw, value)
		} else {
			if value <= values[i-1] {
				return nil, errors.New("snapshots: V6 lookup postings are not strictly ordered")
			}
			raw = binary.AppendUvarint(raw, value-values[i-1])
		}
	}
	return raw, nil
}

func (b *eventLogLookupV5Build) appendPostingList(pw *eventLogLookupV5PackedFrameWriter, pos uint64, values []uint64) (eventLogLookupV5PostingDesc, error) {
	if len(values) == 0 {
		return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 lookup key has empty postings")
	}
	if len(values) == 1 {
		if values[0] > math.MaxUint64>>2 {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 lookup inline row exceeds inline encoding limit")
		}
		return eventLogLookupV5PostingDesc{
			pos:       pos,
			kind:      eventLogLookupV5TagInline,
			count:     1,
			inlineRow: values[0],
		}, nil
	}
	if uint64(len(values)) <= eventLogLookupV5BigChunkRows {
		raw, err := encodeEventLogLookupV5DeltaRows(values)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		if uint64(len(raw)) > math.MaxUint32 {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 lookup packed posting exceeds uint32 length limit")
		}
		postingOff := pw.rawLen
		if err := pw.write(raw); err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		return eventLogLookupV5PostingDesc{
			pos:           pos,
			kind:          eventLogLookupV5TagPacked,
			count:         uint64(len(values)),
			postingOff:    postingOff,
			postingRawLen: uint64(len(raw)),
		}, nil
	}
	// Tier 2: split big key postings into 4096-row independently compressed chunks.
	firstChunkIdx := uint64(len(b.bigChunks))
	var chunkCount uint64
	var prevLastRow uint64
	for start := 0; start < len(values); start += eventLogLookupV5BigChunkRows {
		end := min(start+eventLogLookupV5BigChunkRows, len(values))
		slice := values[start:end]
		if start > 0 && slice[0] <= prevLastRow {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 lookup big-key chunks are not strictly ordered")
		}
		raw, err := encodeEventLogLookupV5DeltaRows(slice)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		if uint64(len(raw)) >= uint64(eventLogLookupV5StoredRaw) {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 lookup big-key chunk exceeds uint32 length limit")
		}
		stored, storedLen, err := compressEventLogLookupV4KeyBlock(raw)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		if _, err := b.bigChunkData.Write(stored); err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		b.bigChunks = append(b.bigChunks, eventLogLookupV5BigChunk{
			firstRow: slice[0],
			lastRow:  slice[len(slice)-1],
			dataOff:  b.bigChunkLen,
			dataLen:  storedLen,
			rawLen:   uint32(len(raw)),
			count:    uint32(len(slice)),
			crc32:    crc32.ChecksumIEEE(raw),
		})
		b.bigChunkLen += uint64(storedLen &^ eventLogLookupV5StoredRaw)
		prevLastRow = slice[len(slice)-1]
		chunkCount++
	}
	return eventLogLookupV5PostingDesc{
		pos:           pos,
		kind:          eventLogLookupV5TagBig,
		count:         uint64(len(values)),
		firstChunkIdx: firstChunkIdx,
		chunkCount:    chunkCount,
	}, nil
}

func newEventLogLookupV5Build(dir, base string, keySize int, flags uint32) (*eventLogLookupV5Build, error) {
	keyData, keyName, err := createStateDomainChangeBinaryTempFileInDir(dir, base+"-keys")
	if err != nil {
		return nil, err
	}
	packedData, packedName, err := createStateDomainChangeBinaryTempFileInDir(dir, base+"-packed")
	if err != nil {
		_ = keyData.Close()
		_ = os.Remove(keyName)
		return nil, err
	}
	bigChunkData, bigChunkName, err := createStateDomainChangeBinaryTempFileInDir(dir, base+"-big")
	if err != nil {
		_ = keyData.Close()
		_ = os.Remove(keyName)
		_ = packedData.Close()
		_ = os.Remove(packedName)
		return nil, err
	}
	return &eventLogLookupV5Build{
		keySize:      uint64(keySize),
		flags:        flags,
		keyData:      keyData,
		keyName:      keyName,
		packedData:   packedData,
		packedName:   packedName,
		bigChunkData: bigChunkData,
		bigChunkName: bigChunkName,
	}, nil
}

func (b *eventLogLookupV5Build) finish(pw *eventLogLookupV5PackedFrameWriter) error {
	if err := pw.flushFrame(); err != nil {
		return err
	}
	b.packedFrames = pw.frames
	b.packedRawLen = pw.rawLen
	b.packedDataLen = pw.dataOff
	packedStat, err := b.packedData.Stat()
	if err != nil {
		return err
	}
	if uint64(packedStat.Size()) != b.packedDataLen {
		return errors.New("snapshots: V6 lookup packed posting file length mismatch")
	}
	bigStat, err := b.bigChunkData.Stat()
	if err != nil {
		return err
	}
	if uint64(bigStat.Size()) != b.bigChunkLen {
		return errors.New("snapshots: V6 lookup big-chunk file length mismatch")
	}

	unified := b.flags&eventLogLookupV5FlagUnifiedTopic != 0
	var blockBasePostingOff uint64
	for start := 0; start < len(b.keys); start += eventLogLookupV5BlockKeys {
		end := min(start+eventLogLookupV5BlockKeys, len(b.keys))
		blockKeys := b.keys[start:end]
		raw, nextPostingOff, err := encodeEventLogLookupV5KeyBlock(blockKeys, blockBasePostingOff, unified)
		if err != nil {
			return err
		}
		if uint64(len(raw)) >= uint64(eventLogLookupV5StoredRaw) {
			return errors.New("snapshots: V6 lookup key block exceeds uint32 length limit")
		}
		stored, storedLen, err := compressEventLogLookupV4KeyBlock(raw)
		if err != nil {
			return err
		}
		off, err := b.keyData.Seek(0, io.SeekCurrent)
		if err != nil {
			return err
		}
		if _, err := b.keyData.Write(stored); err != nil {
			return err
		}
		b.blocks = append(b.blocks, eventLogLookupV4Block{
			firstKey:       append([]byte(nil), blockKeys[0].key...),
			dataOff:        uint64(off),
			dataLen:        storedLen,
			rawLen:         uint32(len(raw)),
			checksum:       crc32.ChecksumIEEE(raw),
			keyCount:       uint32(end - start),
			basePostingOff: blockBasePostingOff,
		})
		blockBasePostingOff = nextPostingOff
	}
	if blockBasePostingOff != b.packedRawLen {
		return errors.New("snapshots: V6 lookup packed posting stream coverage mismatch")
	}
	keyStat, err := b.keyData.Stat()
	if err != nil {
		return err
	}
	b.keyLen = uint64(keyStat.Size())
	return nil
}

func buildEventLogLookupV5(dir, base string, keySize int, postings map[string][]uint64) (*eventLogLookupV5Build, error) {
	b, err := newEventLogLookupV5Build(dir, base, keySize, 0)
	if err != nil {
		return nil, err
	}
	pw := &eventLogLookupV5PackedFrameWriter{
		file: b.packedData,
		buf:  make([]byte, 0, eventLogLookupV5PackedFrameSize),
	}
	keys := make([]string, 0, len(postings))
	for key := range postings {
		if len(key) != keySize {
			b.close()
			return nil, fmt.Errorf("snapshots: V6 lookup key length %d, want %d", len(key), keySize)
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	b.keys = make([]eventLogLookupV5BuildKey, 0, len(keys))
	for _, key := range keys {
		desc, err := b.appendPostingList(pw, 0, postings[key])
		if err != nil {
			b.close()
			return nil, err
		}
		b.keys = append(b.keys, eventLogLookupV5BuildKey{
			key:      []byte(key),
			postings: []eventLogLookupV5PostingDesc{desc},
		})
	}
	if err := b.finish(pw); err != nil {
		b.close()
		return nil, err
	}
	return b, nil
}

// buildEventLogLookupV5UnifiedTopics builds a Lookup V5 section keyed by sorted
// unique 32-byte topic hashes (`topicValueKeys`), storing per-position postings
// under a compact posMask so identical addresses across pos=1 (from) and pos=2
// (to) are stored once in keyData.
func buildEventLogLookupV5UnifiedTopics(dir, base string, topicValueKeys []string, topicPostings map[string][]uint64) (*eventLogLookupV5Build, error) {
	b, err := newEventLogLookupV5Build(dir, base, 32, eventLogLookupV5FlagUnifiedTopic)
	if err != nil {
		return nil, err
	}
	type posEntry struct {
		pos    uint64
		values []uint64
	}
	byHash := make(map[string][]posEntry, len(topicValueKeys))
	for key, values := range topicPostings {
		if len(key) != eventLogTopicLookupKeySize {
			b.close()
			return nil, fmt.Errorf("snapshots: V6 topic posting key length %d, want %d", len(key), eventLogTopicLookupKeySize)
		}
		pos := binary.BigEndian.Uint64([]byte(key[:8]))
		hashKey := key[8:]
		byHash[hashKey] = append(byHash[hashKey], posEntry{pos: pos, values: values})
	}
	pw := &eventLogLookupV5PackedFrameWriter{
		file: b.packedData,
		buf:  make([]byte, 0, eventLogLookupV5PackedFrameSize),
	}
	b.keys = make([]eventLogLookupV5BuildKey, 0, len(topicValueKeys))
	for i, hashKey := range topicValueKeys {
		if len(hashKey) != 32 {
			b.close()
			return nil, fmt.Errorf("snapshots: V6 unified topic hash length %d, want 32", len(hashKey))
		}
		if i > 0 && topicValueKeys[i-1] >= hashKey {
			b.close()
			return nil, errors.New("snapshots: V6 unified topic keys not strictly sorted")
		}
		entries := byHash[hashKey]
		if len(entries) == 0 {
			b.close()
			return nil, fmt.Errorf("snapshots: V6 unified topic key %x has no postings", []byte(hashKey))
		}
		sort.Slice(entries, func(a, c int) bool { return entries[a].pos < entries[c].pos })
		descs := make([]eventLogLookupV5PostingDesc, 0, len(entries))
		for j, entry := range entries {
			if j > 0 && entries[j-1].pos >= entry.pos {
				b.close()
				return nil, errors.New("snapshots: V6 unified topic duplicate position")
			}
			desc, err := b.appendPostingList(pw, entry.pos, entry.values)
			if err != nil {
				b.close()
				return nil, err
			}
			descs = append(descs, desc)
		}
		b.keys = append(b.keys, eventLogLookupV5BuildKey{
			key:      []byte(hashKey),
			postings: descs,
		})
	}
	if len(byHash) != len(topicValueKeys) {
		b.close()
		return nil, fmt.Errorf("snapshots: V6 unified topic dictionary count %d does not match postings hash count %d", len(topicValueKeys), len(byHash))
	}
	if err := b.finish(pw); err != nil {
		b.close()
		return nil, err
	}
	return b, nil
}

func appendEventLogLookupV5PostingDesc(raw []byte, d eventLogLookupV5PostingDesc, postingOff *uint64) ([]byte, error) {
	switch d.kind {
	case eventLogLookupV5TagInline:
		if d.count != 1 || d.inlineRow > math.MaxUint64>>2 {
			return nil, errors.New("snapshots: V6 lookup invalid inline posting")
		}
		raw = binary.AppendUvarint(raw, (d.inlineRow<<2)|eventLogLookupV5TagInline)
	case eventLogLookupV5TagPacked:
		if d.postingOff != *postingOff {
			return nil, errors.New("snapshots: V6 lookup packed postings are not contiguous")
		}
		if d.count < 2 || d.count-2 > math.MaxUint64>>2 {
			return nil, errors.New("snapshots: V6 lookup packed posting count overflows tag")
		}
		raw = binary.AppendUvarint(raw, ((d.count-2)<<2)|eventLogLookupV5TagPacked)
		raw = binary.AppendUvarint(raw, d.postingRawLen)
		*postingOff += d.postingRawLen
	case eventLogLookupV5TagBig:
		if d.count <= eventLogLookupV5BigChunkRows || d.count-2 > math.MaxUint64>>2 || d.chunkCount == 0 {
			return nil, errors.New("snapshots: V6 lookup invalid big-key posting")
		}
		raw = binary.AppendUvarint(raw, ((d.count-2)<<2)|eventLogLookupV5TagBig)
		raw = binary.AppendUvarint(raw, d.firstChunkIdx)
		raw = binary.AppendUvarint(raw, d.chunkCount)
	default:
		return nil, errors.New("snapshots: V6 lookup unknown posting tag")
	}
	return raw, nil
}

func encodeEventLogLookupV5KeyBlock(keys []eventLogLookupV5BuildKey, basePostingOff uint64, unified bool) ([]byte, uint64, error) {
	var raw []byte
	var previous []byte
	postingOff := basePostingOff
	for _, item := range keys {
		prefix := commonPrefixLength(previous, item.key)
		raw = binary.AppendUvarint(raw, uint64(prefix))
		raw = append(raw, item.key[prefix:]...)
		if !unified {
			if len(item.postings) != 1 {
				return nil, 0, errors.New("snapshots: V6 non-unified lookup key must have 1 posting descriptor")
			}
			var err error
			raw, err = appendEventLogLookupV5PostingDesc(raw, item.postings[0], &postingOff)
			if err != nil {
				return nil, 0, err
			}
		} else {
			if len(item.postings) == 0 {
				return nil, 0, errors.New("snapshots: V6 unified topic key has no positions")
			}
			var mask byte
			var extra []uint64
			for _, d := range item.postings {
				if d.pos < 4 {
					mask |= 1 << d.pos
				} else {
					mask |= 0x10
					extra = append(extra, d.pos)
				}
			}
			raw = append(raw, mask)
			if len(extra) > 0 {
				raw = binary.AppendUvarint(raw, uint64(len(extra)))
				for _, p := range extra {
					raw = binary.AppendUvarint(raw, p)
				}
			}
			for _, d := range item.postings {
				var err error
				raw, err = appendEventLogLookupV5PostingDesc(raw, d, &postingOff)
				if err != nil {
					return nil, 0, err
				}
			}
		}
		previous = item.key
	}
	return raw, postingOff, nil
}

func writeEventLogLookupV5(w *os.File, sectionOffset uint64, b *eventLogLookupV5Build) error {
	blockDirLen := uint64(len(b.blocks)) * (b.keySize + eventLogLookupV5BlockTail)
	packedFrameDirLen := uint64(len(b.packedFrames)) * eventLogLookupV5PackedFrameEntry
	bigChunkDirLen := uint64(len(b.bigChunks)) * eventLogLookupV5BigChunkEntry

	var header [eventLogLookupV5HeaderSize]byte
	copy(header[:8], eventLogLookupV5Magic[:])
	binary.BigEndian.PutUint32(header[8:12], uint32(b.keySize))
	binary.BigEndian.PutUint32(header[12:16], eventLogLookupV5BlockKeys)
	binary.BigEndian.PutUint32(header[16:20], b.flags)
	binary.BigEndian.PutUint32(header[20:24], eventLogLookupV5PackedFrameSize)
	binary.BigEndian.PutUint64(header[24:32], uint64(len(b.keys)))
	binary.BigEndian.PutUint64(header[32:40], uint64(len(b.blocks)))
	binary.BigEndian.PutUint64(header[40:48], blockDirLen)
	binary.BigEndian.PutUint64(header[48:56], b.keyLen)
	binary.BigEndian.PutUint64(header[56:64], uint64(len(b.packedFrames)))
	binary.BigEndian.PutUint64(header[64:72], packedFrameDirLen)
	binary.BigEndian.PutUint64(header[72:80], b.packedRawLen)
	binary.BigEndian.PutUint64(header[80:88], b.packedDataLen)
	binary.BigEndian.PutUint64(header[88:96], uint64(len(b.bigChunks)))
	binary.BigEndian.PutUint64(header[96:104], bigChunkDirLen)
	binary.BigEndian.PutUint64(header[104:112], b.bigChunkLen)
	binary.BigEndian.PutUint32(header[112:116], crc32.ChecksumIEEE(header[:112]))
	if _, err := w.Write(header[:]); err != nil {
		return err
	}

	keyDataBase := sectionOffset + eventLogLookupV5HeaderSize + blockDirLen
	for _, block := range b.blocks {
		if _, err := w.Write(block.firstKey); err != nil {
			return err
		}
		var tail [eventLogLookupV5BlockTail]byte
		binary.BigEndian.PutUint64(tail[0:8], keyDataBase+block.dataOff)
		binary.BigEndian.PutUint32(tail[8:12], block.dataLen)
		binary.BigEndian.PutUint32(tail[12:16], block.rawLen)
		binary.BigEndian.PutUint32(tail[16:20], block.checksum)
		binary.BigEndian.PutUint32(tail[20:24], block.keyCount)
		binary.BigEndian.PutUint64(tail[24:32], block.basePostingOff)
		entryCRC := crc32.NewIEEE()
		_, _ = entryCRC.Write(block.firstKey)
		_, _ = entryCRC.Write(tail[:32])
		binary.BigEndian.PutUint32(tail[32:36], entryCRC.Sum32())
		if _, err := w.Write(tail[:]); err != nil {
			return err
		}
	}
	if err := copyEventLogV3Temp(w, b.keyData); err != nil {
		return err
	}
	var pfBuf [eventLogLookupV5PackedFrameEntry]byte
	for _, f := range b.packedFrames {
		binary.BigEndian.PutUint64(pfBuf[0:8], f.dataOff)
		binary.BigEndian.PutUint32(pfBuf[8:12], f.dataLen)
		binary.BigEndian.PutUint32(pfBuf[12:16], f.crc32)
		if _, err := w.Write(pfBuf[:]); err != nil {
			return err
		}
	}
	if err := copyEventLogV3Temp(w, b.packedData); err != nil {
		return err
	}
	var bcBuf [eventLogLookupV5BigChunkEntry]byte
	for _, c := range b.bigChunks {
		binary.BigEndian.PutUint64(bcBuf[0:8], c.firstRow)
		binary.BigEndian.PutUint64(bcBuf[8:16], c.lastRow)
		binary.BigEndian.PutUint64(bcBuf[16:24], c.dataOff)
		binary.BigEndian.PutUint32(bcBuf[24:28], c.dataLen)
		binary.BigEndian.PutUint32(bcBuf[28:32], c.rawLen)
		binary.BigEndian.PutUint32(bcBuf[32:36], c.count)
		binary.BigEndian.PutUint32(bcBuf[36:40], c.crc32)
		if _, err := w.Write(bcBuf[:]); err != nil {
			return err
		}
	}
	return copyEventLogV3Temp(w, b.bigChunkData)
}

func readEventLogLookupV5Header(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool) (eventLogLookupV5Header, error) {
	if length < eventLogLookupV5HeaderSize || offset > size || length > size-offset || offset > math.MaxInt64 {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup bounds")
	}
	var raw [eventLogLookupV5HeaderSize]byte
	if _, err := file.ReadAt(raw[:], int64(offset)); err != nil {
		return eventLogLookupV5Header{}, err
	}
	if !bytes.Equal(raw[:8], eventLogLookupV5Magic[:]) {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup magic")
	}
	if binary.BigEndian.Uint32(raw[112:116]) != crc32.ChecksumIEEE(raw[:112]) {
		return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup header checksum mismatch")
	}
	if binary.BigEndian.Uint32(raw[116:120]) != 0 {
		return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup header reserved bytes are non-zero")
	}
	h := eventLogLookupV5Header{
		keySize:              binary.BigEndian.Uint32(raw[8:12]),
		blockKeys:            binary.BigEndian.Uint32(raw[12:16]),
		flags:                binary.BigEndian.Uint32(raw[16:20]),
		packedFrameRawSize:   binary.BigEndian.Uint32(raw[20:24]),
		keyCount:             binary.BigEndian.Uint64(raw[24:32]),
		blockCount:           binary.BigEndian.Uint64(raw[32:40]),
		blockDirLen:          binary.BigEndian.Uint64(raw[40:48]),
		keyDataLen:           binary.BigEndian.Uint64(raw[48:56]),
		packedFrameCount:     binary.BigEndian.Uint64(raw[56:64]),
		packedFrameDirLen:    binary.BigEndian.Uint64(raw[64:72]),
		packedPostingRawLen:  binary.BigEndian.Uint64(raw[72:80]),
		packedPostingDataLen: binary.BigEndian.Uint64(raw[80:88]),
		bigChunkCount:        binary.BigEndian.Uint64(raw[88:96]),
		bigChunkDirLen:       binary.BigEndian.Uint64(raw[96:104]),
		bigChunkDataLen:      binary.BigEndian.Uint64(raw[104:112]),
	}
	if h.flags&^eventLogLookupV5FlagUnifiedTopic != 0 {
		return eventLogLookupV5Header{}, errors.New("snapshots: unsupported V6 compact lookup flags")
	}
	if h.unifiedTopics() != wantUnified {
		return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup unified-topic flag mismatch")
	}
	if h.keySize != uint32(wantKeySize) || h.blockKeys != eventLogLookupV5BlockKeys || h.packedFrameRawSize != eventLogLookupV5PackedFrameSize {
		return eventLogLookupV5Header{}, errors.New("snapshots: unsupported V6 compact lookup framing")
	}
	if h.blockCount != ceilDiv(h.keyCount, uint64(h.blockKeys)) {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup block count")
	}
	dirLen, overflow := checkedMul(h.blockCount, uint64(h.keySize)+eventLogLookupV5BlockTail)
	if overflow || dirLen != h.blockDirLen {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup directory length")
	}
	if h.packedFrameCount != ceilDiv(h.packedPostingRawLen, uint64(h.packedFrameRawSize)) {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup packed frame count")
	}
	pfDirLen, overflow := checkedMul(h.packedFrameCount, eventLogLookupV5PackedFrameEntry)
	if overflow || pfDirLen != h.packedFrameDirLen {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup packed frame directory length")
	}
	if h.packedPostingRawLen == 0 && h.packedPostingDataLen != 0 {
		return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup non-empty packed data for zero raw length")
	}
	bcDirLen, overflow := checkedMul(h.bigChunkCount, eventLogLookupV5BigChunkEntry)
	if overflow || bcDirLen != h.bigChunkDirLen {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup big-chunk directory length")
	}
	if h.bigChunkCount == 0 && h.bigChunkDataLen != 0 {
		return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup non-empty big-chunk data for zero chunks")
	}
	total := uint64(eventLogLookupV5HeaderSize)
	for _, part := range []uint64{h.blockDirLen, h.keyDataLen, h.packedFrameDirLen, h.packedPostingDataLen, h.bigChunkDirLen, h.bigChunkDataLen} {
		total, overflow = checkedAdd(total, part)
		if overflow {
			return eventLogLookupV5Header{}, errors.New("snapshots: V6 compact lookup section length overflow")
		}
	}
	if total != length {
		return eventLogLookupV5Header{}, errors.New("snapshots: invalid V6 compact lookup section length")
	}
	return h, nil
}

func readEventLogLookupV5Block(file io.ReaderAt, offset uint64, h eventLogLookupV5Header, index uint64) (eventLogLookupV4Block, error) {
	if index >= h.blockCount {
		return eventLogLookupV4Block{}, errors.New("snapshots: V6 compact lookup block outside directory")
	}
	entrySize := uint64(h.keySize) + eventLogLookupV5BlockTail
	entryOff := offset + eventLogLookupV5HeaderSize + index*entrySize
	raw := make([]byte, entrySize)
	if _, err := file.ReadAt(raw, int64(entryOff)); err != nil {
		return eventLogLookupV4Block{}, err
	}
	tail := raw[h.keySize:]
	block := eventLogLookupV4Block{
		firstKey:       append([]byte(nil), raw[:h.keySize]...),
		dataOff:        binary.BigEndian.Uint64(tail[0:8]),
		dataLen:        binary.BigEndian.Uint32(tail[8:12]),
		rawLen:         binary.BigEndian.Uint32(tail[12:16]),
		checksum:       binary.BigEndian.Uint32(tail[16:20]),
		keyCount:       binary.BigEndian.Uint32(tail[20:24]),
		basePostingOff: binary.BigEndian.Uint64(tail[24:32]),
		entryCRC:       binary.BigEndian.Uint32(tail[32:36]),
	}
	entryCRC := crc32.NewIEEE()
	_, _ = entryCRC.Write(raw[:h.keySize])
	_, _ = entryCRC.Write(tail[:32])
	if block.entryCRC != entryCRC.Sum32() {
		return eventLogLookupV4Block{}, errors.New("snapshots: V6 compact lookup directory entry checksum mismatch")
	}
	if block.keyCount == 0 || block.keyCount > h.blockKeys {
		return eventLogLookupV4Block{}, errors.New("snapshots: invalid V6 compact lookup key count")
	}
	if block.basePostingOff > h.packedPostingRawLen {
		return eventLogLookupV4Block{}, errors.New("snapshots: V6 compact lookup base posting offset outside section")
	}
	return block, nil
}

func readEventLogLookupV5KeyBlockBytes(file io.ReaderAt, offset, length uint64, h eventLogLookupV5Header, block eventLogLookupV4Block, storedScratch, decodedScratch *[]byte) ([]byte, uint64, error) {
	keyDataStart := h.keyDataOffset(offset)
	keyDataEnd := keyDataStart + h.keyDataLen
	storedLen := uint64(block.dataLen &^ eventLogLookupV5StoredRaw)
	if block.dataOff < keyDataStart || block.dataOff > keyDataEnd || storedLen > keyDataEnd-block.dataOff || keyDataEnd > offset+length {
		return nil, 0, errors.New("snapshots: V6 compact lookup key block outside key data")
	}
	if storedLen > uint64(math.MaxInt) || uint64(block.rawLen) > uint64(math.MaxInt) {
		return nil, 0, errors.New("snapshots: V6 compact lookup key block exceeds platform limits")
	}
	if cap(*storedScratch) < int(storedLen) {
		*storedScratch = make([]byte, int(storedLen))
	}
	stored := (*storedScratch)[:int(storedLen)]
	if _, err := file.ReadAt(stored, int64(block.dataOff)); err != nil {
		return nil, 0, err
	}
	decoded := stored
	if block.dataLen&eventLogLookupV5StoredRaw == 0 {
		_, decoder, err := cbCodec()
		if err != nil {
			return nil, 0, err
		}
		rawLen := int(block.rawLen)
		var decDst []byte
		if rawLen > 0 {
			if cap(*decodedScratch) < rawLen {
				*decodedScratch = make([]byte, 0, rawLen)
			}
			// Enforce exact rawLen cap while preserving *decodedScratch's full owning capacity.
			decDst = (*decodedScratch)[:0:rawLen]
		}
		decoded, err = decoder.DecodeAll(stored, decDst)
		if err != nil {
			return nil, 0, err
		}
		if cap(decoded) > cap(*decodedScratch) {
			*decodedScratch = decoded
		}
	}
	if uint64(len(decoded)) != uint64(block.rawLen) || crc32.ChecksumIEEE(decoded) != block.checksum {
		return nil, 0, errors.New("snapshots: V6 compact lookup key block checksum mismatch")
	}
	return decoded, storedLen, nil
}

func consumeEventLogLookupV5PostingDesc(decoded []byte, cursor *int, h eventLogLookupV5Header, pos uint64, postingCursor *uint64) (eventLogLookupV5PostingDesc, error) {
	tag, err := consumeEventLogV4LookupUvarint(decoded, cursor)
	if err != nil {
		return eventLogLookupV5PostingDesc{}, err
	}
	kind := tag & 3
	val := tag >> 2
	switch kind {
	case eventLogLookupV5TagInline:
		return eventLogLookupV5PostingDesc{
			pos:       pos,
			kind:      eventLogLookupV5TagInline,
			count:     1,
			inlineRow: val,
		}, nil
	case eventLogLookupV5TagPacked:
		if val > math.MaxUint64-2 {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 compact lookup packed count overflows")
		}
		count := val + 2
		rawLen, err := consumeEventLogV4LookupUvarint(decoded, cursor)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		if count > eventLogLookupV5BigChunkRows || count > rawLen || *postingCursor > h.packedPostingRawLen || rawLen > h.packedPostingRawLen-*postingCursor {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 compact lookup packed posting bounds invalid")
		}
		off := *postingCursor
		*postingCursor += rawLen
		return eventLogLookupV5PostingDesc{
			pos:           pos,
			kind:          eventLogLookupV5TagPacked,
			count:         count,
			postingOff:    off,
			postingRawLen: rawLen,
		}, nil
	case eventLogLookupV5TagBig:
		if val > math.MaxUint64-2 {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 compact lookup big-key count overflows")
		}
		count := val + 2
		firstIdx, err := consumeEventLogV4LookupUvarint(decoded, cursor)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		chunkCount, err := consumeEventLogV4LookupUvarint(decoded, cursor)
		if err != nil {
			return eventLogLookupV5PostingDesc{}, err
		}
		if count <= eventLogLookupV5BigChunkRows || chunkCount == 0 || firstIdx > h.bigChunkCount || chunkCount > h.bigChunkCount-firstIdx {
			return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 compact lookup big-key chunk bounds invalid")
		}
		return eventLogLookupV5PostingDesc{
			pos:           pos,
			kind:          eventLogLookupV5TagBig,
			count:         count,
			firstChunkIdx: firstIdx,
			chunkCount:    chunkCount,
		}, nil
	default:
		return eventLogLookupV5PostingDesc{}, errors.New("snapshots: V6 compact lookup invalid posting tag")
	}
}

func decodeEventLogLookupV5BlockWithScratch(file io.ReaderAt, offset, length uint64, h eventLogLookupV5Header, block eventLogLookupV4Block, wantRecords bool, storedScratch, decodedScratch, slabScratch *[]byte) ([]eventLogLookupV5Record, []byte, uint32, uint64, error) {
	var localStored, localDecoded []byte
	if storedScratch == nil {
		storedScratch = &localStored
	}
	if decodedScratch == nil {
		decodedScratch = &localDecoded
	}
	decoded, storedLen, err := readEventLogLookupV5KeyBlockBytes(file, offset, length, h, block, storedScratch, decodedScratch)
	if err != nil {
		return nil, nil, 0, 0, err
	}
	cursor := 0
	postingCursor := block.basePostingOff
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
	var records []eventLogLookupV5Record
	if wantRecords {
		records = make([]eventLogLookupV5Record, 0, block.keyCount)
	}
	unified := h.unifiedTopics()
	var previous []byte
	var posScratch []uint64
	for i := uint32(0); i < block.keyCount; i++ {
		prefix, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
		if err != nil || prefix > uint64(len(previous)) || prefix > uint64(h.keySize) || (i == 0 && prefix != 0) {
			return nil, nil, 0, 0, errors.New("snapshots: invalid V6 compact lookup key prefix")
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

		if i == 0 && !bytes.Equal(key, block.firstKey) {
			return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup first key mismatch")
		}
		if i > 0 && bytes.Compare(previous, key) >= 0 {
			return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup keys not sorted")
		}

		if !unified {
			desc, err := consumeEventLogLookupV5PostingDesc(decoded, &cursor, h, 0, &postingCursor)
			if err != nil {
				return nil, nil, 0, 0, err
			}
			if wantRecords {
				records = append(records, eventLogLookupV5Record{
					key:      key,
					postings: []eventLogLookupV5PostingDesc{desc},
				})
			}
		} else {
			if cursor >= len(decoded) {
				return nil, nil, 0, 0, io.ErrUnexpectedEOF
			}
			mask := decoded[cursor]
			cursor++
			if mask == 0 || mask&0xe0 != 0 {
				return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup invalid topic posMask")
			}
			posScratch = posScratch[:0]
			for p := uint64(0); p < 4; p++ {
				if mask&(1<<p) != 0 {
					posScratch = append(posScratch, p)
				}
			}
			if mask&0x10 != 0 {
				extraCount, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
				if err != nil || extraCount == 0 || extraCount > uint64(len(decoded)-cursor) {
					return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup invalid extra topic positions")
				}
				var prevExtra uint64 = 3
				for e := uint64(0); e < extraCount; e++ {
					p, err := consumeEventLogV4LookupUvarint(decoded, &cursor)
					if err != nil || p <= prevExtra {
						return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup extra topic positions not strictly increasing")
					}
					posScratch = append(posScratch, p)
					prevExtra = p
				}
			}
			var descs []eventLogLookupV5PostingDesc
			if wantRecords {
				descs = make([]eventLogLookupV5PostingDesc, 0, len(posScratch))
			}
			for _, pos := range posScratch {
				desc, err := consumeEventLogLookupV5PostingDesc(decoded, &cursor, h, pos, &postingCursor)
				if err != nil {
					return nil, nil, 0, 0, err
				}
				if wantRecords {
					descs = append(descs, desc)
				}
			}
			if wantRecords {
				records = append(records, eventLogLookupV5Record{
					key:      key,
					postings: descs,
				})
			}
		}
		previous = key
	}
	if cursor != len(decoded) {
		return nil, nil, 0, 0, errors.New("snapshots: V6 compact lookup key block trailing bytes")
	}
	return records, keySlab, block.keyCount, storedLen, nil
}

func readEventLogLookupV5KeySlabWithScratch(file io.ReaderAt, offset, length uint64, h eventLogLookupV5Header, block eventLogLookupV4Block, storedScratch, decodedScratch, slabScratch *[]byte) ([]byte, uint32, uint64, error) {
	_, keySlab, keyCount, storedLen, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, false, storedScratch, decodedScratch, slabScratch)
	if err != nil {
		return nil, 0, 0, err
	}
	return keySlab, keyCount, storedLen, nil
}

func readEventLogLookupV5PackedFrameEntry(file io.ReaderAt, sectionOffset uint64, h eventLogLookupV5Header, frameIdx uint64) (eventLogLookupV5PackedFrame, error) {
	if frameIdx >= h.packedFrameCount {
		return eventLogLookupV5PackedFrame{}, errors.New("snapshots: V6 compact lookup packed frame outside directory")
	}
	var raw [eventLogLookupV5PackedFrameEntry]byte
	off := h.packedFrameDirOffset(sectionOffset) + frameIdx*eventLogLookupV5PackedFrameEntry
	if _, err := file.ReadAt(raw[:], int64(off)); err != nil {
		return eventLogLookupV5PackedFrame{}, err
	}
	return eventLogLookupV5PackedFrame{
		dataOff: binary.BigEndian.Uint64(raw[0:8]),
		dataLen: binary.BigEndian.Uint32(raw[8:12]),
		crc32:   binary.BigEndian.Uint32(raw[12:16]),
	}, nil
}

func eventLogLookupV5PackedFrameRawLen(h eventLogLookupV5Header, frameIdx uint64) uint64 {
	start := frameIdx << eventLogLookupV5PackedFrameShift
	rem := h.packedPostingRawLen - start
	if rem > uint64(h.packedFrameRawSize) {
		return uint64(h.packedFrameRawSize)
	}
	return rem
}

func decodeEventLogLookupV5PackedFrame(file io.ReaderAt, sectionOffset uint64, h eventLogLookupV5Header, frameIdx uint64, storedScratch, decodedScratch *[]byte) ([]byte, error) {
	entry, err := readEventLogLookupV5PackedFrameEntry(file, sectionOffset, h, frameIdx)
	if err != nil {
		return nil, err
	}
	wantRawLen := eventLogLookupV5PackedFrameRawLen(h, frameIdx)
	storedLen := uint64(entry.dataLen &^ eventLogLookupV5StoredRaw)
	if entry.dataOff > h.packedPostingDataLen || storedLen > h.packedPostingDataLen-entry.dataOff {
		return nil, errors.New("snapshots: V6 compact lookup packed frame outside data section")
	}
	if cap(*storedScratch) < int(storedLen) {
		*storedScratch = make([]byte, int(storedLen))
	}
	stored := (*storedScratch)[:int(storedLen)]
	if _, err := file.ReadAt(stored, int64(h.packedPostingDataOffset(sectionOffset)+entry.dataOff)); err != nil {
		return nil, err
	}
	decoded := stored
	if entry.dataLen&eventLogLookupV5StoredRaw == 0 {
		_, decoder, err := cbCodec()
		if err != nil {
			return nil, err
		}
		if cap(*decodedScratch) < int(wantRawLen) {
			*decodedScratch = make([]byte, 0, int(wantRawLen))
		}
		decoded, err = decoder.DecodeAll(stored, (*decodedScratch)[:0])
		if err != nil {
			return nil, err
		}
		*decodedScratch = decoded
	}
	if uint64(len(decoded)) != wantRawLen || crc32.ChecksumIEEE(decoded) != entry.crc32 {
		return nil, errors.New("snapshots: V6 compact lookup packed frame checksum mismatch")
	}
	return decoded, nil
}

func readEventLogLookupV5BigChunkEntry(file io.ReaderAt, sectionOffset uint64, h eventLogLookupV5Header, chunkIdx uint64) (eventLogLookupV5BigChunk, error) {
	if chunkIdx >= h.bigChunkCount {
		return eventLogLookupV5BigChunk{}, errors.New("snapshots: V6 compact lookup big chunk outside directory")
	}
	var raw [eventLogLookupV5BigChunkEntry]byte
	off := h.bigChunkDirOffset(sectionOffset) + chunkIdx*eventLogLookupV5BigChunkEntry
	if _, err := file.ReadAt(raw[:], int64(off)); err != nil {
		return eventLogLookupV5BigChunk{}, err
	}
	return eventLogLookupV5BigChunk{
		firstRow: binary.BigEndian.Uint64(raw[0:8]),
		lastRow:  binary.BigEndian.Uint64(raw[8:16]),
		dataOff:  binary.BigEndian.Uint64(raw[16:24]),
		dataLen:  binary.BigEndian.Uint32(raw[24:28]),
		rawLen:   binary.BigEndian.Uint32(raw[28:32]),
		count:    binary.BigEndian.Uint32(raw[32:36]),
		crc32:    binary.BigEndian.Uint32(raw[36:40]),
	}, nil
}

func decodeEventLogLookupV5BigChunk(file io.ReaderAt, sectionOffset uint64, h eventLogLookupV5Header, chunk eventLogLookupV5BigChunk, storedScratch, decodedScratch *[]byte) ([]byte, error) {
	storedLen := uint64(chunk.dataLen &^ eventLogLookupV5StoredRaw)
	if chunk.dataOff > h.bigChunkDataLen || storedLen > h.bigChunkDataLen-chunk.dataOff {
		return nil, errors.New("snapshots: V6 compact lookup big chunk outside data section")
	}
	if chunk.count == 0 || chunk.count > eventLogLookupV5BigChunkRows || chunk.firstRow > chunk.lastRow {
		return nil, errors.New("snapshots: V6 compact lookup big chunk metadata invalid")
	}
	if cap(*storedScratch) < int(storedLen) {
		*storedScratch = make([]byte, int(storedLen))
	}
	stored := (*storedScratch)[:int(storedLen)]
	if _, err := file.ReadAt(stored, int64(h.bigChunkDataOffset(sectionOffset)+chunk.dataOff)); err != nil {
		return nil, err
	}
	decoded := stored
	if chunk.dataLen&eventLogLookupV5StoredRaw == 0 {
		_, decoder, err := cbCodec()
		if err != nil {
			return nil, err
		}
		if cap(*decodedScratch) < int(chunk.rawLen) {
			*decodedScratch = make([]byte, 0, int(chunk.rawLen))
		}
		decoded, err = decoder.DecodeAll(stored, (*decodedScratch)[:0])
		if err != nil {
			return nil, err
		}
		*decodedScratch = decoded
	}
	if uint64(len(decoded)) != uint64(chunk.rawLen) || crc32.ChecksumIEEE(decoded) != chunk.crc32 {
		return nil, errors.New("snapshots: V6 compact lookup big chunk checksum mismatch")
	}
	return decoded, nil
}

func decodeEventLogLookupV5DeltaSliceInRange(raw []byte, count, maxRows, fromRow, toRow uint64, dst []uint64) ([]uint64, error) {
	br := bytes.NewReader(raw)
	var previous uint64
	for i := uint64(0); i < count; i++ {
		value, err := binary.ReadUvarint(br)
		if err != nil {
			return nil, err
		}
		if i > 0 {
			if value == 0 || math.MaxUint64-previous < value {
				return nil, errors.New("snapshots: V6 compact lookup posting delta invalid")
			}
			value += previous
		}
		if value >= maxRows {
			return nil, errors.New("snapshots: V6 compact lookup posting row outside segment")
		}
		if value >= fromRow && value < toRow {
			dst = append(dst, value)
		}
		previous = value
	}
	if br.Len() != 0 {
		return nil, errors.New("snapshots: V6 compact lookup posting trailing bytes")
	}
	return dst, nil
}

func readEventLogLookupV5DescRowsInRange(file io.ReaderAt, sectionOffset uint64, h eventLogLookupV5Header, desc eventLogLookupV5PostingDesc, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	if fromRow >= toRow {
		return nil, nil
	}
	switch desc.kind {
	case eventLogLookupV5TagInline:
		if desc.inlineRow >= maxRows {
			return nil, errors.New("snapshots: V6 compact lookup inline row outside segment")
		}
		if desc.inlineRow < fromRow || desc.inlineRow >= toRow {
			return nil, nil
		}
		return []uint64{desc.inlineRow}, nil

	case eventLogLookupV5TagPacked:
		if desc.count > maxRows {
			return nil, errors.New("snapshots: V6 compact lookup packed count exceeds segment rows")
		}
		firstFrame := desc.postingOff >> eventLogLookupV5PackedFrameShift
		lastFrame := (desc.postingOff + desc.postingRawLen - 1) >> eventLogLookupV5PackedFrameShift
		var storedScratch, decodedScratch []byte
		var raw []byte
		if firstFrame == lastFrame {
			frameBytes, err := decodeEventLogLookupV5PackedFrame(file, sectionOffset, h, firstFrame, &storedScratch, &decodedScratch)
			if err != nil {
				return nil, err
			}
			innerStart := desc.postingOff - (firstFrame << eventLogLookupV5PackedFrameShift)
			raw = frameBytes[innerStart : innerStart+desc.postingRawLen]
		} else {
			raw = make([]byte, 0, desc.postingRawLen)
			rem := desc.postingRawLen
			curOff := desc.postingOff
			for f := firstFrame; f <= lastFrame; f++ {
				frameBytes, err := decodeEventLogLookupV5PackedFrame(file, sectionOffset, h, f, &storedScratch, &decodedScratch)
				if err != nil {
					return nil, err
				}
				innerStart := curOff - (f << eventLogLookupV5PackedFrameShift)
				take := min(rem, uint64(len(frameBytes))-innerStart)
				raw = append(raw, frameBytes[innerStart:innerStart+take]...)
				curOff += take
				rem -= take
			}
		}
		capRows := eventLogPostingRangeInitialCap(desc.count, maxRows, fromRow, toRow)
		rows, err := decodeEventLogLookupV5DeltaSliceInRange(raw, desc.count, maxRows, fromRow, toRow, make([]uint64, 0, capRows))
		if err != nil {
			return nil, err
		}
		return compactSparseUint64Slice(rows), nil

	case eventLogLookupV5TagBig:
		if desc.count > maxRows {
			return nil, errors.New("snapshots: V6 compact lookup big-key count exceeds segment rows")
		}
		// Binary search bigChunkDir for the first chunk whose lastRow >= fromRow.
		lo, hi := uint64(0), desc.chunkCount
		for lo < hi {
			mid := lo + (hi-lo)/2
			chunk, err := readEventLogLookupV5BigChunkEntry(file, sectionOffset, h, desc.firstChunkIdx+mid)
			if err != nil {
				return nil, err
			}
			if chunk.lastRow < fromRow {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo >= desc.chunkCount {
			return nil, nil
		}
		var rows []uint64
		var storedScratch, decodedScratch []byte
		for idx := lo; idx < desc.chunkCount; idx++ {
			chunk, err := readEventLogLookupV5BigChunkEntry(file, sectionOffset, h, desc.firstChunkIdx+idx)
			if err != nil {
				return nil, err
			}
			if chunk.firstRow >= toRow {
				break
			}
			if chunk.lastRow >= maxRows {
				return nil, errors.New("snapshots: V6 compact lookup big chunk row outside segment")
			}
			raw, err := decodeEventLogLookupV5BigChunk(file, sectionOffset, h, chunk, &storedScratch, &decodedScratch)
			if err != nil {
				return nil, err
			}
			rows, err = decodeEventLogLookupV5DeltaSliceInRange(raw, uint64(chunk.count), maxRows, fromRow, toRow, rows)
			if err != nil {
				return nil, err
			}
		}
		return compactSparseUint64Slice(rows), nil

	default:
		return nil, errors.New("snapshots: V6 compact lookup unknown posting kind")
	}
}

func readEventLogLookupV5RowsInRange(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool, want []byte, maxRows, fromRow, toRow uint64) ([]uint64, error) {
	h, err := readEventLogLookupV5Header(file, offset, length, size, wantKeySize, wantUnified)
	if err != nil {
		return nil, err
	}
	searchKey := want
	var wantPos uint64
	if wantUnified {
		if len(want) != eventLogTopicLookupKeySize {
			return nil, fmt.Errorf("snapshots: V6 unified topic query key length %d, want %d", len(want), eventLogTopicLookupKeySize)
		}
		wantPos = binary.BigEndian.Uint64(want[:8])
		searchKey = want[8:]
	} else if len(want) != wantKeySize {
		return nil, fmt.Errorf("snapshots: V6 lookup query key length %d, want %d", len(want), wantKeySize)
	}
	lo, hi := uint64(0), h.blockCount
	for lo < hi {
		mid := lo + (hi-lo)/2
		block, err := readEventLogLookupV5Block(file, offset, h, mid)
		if err != nil {
			return nil, err
		}
		if bytes.Compare(block.firstKey, searchKey) <= 0 {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == 0 {
		return nil, nil
	}
	block, err := readEventLogLookupV5Block(file, offset, h, lo-1)
	if err != nil {
		return nil, err
	}
	records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, nil, nil, nil)
	if err != nil {
		return nil, err
	}
	idx := sort.Search(len(records), func(i int) bool { return bytes.Compare(records[i].key, searchKey) >= 0 })
	if idx == len(records) || !bytes.Equal(records[idx].key, searchKey) {
		return nil, nil
	}
	rec := records[idx]
	if !wantUnified {
		return readEventLogLookupV5DescRowsInRange(file, offset, h, rec.postings[0], maxRows, fromRow, toRow)
	}
	for _, desc := range rec.postings {
		if desc.pos == wantPos {
			return readEventLogLookupV5DescRowsInRange(file, offset, h, desc, maxRows, fromRow, toRow)
		}
	}
	return nil, nil
}

// readEventLogLookupV5Keys reads sorted keys from keyData only (zero posting
// reads). For unified topic lookups, it reconstructs canonical 40-byte
// (BE64(pos) || topicHash) keys sorted by (pos, topicHash) for the V3 Bloom sidecar.
func readEventLogLookupV5Keys(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool) ([][]byte, error) {
	return readEventLogLookupV5KeysContext(context.Background(), file, offset, length, size, wantKeySize, wantUnified)
}

func readEventLogLookupV5KeysContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool) ([][]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := readEventLogLookupV5Header(file, offset, length, size, wantKeySize, wantUnified)
	if err != nil {
		return nil, err
	}
	var storedScratch, decodedScratch []byte
	var previous []byte
	if !wantUnified {
		keys := make([][]byte, 0, h.keyCount)
		for i := uint64(0); i < h.blockCount; i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			block, err := readEventLogLookupV5Block(file, offset, h, i)
			if err != nil {
				return nil, err
			}
			records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
			if err != nil {
				return nil, err
			}
			for rIdx, rec := range records {
				if rIdx&255 == 0 {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
				}
				if len(previous) != 0 && bytes.Compare(previous, rec.key) >= 0 {
					return nil, errors.New("snapshots: V6 compact lookup blocks not strictly sorted")
				}
				keys = append(keys, append([]byte(nil), rec.key...))
				previous = rec.key
			}
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if uint64(len(keys)) != h.keyCount {
			return nil, errors.New("snapshots: V6 compact lookup key count mismatch")
		}
		return keys, nil
	}

	// Unified topics: bucket 40-byte keys by position; within each bucket keys
	// arrive already strictly sorted by 32-byte topicHash!
	var posBuckets [4][][]byte
	extraBuckets := make(map[uint64][][]byte)
	var seenKeys uint64
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return nil, err
		}
		records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
		if err != nil {
			return nil, err
		}
		for rIdx, rec := range records {
			if rIdx&255 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, rec.key) >= 0 {
				return nil, errors.New("snapshots: V6 compact lookup blocks not strictly sorted")
			}
			for _, d := range rec.postings {
				full := make([]byte, eventLogTopicLookupKeySize)
				binary.BigEndian.PutUint64(full[:8], d.pos)
				copy(full[8:], rec.key)
				if d.pos < 4 {
					posBuckets[d.pos] = append(posBuckets[d.pos], full)
				} else {
					extraBuckets[d.pos] = append(extraBuckets[d.pos], full)
				}
			}
			previous = rec.key
			seenKeys++
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if seenKeys != h.keyCount {
		return nil, errors.New("snapshots: V6 compact lookup key count mismatch")
	}
	total := len(posBuckets[0]) + len(posBuckets[1]) + len(posBuckets[2]) + len(posBuckets[3])
	var extraPositions []uint64
	for p, bucket := range extraBuckets {
		extraPositions = append(extraPositions, p)
		total += len(bucket)
	}
	sort.Slice(extraPositions, func(a, b int) bool { return extraPositions[a] < extraPositions[b] })
	keys := make([][]byte, 0, total)
	for p := 0; p < 4; p++ {
		keys = append(keys, posBuckets[p]...)
	}
	for _, p := range extraPositions {
		keys = append(keys, extraBuckets[p]...)
	}
	return keys, nil
}

func readAllEventLogLookupV5(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool, maxRows uint64) (map[string][]uint64, error) {
	return readAllEventLogLookupV5Context(context.Background(), file, offset, length, size, wantKeySize, wantUnified, maxRows)
}

func readAllEventLogLookupV5Context(ctx context.Context, file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool, maxRows uint64) (map[string][]uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	h, err := readEventLogLookupV5Header(file, offset, length, size, wantKeySize, wantUnified)
	if err != nil {
		return nil, err
	}
	out := make(map[string][]uint64, h.keyCount)
	var storedScratch, decodedScratch []byte
	var previous []byte
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return nil, err
		}
		records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
		if err != nil {
			return nil, err
		}
		for rIdx, rec := range records {
			if rIdx&63 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, rec.key) >= 0 {
				return nil, errors.New("snapshots: V6 compact lookup blocks not strictly sorted")
			}
			for _, desc := range rec.postings {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				rows, err := readEventLogLookupV5DescRowsInRange(file, offset, h, desc, maxRows, 0, maxRows)
				if err != nil {
					return nil, err
				}
				if !wantUnified {
					out[string(rec.key)] = rows
				} else {
					var full [eventLogTopicLookupKeySize]byte
					binary.BigEndian.PutUint64(full[:8], desc.pos)
					copy(full[8:], rec.key)
					out[string(full[:])] = rows
				}
			}
			previous = rec.key
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// eventLogLookupV5PackedStream verifies packed frames sequentially once each
// while serving exact raw byte ranges during CheckEventLogSegment.
type eventLogLookupV5PackedStream struct {
	file           io.ReaderAt
	sectionOffset  uint64
	h              eventLogLookupV5Header
	nextFrameIdx   uint64
	nextDataOff    uint64
	curFrame       []byte
	curFrameOffset uint64
	pos            uint64
	storedScratch  []byte
	decodedScratch []byte
}

func (s *eventLogLookupV5PackedStream) readExact(n uint64, dst *[]byte) ([]byte, error) {
	return s.readExactContext(context.Background(), n, dst)
}

func (s *eventLogLookupV5PackedStream) readExactContext(ctx context.Context, n uint64, dst *[]byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.pos > s.h.packedPostingRawLen || n > s.h.packedPostingRawLen-s.pos {
		return nil, errors.New("snapshots: V6 compact lookup packed posting read past EOF")
	}
	if cap(*dst) < int(n) {
		*dst = make([]byte, int(n))
	}
	out := (*dst)[:int(n)]
	written := uint64(0)
	for written < n {
		if s.pos >= s.curFrameOffset+uint64(len(s.curFrame)) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			entry, err := readEventLogLookupV5PackedFrameEntry(s.file, s.sectionOffset, s.h, s.nextFrameIdx)
			if err != nil {
				return nil, err
			}
			if entry.dataOff != s.nextDataOff {
				return nil, errors.New("snapshots: V6 compact lookup packed frames are not contiguous")
			}
			decoded, err := decodeEventLogLookupV5PackedFrame(s.file, s.sectionOffset, s.h, s.nextFrameIdx, &s.storedScratch, &s.decodedScratch)
			if err != nil {
				return nil, err
			}
			s.curFrameOffset = s.nextFrameIdx << eventLogLookupV5PackedFrameShift
			s.curFrame = decoded
			s.nextDataOff += uint64(entry.dataLen &^ eventLogLookupV5StoredRaw)
			s.nextFrameIdx++
		}
		inner := s.pos - s.curFrameOffset
		take := min(n-written, uint64(len(s.curFrame))-inner)
		copy(out[written:written+take], s.curFrame[inner:inner+take])
		written += take
		s.pos += take
	}
	return out, nil
}

func (s *eventLogLookupV5PackedStream) finish() error {
	if s.pos != s.h.packedPostingRawLen || s.nextFrameIdx != s.h.packedFrameCount || s.nextDataOff != s.h.packedPostingDataLen {
		return errors.New("snapshots: V6 compact lookup packed posting coverage mismatch")
	}
	return nil
}

var testOnEventLogLookupV5BigChunkHook func(chunkIdx uint64)

type eventLogLookupV5BigVerifier struct {
	file           io.ReaderAt
	sectionOffset  uint64
	h              eventLogLookupV5Header
	nextChunkIdx   uint64
	nextDataOff    uint64
	storedScratch  []byte
	decodedScratch []byte
}

func (v *eventLogLookupV5BigVerifier) verify(desc eventLogLookupV5PostingDesc, maxRows uint64, want []uint64) error {
	return v.verifyContext(context.Background(), desc, maxRows, want)
}

func (v *eventLogLookupV5BigVerifier) verifyContext(ctx context.Context, desc eventLogLookupV5PostingDesc, maxRows uint64, want []uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if desc.firstChunkIdx != v.nextChunkIdx {
		return errors.New("snapshots: V6 compact lookup big chunks are not contiguous")
	}
	if desc.count != uint64(len(want)) {
		return fmt.Errorf("snapshots: V6 compact lookup big-key count %d, want %d", desc.count, len(want))
	}
	var cursor uint64
	var prevLastRow uint64
	for c := uint64(0); c < desc.chunkCount; c++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		chunkIdx := v.nextChunkIdx
		entry, err := readEventLogLookupV5BigChunkEntry(v.file, v.sectionOffset, v.h, chunkIdx)
		if err != nil {
			return err
		}
		if entry.dataOff != v.nextDataOff {
			return errors.New("snapshots: V6 compact lookup big chunk data is not contiguous")
		}
		if c > 0 && entry.firstRow <= prevLastRow {
			return errors.New("snapshots: V6 compact lookup big chunk row ranges overlap")
		}
		raw, err := decodeEventLogLookupV5BigChunk(v.file, v.sectionOffset, v.h, entry, &v.storedScratch, &v.decodedScratch)
		if err != nil {
			return err
		}
		if cursor+uint64(entry.count) > uint64(len(want)) {
			return errors.New("snapshots: V6 compact lookup big chunk count exceeds total")
		}
		br := bytes.NewReader(raw)
		var prev uint64
		for i := uint32(0); i < entry.count; i++ {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			val, err := binary.ReadUvarint(br)
			if err != nil {
				return err
			}
			if i > 0 {
				if val == 0 || math.MaxUint64-prev < val {
					return errors.New("snapshots: V6 compact lookup big chunk delta invalid")
				}
				val += prev
			}
			if val >= maxRows || val != want[cursor] {
				return fmt.Errorf("snapshots: V6 compact lookup big chunk row %d, want %d", val, want[cursor])
			}
			if i == 0 && val != entry.firstRow {
				return errors.New("snapshots: V6 compact lookup big chunk firstRow mismatch")
			}
			prev = val
			cursor++
		}
		if br.Len() != 0 || prev != entry.lastRow {
			return errors.New("snapshots: V6 compact lookup big chunk lastRow or trailing bytes mismatch")
		}
		prevLastRow = entry.lastRow
		v.nextDataOff += uint64(entry.dataLen &^ eventLogLookupV5StoredRaw)
		v.nextChunkIdx++
		if hook := testOnEventLogLookupV5BigChunkHook; hook != nil {
			hook(chunkIdx)
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cursor != uint64(len(want)) {
		return errors.New("snapshots: V6 compact lookup big-key total rows mismatch")
	}
	return nil
}

func (v *eventLogLookupV5BigVerifier) finish() error {
	if v.nextChunkIdx != v.h.bigChunkCount || v.nextDataOff != v.h.bigChunkDataLen {
		return errors.New("snapshots: V6 compact lookup big-chunk coverage mismatch")
	}
	return nil
}

func verifyEventLogLookupV5PostingDesc(desc eventLogLookupV5PostingDesc, maxRows uint64, want []uint64, packed *eventLogLookupV5PackedStream, big *eventLogLookupV5BigVerifier, scratch *[]byte) error {
	return verifyEventLogLookupV5PostingDescContext(context.Background(), desc, maxRows, want, packed, big, scratch)
}

func verifyEventLogLookupV5PostingDescContext(ctx context.Context, desc eventLogLookupV5PostingDesc, maxRows uint64, want []uint64, packed *eventLogLookupV5PackedStream, big *eventLogLookupV5BigVerifier, scratch *[]byte) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(want) == 0 {
		return errors.New("snapshots: V6 compact lookup dictionary entry is unused")
	}
	switch desc.kind {
	case eventLogLookupV5TagInline:
		if len(want) != 1 || desc.inlineRow >= maxRows || desc.inlineRow != want[0] {
			return fmt.Errorf("snapshots: V6 compact lookup inline row %d, want %v", desc.inlineRow, want)
		}
		return nil
	case eventLogLookupV5TagPacked:
		if desc.count != uint64(len(want)) {
			return fmt.Errorf("snapshots: V6 compact lookup packed count %d, want %d", desc.count, len(want))
		}
		if desc.postingOff != packed.pos {
			return errors.New("snapshots: V6 compact lookup packed posting offset mismatch")
		}
		raw, err := packed.readExactContext(ctx, desc.postingRawLen, scratch)
		if err != nil {
			return err
		}
		br := bytes.NewReader(raw)
		var prev uint64
		for i, wantRow := range want {
			if i&255 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			val, err := binary.ReadUvarint(br)
			if err != nil {
				return err
			}
			if i > 0 {
				if val == 0 || math.MaxUint64-prev < val {
					return errors.New("snapshots: V6 compact lookup packed delta invalid")
				}
				val += prev
			}
			if val >= maxRows || val != wantRow {
				return fmt.Errorf("snapshots: V6 compact lookup packed row %d, want %d", val, wantRow)
			}
			prev = val
		}
		if br.Len() != 0 {
			return errors.New("snapshots: V6 compact lookup packed trailing bytes")
		}
		return nil
	case eventLogLookupV5TagBig:
		return big.verifyContext(ctx, desc, maxRows, want)
	default:
		return errors.New("snapshots: V6 compact lookup unknown posting kind")
	}
}

func checkEventLogLookupV5AddressPostings(file io.ReaderAt, offset, length, size uint64, maxRows uint64, expected eventLogV4ExpectedPostings) error {
	return checkEventLogLookupV5AddressPostingsContext(context.Background(), file, offset, length, size, maxRows, expected)
}

func checkEventLogLookupV5AddressPostingsContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, maxRows uint64, expected eventLogV4ExpectedPostings) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h, err := readEventLogLookupV5Header(file, offset, length, size, eventLogAddressLookupKeySize, false)
	if err != nil {
		return err
	}
	if h.keyCount != expected.keyCount() {
		return fmt.Errorf("snapshots: V6 address lookup key count %d, want %d", h.keyCount, expected.keyCount())
	}
	expectedKeyOff := h.keyDataOffset(offset)
	packed := &eventLogLookupV5PackedStream{file: file, sectionOffset: offset, h: h}
	big := &eventLogLookupV5BigVerifier{file: file, sectionOffset: offset, h: h}
	var storedScratch, decodedScratch, postingScratch []byte
	var previous []byte
	var keyID uint64
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return err
		}
		storedLen := uint64(block.dataLen &^ eventLogLookupV5StoredRaw)
		if block.dataOff != expectedKeyOff {
			return errors.New("snapshots: V6 address lookup key blocks are not contiguous")
		}
		if block.basePostingOff != packed.pos {
			return errors.New("snapshots: V6 address lookup block base posting offset mismatch")
		}
		expectedKeyOff += storedLen
		records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
		if err != nil {
			return err
		}
		for rIdx, rec := range records {
			if rIdx&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, rec.key) >= 0 {
				return errors.New("snapshots: V6 address lookup blocks are not strictly sorted")
			}
			if err := verifyEventLogLookupV5PostingDescContext(ctx, rec.postings[0], maxRows, expected.rowsFor(keyID), packed, big, &postingScratch); err != nil {
				return fmt.Errorf("snapshots: V6 address lookup id %d: %w", keyID, err)
			}
			previous = append(previous[:0], rec.key...)
			keyID++
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if keyID != h.keyCount || expectedKeyOff != h.keyDataOffset(offset)+h.keyDataLen {
		return errors.New("snapshots: V6 address lookup key coverage mismatch")
	}
	if err := packed.finish(); err != nil {
		return err
	}
	return big.finish()
}

type eventLogV6UnifiedTopicPosKey struct {
	topicID uint64
	pos     uint64
}

type eventLogV6ExpectedUnifiedTopics struct {
	keyCount    uint64
	posCount    uint64
	offsets4    [][4]uint64 // start offset in rows for pos 0..3
	ends4       [][4]uint64 // end offset in rows for pos 0..3
	extraRanges map[eventLogV6UnifiedTopicPosKey][2]uint64
	extraCount  map[uint64]int
	rows        []uint64
}

func allocateEventLogV6UnifiedTopics(counts4 [][4]uint64, extraCounts map[eventLogV6UnifiedTopicPosKey]uint64) (*eventLogV6ExpectedUnifiedTopics, error) {
	out := &eventLogV6ExpectedUnifiedTopics{
		keyCount: uint64(len(counts4)),
		offsets4: make([][4]uint64, len(counts4)),
		ends4:    make([][4]uint64, len(counts4)),
	}
	var total uint64
	for id := range counts4 {
		for p := 0; p < 4; p++ {
			c := counts4[id][p]
			if c == 0 {
				continue
			}
			if c > math.MaxUint64-total {
				return nil, errors.New("snapshots: V6 unified topic posting total overflow")
			}
			out.offsets4[id][p] = total
			total += c
			out.ends4[id][p] = total
			out.posCount++
		}
	}
	if len(extraCounts) > 0 {
		out.extraRanges = make(map[eventLogV6UnifiedTopicPosKey][2]uint64, len(extraCounts))
		out.extraCount = make(map[uint64]int)
		keys := make([]eventLogV6UnifiedTopicPosKey, 0, len(extraCounts))
		for k := range extraCounts {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].topicID != keys[j].topicID {
				return keys[i].topicID < keys[j].topicID
			}
			return keys[i].pos < keys[j].pos
		})
		for _, k := range keys {
			c := extraCounts[k]
			if c == 0 {
				continue
			}
			if c > math.MaxUint64-total {
				return nil, errors.New("snapshots: V6 unified topic extra posting total overflow")
			}
			out.extraRanges[k] = [2]uint64{total, total + c}
			total += c
			out.extraCount[k.topicID]++
			out.posCount++
		}
	}
	if total > uint64(math.MaxInt/8) {
		return nil, errors.New("snapshots: V6 unified topic posting array exceeds platform limits")
	}
	out.rows = make([]uint64, int(total))
	return out, nil
}

func (e *eventLogV6ExpectedUnifiedTopics) rowsFor(topicID, pos uint64) []uint64 {
	if topicID >= e.keyCount {
		return nil
	}
	if pos < 4 {
		s, end := e.offsets4[topicID][pos], e.ends4[topicID][pos]
		if s == end {
			return nil
		}
		return e.rows[s:end]
	}
	rng, ok := e.extraRanges[eventLogV6UnifiedTopicPosKey{topicID: topicID, pos: pos}]
	if !ok || rng[0] == rng[1] {
		return nil
	}
	return e.rows[rng[0]:rng[1]]
}

func (e *eventLogV6ExpectedUnifiedTopics) expectedPosCountFor(topicID uint64) int {
	if topicID >= e.keyCount {
		return 0
	}
	n := 0
	for p := 0; p < 4; p++ {
		if e.ends4[topicID][p] > e.offsets4[topicID][p] {
			n++
		}
	}
	if e.extraCount != nil {
		n += e.extraCount[topicID]
	}
	return n
}

func checkEventLogLookupV5UnifiedTopicPostings(file io.ReaderAt, offset, length, size uint64, maxRows uint64, expected *eventLogV6ExpectedUnifiedTopics) error {
	return checkEventLogLookupV5UnifiedTopicPostingsContext(context.Background(), file, offset, length, size, maxRows, expected)
}

func checkEventLogLookupV5UnifiedTopicPostingsContext(ctx context.Context, file io.ReaderAt, offset, length, size uint64, maxRows uint64, expected *eventLogV6ExpectedUnifiedTopics) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	h, err := readEventLogLookupV5Header(file, offset, length, size, 32, true)
	if err != nil {
		return err
	}
	if h.keyCount != expected.keyCount {
		return fmt.Errorf("snapshots: V6 topic lookup key count %d, want %d", h.keyCount, expected.keyCount)
	}
	expectedKeyOff := h.keyDataOffset(offset)
	packed := &eventLogLookupV5PackedStream{file: file, sectionOffset: offset, h: h}
	big := &eventLogLookupV5BigVerifier{file: file, sectionOffset: offset, h: h}
	var storedScratch, decodedScratch, postingScratch []byte
	var previous []byte
	var keyID, verifiedPosEntries uint64
	for i := uint64(0); i < h.blockCount; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return err
		}
		storedLen := uint64(block.dataLen &^ eventLogLookupV5StoredRaw)
		if block.dataOff != expectedKeyOff {
			return errors.New("snapshots: V6 topic lookup key blocks are not contiguous")
		}
		if block.basePostingOff != packed.pos {
			return errors.New("snapshots: V6 topic lookup block base posting offset mismatch")
		}
		expectedKeyOff += storedLen
		records, _, _, _, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
		if err != nil {
			return err
		}
		for rIdx, rec := range records {
			if rIdx&63 == 0 {
				if err := ctx.Err(); err != nil {
					return err
				}
			}
			if len(previous) != 0 && bytes.Compare(previous, rec.key) >= 0 {
				return errors.New("snapshots: V6 topic lookup blocks are not strictly sorted")
			}
			wantPosCount := expected.expectedPosCountFor(keyID)
			if len(rec.postings) != wantPosCount {
				return fmt.Errorf("snapshots: V6 topic lookup id %d position count %d, want %d", keyID, len(rec.postings), wantPosCount)
			}
			for _, desc := range rec.postings {
				want := expected.rowsFor(keyID, desc.pos)
				if err := verifyEventLogLookupV5PostingDescContext(ctx, desc, maxRows, want, packed, big, &postingScratch); err != nil {
					return fmt.Errorf("snapshots: V6 topic lookup id %d pos %d: %w", keyID, desc.pos, err)
				}
				verifiedPosEntries++
			}
			previous = append(previous[:0], rec.key...)
			keyID++
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if keyID != h.keyCount || verifiedPosEntries != expected.posCount || expectedKeyOff != h.keyDataOffset(offset)+h.keyDataLen {
		return errors.New("snapshots: V6 topic lookup coverage mismatch")
	}
	if err := packed.finish(); err != nil {
		return err
	}
	return big.finish()
}

func maxEventLogLookupV5KeyAtRead(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool) (uint64, error) {
	h, err := readEventLogLookupV5Header(file, offset, length, size, wantKeySize, wantUnified)
	if err != nil {
		return 0, err
	}
	entrySize := uint64(wantKeySize + eventLogLookupV5BlockTail)
	var maximum uint64
	for i := uint64(0); i < h.blockCount; i++ {
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return 0, err
		}
		maximum = max(maximum, entrySize+uint64(block.dataLen&^eventLogLookupV5StoredRaw))
	}
	return maximum, nil
}

func maxEventLogLookupV5Read(file io.ReaderAt, offset, length, size uint64, wantKeySize int, wantUnified bool) (uint64, error) {
	h, err := readEventLogLookupV5Header(file, offset, length, size, wantKeySize, wantUnified)
	if err != nil {
		return 0, err
	}
	entrySize := uint64(wantKeySize + eventLogLookupV5BlockTail)
	var searchReads uint64
	for n := h.blockCount; n > 0; n >>= 1 {
		searchReads += entrySize
	}
	var maximum uint64
	var storedScratch, decodedScratch []byte
	for i := uint64(0); i < h.blockCount; i++ {
		block, err := readEventLogLookupV5Block(file, offset, h, i)
		if err != nil {
			return 0, err
		}
		records, _, _, storedBytes, err := decodeEventLogLookupV5BlockWithScratch(file, offset, length, h, block, true, &storedScratch, &decodedScratch, nil)
		if err != nil {
			return 0, err
		}
		for _, rec := range records {
			for _, desc := range rec.postings {
				var postingBytes uint64
				switch desc.kind {
				case eventLogLookupV5TagPacked:
					firstFrame := desc.postingOff >> eventLogLookupV5PackedFrameShift
					lastFrame := (desc.postingOff + desc.postingRawLen - 1) >> eventLogLookupV5PackedFrameShift
					for f := firstFrame; f <= lastFrame; f++ {
						pf, err := readEventLogLookupV5PackedFrameEntry(file, offset, h, f)
						if err != nil {
							return 0, err
						}
						postingBytes += eventLogLookupV5PackedFrameEntry + uint64(pf.dataLen&^eventLogLookupV5StoredRaw)
					}
				case eventLogLookupV5TagBig:
					for c := uint64(0); c < desc.chunkCount; c++ {
						bc, err := readEventLogLookupV5BigChunkEntry(file, offset, h, desc.firstChunkIdx+c)
						if err != nil {
							return 0, err
						}
						postingBytes += eventLogLookupV5BigChunkEntry + uint64(bc.dataLen&^eventLogLookupV5StoredRaw)
					}
				}
				maximum = max(maximum, searchReads+entrySize+storedBytes+postingBytes)
			}
		}
	}
	return maximum, nil
}
