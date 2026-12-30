package archivejournal

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"

	"github.com/tronprotocol/go-tron/common"
	"github.com/tronprotocol/go-tron/core/rawdb"
	"github.com/tronprotocol/go-tron/core/state/kvdomains"
)

const (
	FormatVersion uint32 = 1

	ExtentHeaderSize         = 64
	ExtentFooterSize         = 64
	BlockDirEntrySize        = 72
	StateFrameHeaderSize     = 80
	CallTraceFrameHeaderSize = 80

	StateFrameMagic     uint32 = 0x47545346 // "GTSF"
	CallTraceFrameMagic uint32 = 0x47544346 // "GTCF"

	// MaxFramePayloadBytes caps single-block frame payloads so corrupted length
	// fields fail closed before allocating huge buffers, while comfortably
	// supporting dense mainnet blocks with multi-MB drax-0 payloads.
	MaxFramePayloadBytes = 256 << 20

	// MaxBlockDirCount caps BlockDir entries per extent (1M blocks = 72 MiB).
	MaxBlockDirCount = 1 << 20

	// FooterFlagEpochComplete marks a CallTrace extent whose terminal block is
	// the exact end of its 65,536-block epoch.
	FooterFlagEpochComplete uint32 = 1 << 0
)

// StreamKind identifies which append-only journal stream owns an extent.
type StreamKind uint32

const (
	StreamState     StreamKind = 1
	StreamCallTrace StreamKind = 2
)

func (k StreamKind) String() string {
	switch k {
	case StreamState:
		return "state"
	case StreamCallTrace:
		return "calltrace"
	default:
		return fmt.Sprintf("unknown(%d)", uint32(k))
	}
}

var (
	StateExtentMagic     = [8]byte{'g', 't', 'j', 's', 'r', 'n', '0', '1'}
	CallTraceExtentMagic = [8]byte{'g', 't', 'j', 'c', 'r', 'n', '0', '1'}
	SealedFooterMagic    = [8]byte{'g', 't', 'j', 'e', 'n', 'd', '0', '1'}

	castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	ErrCorruptHeader      = errors.New("archivejournal: corrupt extent header")
	ErrCorruptFrame       = errors.New("archivejournal: corrupt block frame")
	ErrCorruptFooter      = errors.New("archivejournal: corrupt extent footer")
	ErrCorruptBlockDir    = errors.New("archivejournal: corrupt extent block directory")
	ErrCoverageGap        = errors.New("archivejournal: missing block coverage gap")
	ErrNonMonotonicBlock  = errors.New("archivejournal: non-monotonic block or txNum order")
	ErrJournalClosed      = errors.New("archivejournal: journal closed")
	ErrUnpublishedPending = errors.New("archivejournal: pending writes must be synced and published first")
)

// ExtentHeader is the fixed 64-byte header at offset 0 of every .sjrn/.cjrn file.
type ExtentHeader struct {
	Version   uint32
	Kind      StreamKind
	Seq       uint64
	FromBlock uint64
	FromTxNum uint64
	EpochID   uint64
}

func EncodeExtentHeader(h ExtentHeader) [ExtentHeaderSize]byte {
	var raw [ExtentHeaderSize]byte
	if h.Kind == StreamCallTrace {
		copy(raw[0:8], CallTraceExtentMagic[:])
	} else {
		copy(raw[0:8], StateExtentMagic[:])
	}
	ver := h.Version
	if ver == 0 {
		ver = FormatVersion
	}
	binary.BigEndian.PutUint32(raw[8:12], ver)
	binary.BigEndian.PutUint32(raw[12:16], uint32(h.Kind))
	binary.BigEndian.PutUint64(raw[16:24], h.Seq)
	binary.BigEndian.PutUint64(raw[24:32], h.FromBlock)
	binary.BigEndian.PutUint64(raw[32:40], h.FromTxNum)
	binary.BigEndian.PutUint64(raw[40:48], h.EpochID)
	// raw[48:60] reserved zeroes
	binary.BigEndian.PutUint32(raw[60:64], crc32.Checksum(raw[:60], castagnoliTable))
	return raw
}

func DecodeExtentHeader(raw []byte) (ExtentHeader, error) {
	if len(raw) != ExtentHeaderSize {
		return ExtentHeader{}, fmt.Errorf("%w: size %d != %d", ErrCorruptHeader, len(raw), ExtentHeaderSize)
	}
	wantCRC := binary.BigEndian.Uint32(raw[60:64])
	if crc32.Checksum(raw[:60], castagnoliTable) != wantCRC {
		return ExtentHeader{}, fmt.Errorf("%w: crc32c mismatch", ErrCorruptHeader)
	}
	ver := binary.BigEndian.Uint32(raw[8:12])
	if ver != FormatVersion {
		return ExtentHeader{}, fmt.Errorf("%w: unsupported version %d", ErrCorruptHeader, ver)
	}
	kind := StreamKind(binary.BigEndian.Uint32(raw[12:16]))
	switch kind {
	case StreamState:
		if !bytes.Equal(raw[0:8], StateExtentMagic[:]) {
			return ExtentHeader{}, fmt.Errorf("%w: state magic mismatch", ErrCorruptHeader)
		}
	case StreamCallTrace:
		if !bytes.Equal(raw[0:8], CallTraceExtentMagic[:]) {
			return ExtentHeader{}, fmt.Errorf("%w: calltrace magic mismatch", ErrCorruptHeader)
		}
	default:
		return ExtentHeader{}, fmt.Errorf("%w: unknown stream kind %d", ErrCorruptHeader, kind)
	}
	for i := 48; i < 60; i++ {
		if raw[i] != 0 {
			return ExtentHeader{}, fmt.Errorf("%w: non-zero reserved byte", ErrCorruptHeader)
		}
	}
	seq := binary.BigEndian.Uint64(raw[16:24])
	if seq == 0 {
		return ExtentHeader{}, fmt.Errorf("%w: zero extent seq", ErrCorruptHeader)
	}
	return ExtentHeader{
		Version:   ver,
		Kind:      kind,
		Seq:       seq,
		FromBlock: binary.BigEndian.Uint64(raw[24:32]),
		FromTxNum: binary.BigEndian.Uint64(raw[32:40]),
		EpochID:   binary.BigEndian.Uint64(raw[40:48]),
	}, nil
}

// BlockMeta describes one block frame inside a journal extent (72B on disk).
type BlockMeta struct {
	BlockNum   uint64
	BlockHash  common.Hash
	BeginTxNum uint64
	EndTxNum   uint64
	FrameOff   uint64
	FrameLen   uint32
	RowCount   uint32
}

// EncodeBlockDir encodes BlockMeta entries and returns (bytes, crc32c).
func EncodeBlockDir(blocks []BlockMeta) ([]byte, uint32) {
	raw := make([]byte, len(blocks)*BlockDirEntrySize)
	for i, b := range blocks {
		off := i * BlockDirEntrySize
		binary.BigEndian.PutUint64(raw[off:off+8], b.BlockNum)
		copy(raw[off+8:off+40], b.BlockHash[:])
		binary.BigEndian.PutUint64(raw[off+40:off+48], b.BeginTxNum)
		binary.BigEndian.PutUint64(raw[off+48:off+56], b.EndTxNum)
		binary.BigEndian.PutUint64(raw[off+56:off+64], b.FrameOff)
		binary.BigEndian.PutUint32(raw[off+64:off+68], b.FrameLen)
		binary.BigEndian.PutUint32(raw[off+68:off+72], b.RowCount)
	}
	return raw, crc32.Checksum(raw, castagnoliTable)
}

func DecodeBlockDir(raw []byte, count uint32, wantCRC uint32) ([]BlockMeta, error) {
	if count > MaxBlockDirCount {
		return nil, fmt.Errorf("%w: count %d exceeds max %d", ErrCorruptBlockDir, count, MaxBlockDirCount)
	}
	if uint64(len(raw)) != uint64(count)*BlockDirEntrySize {
		return nil, fmt.Errorf("%w: length %d != %d", ErrCorruptBlockDir, len(raw), uint64(count)*BlockDirEntrySize)
	}
	if crc32.Checksum(raw, castagnoliTable) != wantCRC {
		return nil, fmt.Errorf("%w: crc32c mismatch", ErrCorruptBlockDir)
	}
	out := make([]BlockMeta, count)
	for i := uint32(0); i < count; i++ {
		off := int(i) * BlockDirEntrySize
		var h common.Hash
		copy(h[:], raw[off+8:off+40])
		out[i] = BlockMeta{
			BlockNum:   binary.BigEndian.Uint64(raw[off : off+8]),
			BlockHash:  h,
			BeginTxNum: binary.BigEndian.Uint64(raw[off+40 : off+48]),
			EndTxNum:   binary.BigEndian.Uint64(raw[off+48 : off+56]),
			FrameOff:   binary.BigEndian.Uint64(raw[off+56 : off+64]),
			FrameLen:   binary.BigEndian.Uint32(raw[off+64 : off+68]),
			RowCount:   binary.BigEndian.Uint32(raw[off+68 : off+72]),
		}
		if out[i].EndTxNum < out[i].BeginTxNum {
			return nil, fmt.Errorf("%w: inverted tx range at block %d", ErrCorruptBlockDir, out[i].BlockNum)
		}
		if out[i].FrameLen > MaxFramePayloadBytes+StateFrameHeaderSize || out[i].FrameOff > math.MaxInt64-uint64(out[i].FrameLen) {
			return nil, fmt.Errorf("%w: invalid frame bounds for block %d", ErrCorruptBlockDir, out[i].BlockNum)
		}
		if i > 0 && (out[i-1].BlockNum == math.MaxUint64 || out[i].BlockNum != out[i-1].BlockNum+1) {
			return nil, fmt.Errorf("%w: non-contiguous block %d after %d", ErrCorruptBlockDir, out[i].BlockNum, out[i-1].BlockNum)
		}
	}
	return out, nil
}

// ExtentFooter is the fixed 64-byte trailer appended at the end of a sealed extent.
type ExtentFooter struct {
	ToBlock          uint64
	ToTxNum          uint64
	RecordCount      uint64
	LogicalPrevBytes uint64
	BlockDirOff      uint64
	BlockCount       uint32
	BlockDirCRC32C   uint32
	Flags            uint32
}

func EncodeExtentFooter(f ExtentFooter) [ExtentFooterSize]byte {
	var raw [ExtentFooterSize]byte
	copy(raw[0:8], SealedFooterMagic[:])
	binary.BigEndian.PutUint64(raw[8:16], f.ToBlock)
	binary.BigEndian.PutUint64(raw[16:24], f.ToTxNum)
	binary.BigEndian.PutUint64(raw[24:32], f.RecordCount)
	binary.BigEndian.PutUint64(raw[32:40], f.LogicalPrevBytes)
	binary.BigEndian.PutUint64(raw[40:48], f.BlockDirOff)
	binary.BigEndian.PutUint32(raw[48:52], f.BlockCount)
	binary.BigEndian.PutUint32(raw[52:56], f.BlockDirCRC32C)
	binary.BigEndian.PutUint32(raw[56:60], f.Flags)
	binary.BigEndian.PutUint32(raw[60:64], crc32.Checksum(raw[:60], castagnoliTable))
	return raw
}

func DecodeExtentFooter(raw []byte) (ExtentFooter, error) {
	if len(raw) != ExtentFooterSize {
		return ExtentFooter{}, fmt.Errorf("%w: size %d != %d", ErrCorruptFooter, len(raw), ExtentFooterSize)
	}
	if !bytes.Equal(raw[0:8], SealedFooterMagic[:]) {
		return ExtentFooter{}, fmt.Errorf("%w: magic mismatch", ErrCorruptFooter)
	}
	wantCRC := binary.BigEndian.Uint32(raw[60:64])
	if crc32.Checksum(raw[:60], castagnoliTable) != wantCRC {
		return ExtentFooter{}, fmt.Errorf("%w: crc32c mismatch", ErrCorruptFooter)
	}
	return ExtentFooter{
		ToBlock:          binary.BigEndian.Uint64(raw[8:16]),
		ToTxNum:          binary.BigEndian.Uint64(raw[16:24]),
		RecordCount:      binary.BigEndian.Uint64(raw[24:32]),
		LogicalPrevBytes: binary.BigEndian.Uint64(raw[32:40]),
		BlockDirOff:      binary.BigEndian.Uint64(raw[40:48]),
		BlockCount:       binary.BigEndian.Uint32(raw[48:52]),
		BlockDirCRC32C:   binary.BigEndian.Uint32(raw[52:56]),
		Flags:            binary.BigEndian.Uint32(raw[56:60]),
	}, nil
}

// AppendLogicalKey encodes the canonical V7/V13 binary lookup key matching
// snapshots.appendStateDomainChangeBinaryAccessorLookupKey byte-for-byte:
//
//	flatDomain(1B) || ownerAccountID(20B) [|| generation(8B BE) || domain(2B BE) || key]
func AppendLogicalKey(dst []byte, flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, key []byte) []byte {
	id := owner.AccountID()
	required := 1 + len(id)
	if flatDomain == rawdb.StateFlatDomainKVLatest {
		required += 8 + 2 + len(key)
	}
	if cap(dst)-len(dst) < required {
		grown := make([]byte, len(dst), len(dst)+required)
		copy(grown, dst)
		dst = grown
	}
	dst = append(dst, byte(flatDomain))
	dst = append(dst, id[:]...)
	if flatDomain == rawdb.StateFlatDomainKVLatest {
		var genBuf [8]byte
		binary.BigEndian.PutUint64(genBuf[:], generation)
		dst = append(dst, genBuf[:]...)
		var domBuf [2]byte
		binary.BigEndian.PutUint16(domBuf[:], uint16(domain))
		dst = append(dst, domBuf[:]...)
		dst = append(dst, key...)
	}
	return dst
}

// EncodeLogicalKey allocates and returns the canonical V7/V13 logical key.
func EncodeLogicalKey(flatDomain rawdb.StateFlatDomain, owner common.Address, generation uint64, domain kvdomains.KVDomain, key []byte) []byte {
	return AppendLogicalKey(nil, flatDomain, owner, generation, domain, key)
}

// EncodeLogicalKeyFromChange encodes change's logical key into dst.
func EncodeLogicalKeyFromChange(dst []byte, change *rawdb.StateDomainChange) []byte {
	return AppendLogicalKey(dst, change.FlatDomain, change.Owner, change.Generation, change.Domain, change.Key)
}

// DecodeLogicalKey unpacks a canonical V7/V13 logical key back into its fields.
// The returned key slice aliases logicalKey when FlatDomain == StateFlatDomainKVLatest.
func DecodeLogicalKey(logicalKey []byte) (
	flatDomain rawdb.StateFlatDomain,
	owner common.Address,
	generation uint64,
	domain kvdomains.KVDomain,
	key []byte,
	err error,
) {
	if len(logicalKey) < 1+common.AccountIDLength {
		return 0, common.Address{}, 0, 0, nil, errors.New("archivejournal: logical key truncated")
	}
	flat := rawdb.StateFlatDomain(logicalKey[0])
	var id common.AccountID
	copy(id[:], logicalKey[1:1+common.AccountIDLength])
	owner = id.Address(common.AddressPrefixMainnet)
	rest := logicalKey[1+common.AccountIDLength:]
	switch flat {
	case rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration:
		if len(rest) != 0 {
			return 0, common.Address{}, 0, 0, nil, fmt.Errorf("archivejournal: unexpected trailing bytes (%d) in %s logical key", len(rest), flat)
		}
		return flat, owner, 0, 0, nil, nil
	case rawdb.StateFlatDomainKVLatest:
		if len(rest) < 10 {
			return 0, common.Address{}, 0, 0, nil, errors.New("archivejournal: kv-latest logical key truncated")
		}
		gen := binary.BigEndian.Uint64(rest[0:8])
		dom := kvdomains.KVDomain(binary.BigEndian.Uint16(rest[8:10]))
		return flat, owner, gen, dom, rest[10:], nil
	default:
		return 0, common.Address{}, 0, 0, nil, fmt.Errorf("archivejournal: invalid flat domain %d", flat)
	}
}

// LogicalKeyOwner extracts the 20-byte AccountID from a valid logical key in O(1).
func LogicalKeyOwner(logicalKey []byte) (common.AccountID, bool) {
	if len(logicalKey) < 1+common.AccountIDLength {
		return common.AccountID{}, false
	}
	var id common.AccountID
	copy(id[:], logicalKey[1:1+common.AccountIDLength])
	return id, true
}

// AppendLogicalKVPrefix builds the exact logical-key prefix for a KVLatest prefix query.
func AppendLogicalKVPrefix(dst []byte, owner common.Address, generation uint64, domain kvdomains.KVDomain, prefix []byte) []byte {
	return AppendLogicalKey(dst, rawdb.StateFlatDomainKVLatest, owner, generation, domain, prefix)
}

// HashLogicalKey computes a fast deterministic 64-bit hash over logicalKey
// (FNV-1a with SplitMix64 avalanche) for active/sealed offset indexing.
func HashLogicalKey(key []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, b := range key {
		h ^= uint64(b)
		h *= prime64
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return h
}

// StateFrameHeader is the fixed 80-byte header preceding each State block frame.
type StateFrameHeader struct {
	Flags         uint32
	BlockNum      uint64
	BlockHash     common.Hash
	BeginTxNum    uint64
	EndTxNum      uint64
	RowCount      uint32
	PayloadLen    uint32
	PayloadCRC32C uint32
}

func uvarintLen(x uint64) int {
	n := 1
	for x >= 0x80 {
		x >>= 7
		n++
	}
	return n
}

func checkedAddUint64(a, b uint64) (uint64, bool) {
	sum := a + b
	return sum, sum < a
}

// EncodeStateBlockFrame encodes one block's StateTxRange and canonical-ordered
// StateDomainChange rows into an 80B-framed zero-RLP, raw in-place Prev payload.
func EncodeStateBlockFrame(tr *rawdb.StateTxRange, changes []*rawdb.StateDomainChange) ([]byte, error) {
	if tr == nil {
		return nil, errors.New("archivejournal: nil StateTxRange")
	}
	if tr.EndTxNum < tr.BeginTxNum {
		return nil, fmt.Errorf("archivejournal: inverted StateTxRange at block %d: [%d,%d]", tr.BlockNum, tr.BeginTxNum, tr.EndTxNum)
	}
	if uint64(len(changes)) > math.MaxUint32 {
		return nil, fmt.Errorf("archivejournal: state row count %d overflows uint32", len(changes))
	}

	// Preserve strict nil-check-first error ordering before per-row field checks.
	for _, c := range changes {
		if c == nil {
			return nil, errors.New("archivejournal: nil StateDomainChange")
		}
	}

	// Pass 1: validate every row and compute exact unsigned payload size with
	// overflow checking so MaxFramePayloadBytes fails closed before allocating.
	var (
		exactPayload    uint64
		payloadOverflow bool
		prevTx          uint64
		prevSeq         uint64
	)
	for i, c := range changes {
		if c.BlockNum != 0 && c.BlockNum != tr.BlockNum {
			return nil, fmt.Errorf("archivejournal: change block %d != frame block %d", c.BlockNum, tr.BlockNum)
		}
		if c.TxNum < tr.BeginTxNum || c.TxNum > tr.EndTxNum {
			return nil, fmt.Errorf("archivejournal: change txNum %d outside block %d [%d,%d]", c.TxNum, tr.BlockNum, tr.BeginTxNum, tr.EndTxNum)
		}
		if !c.PrevExists && len(c.Prev) != 0 {
			return nil, fmt.Errorf("archivejournal: change at block %d tx %d has non-empty Prev with PrevExists=false", tr.BlockNum, c.TxNum)
		}
		keyLen := uint64(1 + common.AccountIDLength)
		switch c.FlatDomain {
		case rawdb.StateFlatDomainAccountLatest, rawdb.StateFlatDomainKVGeneration:
		case rawdb.StateFlatDomainKVLatest:
			keyLen += 10 + uint64(len(c.Key))
		default:
			return nil, fmt.Errorf("archivejournal: invalid flat domain %d at block %d", c.FlatDomain, tr.BlockNum)
		}
		if i > 0 {
			if c.TxNum < prevTx {
				return nil, fmt.Errorf("archivejournal: non-monotonic txNum %d < %d in block %d", c.TxNum, prevTx, tr.BlockNum)
			}
			if c.Seq < prevSeq {
				return nil, fmt.Errorf("archivejournal: non-monotonic seq %d < %d in block %d", c.Seq, prevSeq, tr.BlockNum)
			}
		}
		if keyLen > math.MaxUint16 {
			return nil, fmt.Errorf("archivejournal: logical key length %d exceeds uint16", keyLen)
		}

		txDelta := c.TxNum - tr.BeginTxNum
		var seqDelta uint64
		if i == 0 {
			seqDelta = c.Seq
		} else {
			seqDelta = c.Seq - prevSeq
		}
		prevLenFlag := uint64(len(c.Prev)) << 1
		if c.PrevExists {
			prevLenFlag |= 1
		}

		rowBytes := uint64(uvarintLen(txDelta)) +
			uint64(uvarintLen(seqDelta)) +
			uint64(uvarintLen(keyLen)) +
			uint64(uvarintLen(prevLenFlag)) +
			keyLen
		var ov bool
		rowBytes, ov = checkedAddUint64(rowBytes, uint64(len(c.Prev)))
		if ov {
			payloadOverflow = true
		} else {
			exactPayload, ov = checkedAddUint64(exactPayload, rowBytes)
			if ov {
				payloadOverflow = true
			}
		}

		prevTx = c.TxNum
		prevSeq = c.Seq
	}
	if payloadOverflow {
		return nil, fmt.Errorf("archivejournal: state block %d payload size overflows uint64", tr.BlockNum)
	}
	if exactPayload > MaxFramePayloadBytes {
		return nil, fmt.Errorf("archivejournal: state block %d payload %d exceeds max %d", tr.BlockNum, exactPayload, MaxFramePayloadBytes)
	}

	// Pass 2: single exact-sized allocation; append logical keys directly into
	// buf with zero intermediate keyBuf allocation or copy.
	buf := make([]byte, StateFrameHeaderSize, StateFrameHeaderSize+int(exactPayload))
	prevSeq = 0
	for i, c := range changes {
		keyLen := 1 + common.AccountIDLength
		if c.FlatDomain == rawdb.StateFlatDomainKVLatest {
			keyLen += 10 + len(c.Key)
		}
		txDelta := c.TxNum - tr.BeginTxNum
		var seqDelta uint64
		if i == 0 {
			seqDelta = c.Seq
		} else {
			seqDelta = c.Seq - prevSeq
		}
		prevLenFlag := uint64(len(c.Prev)) << 1
		if c.PrevExists {
			prevLenFlag |= 1
		}

		buf = binary.AppendUvarint(buf, txDelta)
		buf = binary.AppendUvarint(buf, seqDelta)
		buf = binary.AppendUvarint(buf, uint64(keyLen))
		buf = binary.AppendUvarint(buf, prevLenFlag)
		buf = AppendLogicalKey(buf, c.FlatDomain, c.Owner, c.Generation, c.Domain, c.Key)
		buf = append(buf, c.Prev...)

		prevSeq = c.Seq
	}

	payload := buf[StateFrameHeaderSize:]
	if uint64(len(payload)) != exactPayload {
		return nil, fmt.Errorf("archivejournal: state block %d encoded payload %d != expected %d", tr.BlockNum, len(payload), exactPayload)
	}
	payloadCRC := crc32.Checksum(payload, castagnoliTable)
	binary.BigEndian.PutUint32(buf[0:4], StateFrameMagic)
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint64(buf[8:16], tr.BlockNum)
	copy(buf[16:48], tr.BlockHash[:])
	binary.BigEndian.PutUint64(buf[48:56], tr.BeginTxNum)
	binary.BigEndian.PutUint64(buf[56:64], tr.EndTxNum)
	binary.BigEndian.PutUint32(buf[64:68], uint32(len(changes)))
	binary.BigEndian.PutUint32(buf[68:72], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[72:76], payloadCRC)
	binary.BigEndian.PutUint32(buf[76:80], crc32.Checksum(buf[:76], castagnoliTable))
	return buf, nil
}

func DecodeStateFrameHeader(raw []byte) (StateFrameHeader, error) {
	if len(raw) < StateFrameHeaderSize {
		return StateFrameHeader{}, fmt.Errorf("%w: truncated state header (%d bytes)", ErrCorruptFrame, len(raw))
	}
	if binary.BigEndian.Uint32(raw[0:4]) != StateFrameMagic {
		return StateFrameHeader{}, fmt.Errorf("%w: state frame magic mismatch", ErrCorruptFrame)
	}
	wantHdrCRC := binary.BigEndian.Uint32(raw[76:80])
	if crc32.Checksum(raw[:76], castagnoliTable) != wantHdrCRC {
		return StateFrameHeader{}, fmt.Errorf("%w: state frame header crc32c mismatch", ErrCorruptFrame)
	}
	flags := binary.BigEndian.Uint32(raw[4:8])
	if flags != 0 {
		return StateFrameHeader{}, fmt.Errorf("%w: unsupported state frame flags 0x%x", ErrCorruptFrame, flags)
	}
	rowCount := binary.BigEndian.Uint32(raw[64:68])
	payloadLen := binary.BigEndian.Uint32(raw[68:72])
	if payloadLen > MaxFramePayloadBytes {
		return StateFrameHeader{}, fmt.Errorf("%w: state payload length %d exceeds limit %d", ErrCorruptFrame, payloadLen, MaxFramePayloadBytes)
	}
	if rowCount == 0 && payloadLen > 0 {
		return StateFrameHeader{}, fmt.Errorf("%w: empty row count with non-zero payload length %d", ErrCorruptFrame, payloadLen)
	}
	beginTx := binary.BigEndian.Uint64(raw[48:56])
	endTx := binary.BigEndian.Uint64(raw[56:64])
	if endTx < beginTx {
		return StateFrameHeader{}, fmt.Errorf("%w: inverted tx range [%d,%d]", ErrCorruptFrame, beginTx, endTx)
	}
	var h common.Hash
	copy(h[:], raw[16:48])
	return StateFrameHeader{
		Flags:         flags,
		BlockNum:      binary.BigEndian.Uint64(raw[8:16]),
		BlockHash:     h,
		BeginTxNum:    beginTx,
		EndTxNum:      endTx,
		RowCount:      rowCount,
		PayloadLen:    payloadLen,
		PayloadCRC32C: binary.BigEndian.Uint32(raw[72:76]),
	}, nil
}

// DecodedStateRow represents one row yielded by IterateStateFrameRows.
// LogicalKey and Prev borrow from the frame slice and must be copied if retained.
type DecodedStateRow struct {
	TxNum          uint64
	Seq            uint64
	LogicalKey     []byte
	KeyFileOffset  uint64
	PrevExists     bool
	Prev           []byte
	PrevFileOffset uint64
	PrevLen        uint32
}

// ToStateDomainChange allocates an owned *rawdb.StateDomainChange from row.
func (r DecodedStateRow) ToStateDomainChange(hdr StateFrameHeader) (*rawdb.StateDomainChange, error) {
	flat, owner, gen, dom, key, err := DecodeLogicalKey(r.LogicalKey)
	if err != nil {
		return nil, err
	}
	out := &rawdb.StateDomainChange{
		BlockNum:   hdr.BlockNum,
		BlockHash:  hdr.BlockHash,
		TxNum:      r.TxNum,
		Seq:        r.Seq,
		FlatDomain: flat,
		Owner:      owner,
		Generation: gen,
		Domain:     dom,
		PrevExists: r.PrevExists,
	}
	if len(key) > 0 {
		out.Key = append([]byte(nil), key...)
	}
	if r.PrevExists && len(r.Prev) > 0 {
		out.Prev = append([]byte(nil), r.Prev...)
	}
	return out, nil
}

// IterateStateFrameRows decodes all rows in a complete state block frame
// starting at file offset frameOff. If verifyCRC is true, PayloadCRC32C is
// validated before emitting any row.
func IterateStateFrameRows(
	frameOff uint64,
	frame []byte,
	verifyCRC bool,
	fn func(hdr StateFrameHeader, row DecodedStateRow) (bool, error),
) (StateFrameHeader, error) {
	hdr, err := DecodeStateFrameHeader(frame)
	if err != nil {
		return StateFrameHeader{}, err
	}
	totalLen := StateFrameHeaderSize + int(hdr.PayloadLen)
	if frameOff > math.MaxInt64-uint64(totalLen) {
		return hdr, fmt.Errorf("%w: state frame offset out of range", ErrCorruptFrame)
	}
	if len(frame) != totalLen {
		return StateFrameHeader{}, fmt.Errorf("%w: state frame length %d != %d", ErrCorruptFrame, len(frame), totalLen)
	}
	payload := frame[StateFrameHeaderSize:]
	if verifyCRC && crc32.Checksum(payload, castagnoliTable) != hdr.PayloadCRC32C {
		return StateFrameHeader{}, fmt.Errorf("%w: state frame payload crc32c mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
	}

	pos := 0
	var (
		prevTx  uint64
		prevSeq uint64
	)
	for i := uint32(0); i < hdr.RowCount; i++ {
		txDelta, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return hdr, fmt.Errorf("%w: bad txDelta at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		pos += n
		if txDelta > hdr.EndTxNum-hdr.BeginTxNum {
			return hdr, fmt.Errorf("%w: txDelta out of range at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		txNum := hdr.BeginTxNum + txDelta

		seqDelta, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return hdr, fmt.Errorf("%w: bad seqDelta at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		pos += n
		var seq uint64
		if i == 0 {
			seq = seqDelta
		} else {
			if txNum < prevTx {
				return hdr, fmt.Errorf("%w: txNum regressed at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}
			if math.MaxUint64-prevSeq < seqDelta {
				return hdr, fmt.Errorf("%w: seq overflow at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}
			seq = prevSeq + seqDelta
		}

		keyLenU64, n := binary.Uvarint(payload[pos:])
		if n <= 0 || keyLenU64 == 0 || keyLenU64 > math.MaxUint16 || keyLenU64 > uint64(len(payload)-pos-n) {
			return hdr, fmt.Errorf("%w: bad keyLen at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		pos += n

		prevLenFlag, n := binary.Uvarint(payload[pos:])
		if n <= 0 {
			return hdr, fmt.Errorf("%w: bad prevLenFlag at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		pos += n
		prevExists := (prevLenFlag & 1) != 0
		prevLenU64 := prevLenFlag >> 1
		if !prevExists && prevLenU64 != 0 {
			return hdr, fmt.Errorf("%w: non-empty prev with prevExists=false at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		if keyLenU64 > uint64(len(payload)-pos) || prevLenU64 > uint64(len(payload)-pos)-keyLenU64 {
			return hdr, fmt.Errorf("%w: truncated row data at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
		}
		keyOff := frameOff + StateFrameHeaderSize + uint64(pos)
		keySlice := payload[pos : pos+int(keyLenU64)]
		pos += int(keyLenU64)

		prevOff := frameOff + StateFrameHeaderSize + uint64(pos)
		prevSlice := payload[pos : pos+int(prevLenU64)]
		pos += int(prevLenU64)

		prevTx = txNum
		prevSeq = seq

		if fn != nil {
			cont, err := fn(hdr, DecodedStateRow{
				TxNum:          txNum,
				Seq:            seq,
				LogicalKey:     keySlice,
				KeyFileOffset:  keyOff,
				PrevExists:     prevExists,
				Prev:           prevSlice,
				PrevFileOffset: prevOff,
				PrevLen:        uint32(prevLenU64),
			})
			if err != nil {
				return hdr, err
			}
			if !cont {
				return hdr, nil
			}
		}
	}
	if pos != len(payload) {
		return hdr, fmt.Errorf("%w: trailing %d bytes in state frame block %d", ErrCorruptFrame, len(payload)-pos, hdr.BlockNum)
	}
	return hdr, nil
}

// crcTeeReader streams bytes from r into a CRC32C hash without per-frame
// io.TeeReader heap allocations. Always hashes p[:n] whenever n > 0, including
// when r.Read returns partial bytes alongside a non-nil error.
type crcTeeReader struct {
	r io.Reader
	h hash.Hash32
}

func (t *crcTeeReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		_, _ = t.h.Write(p[:n])
	}
	return n, err
}

func readLimitedStreamUvarint(lim *io.LimitedReader, byteBuf *[1]byte, payloadPos *uint64) (uint64, error) {
	var x uint64
	var s uint
	for i := 0; i < binary.MaxVarintLen64; i++ {
		var b byte
		for emptyReads := 0; ; {
			n, err := lim.Read(byteBuf[:])
			if n == 1 {
				b = byteBuf[0]
				*payloadPos++
				break
			}
			if err != nil {
				return 0, err
			}
			emptyReads++
			if emptyReads >= 100 {
				return 0, io.ErrNoProgress
			}
		}
		if b < 0x80 {
			if i == binary.MaxVarintLen64-1 && b > 1 {
				return 0, errors.New("varint overflow")
			}
			return x | uint64(b)<<s, nil
		}
		x |= uint64(b&0x7f) << s
		s += 7
	}
	return 0, errors.New("varint overflow")
}

// ScanStateExtentFrames performs a single sequential streaming pass over raw
// state frames in [startOff, endOff), verifying every frame's header & payload
// CRC32C without copying multi-MB Prev values into heap.
//
// For each row, prevReader yields exactly prevLen bytes (any bytes not consumed
// by onRow are drained through a reusable 64 KiB scratch buffer into the CRC).
// Both logicalKey and prevReader are reused across rows and MUST NOT be
// retained after onRow returns.
func ScanStateExtentFrames(
	r io.Reader,
	startOff, endOff uint64,
	onBlock func(hdr StateFrameHeader, frameOff uint64) error,
	onRow func(hdr StateFrameHeader, txNum, seq uint64, logicalKey []byte, prevExists bool, prevFileOff uint64, prevLen uint32, prevReader io.Reader) error,
) error {
	if endOff > math.MaxInt64 || endOff < startOff {
		return fmt.Errorf("%w: inverted scan range [%d,%d)", ErrCorruptFrame, startOff, endOff)
	}
	br, ok := r.(*bufio.Reader)
	if !ok {
		br = bufio.NewReaderSize(r, 1<<20)
	}
	var (
		off          = startOff
		hdrBuf       [StateFrameHeaderSize]byte
		keyBuf       []byte
		discardBuf   = make([]byte, 64<<10)
		crcHasher    = crc32.New(castagnoliTable)
		tee          = crcTeeReader{r: br, h: crcHasher}
		payloadLimit io.LimitedReader
		rowPrevLim   io.LimitedReader
		byteBuf      [1]byte
	)

	for off < endOff {
		if endOff-off < StateFrameHeaderSize {
			return fmt.Errorf("%w: truncated trailing state frame header at off %d", ErrCorruptFrame, off)
		}
		if _, err := io.ReadFull(br, hdrBuf[:]); err != nil {
			return fmt.Errorf("%w: read state header at off %d: %w", ErrCorruptFrame, off, err)
		}
		hdr, err := DecodeStateFrameHeader(hdrBuf[:])
		if err != nil {
			return err
		}
		frameLen := uint64(StateFrameHeaderSize) + uint64(hdr.PayloadLen)
		if frameLen > endOff-off {
			return fmt.Errorf("%w: state frame at block %d exceeds endOff %d", ErrCorruptFrame, hdr.BlockNum, endOff)
		}
		if onBlock != nil {
			if err := onBlock(hdr, off); err != nil {
				return err
			}
		}

		crcHasher.Reset()
		tee.r = br
		tee.h = crcHasher
		payloadLimit.R = &tee
		payloadLimit.N = int64(hdr.PayloadLen)
		var (
			payloadPos uint64
			prevTx     uint64
			prevSeq    uint64
		)

		for i := uint32(0); i < hdr.RowCount; i++ {
			txDelta, err := readLimitedStreamUvarint(&payloadLimit, &byteBuf, &payloadPos)
			if err != nil {
				return fmt.Errorf("%w: bad stream txDelta at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
			}
			if txDelta > hdr.EndTxNum-hdr.BeginTxNum {
				return fmt.Errorf("%w: bad stream txDelta at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}
			txNum := hdr.BeginTxNum + txDelta

			seqDelta, err := readLimitedStreamUvarint(&payloadLimit, &byteBuf, &payloadPos)
			if err != nil {
				return fmt.Errorf("%w: bad stream seqDelta at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
			}
			var seq uint64
			if i == 0 {
				seq = seqDelta
			} else {
				if txNum < prevTx || math.MaxUint64-prevSeq < seqDelta {
					return fmt.Errorf("%w: bad stream tx/seq order at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
				}
				seq = prevSeq + seqDelta
			}

			keyLenU64, err := readLimitedStreamUvarint(&payloadLimit, &byteBuf, &payloadPos)
			if err != nil {
				return fmt.Errorf("%w: bad stream keyLen at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
			}
			if keyLenU64 == 0 || keyLenU64 > math.MaxUint16 || keyLenU64 > uint64(payloadLimit.N) {
				return fmt.Errorf("%w: bad stream keyLen at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}
			prevLenFlag, err := readLimitedStreamUvarint(&payloadLimit, &byteBuf, &payloadPos)
			if err != nil {
				return fmt.Errorf("%w: bad stream prevLenFlag at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
			}
			prevExists := (prevLenFlag & 1) != 0
			prevLenU64 := prevLenFlag >> 1
			if !prevExists && prevLenU64 != 0 {
				return fmt.Errorf("%w: non-empty prev with prevExists=false at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}
			if keyLenU64 > uint64(payloadLimit.N) || prevLenU64 > uint64(payloadLimit.N)-keyLenU64 {
				return fmt.Errorf("%w: truncated stream row at block %d row %d", ErrCorruptFrame, hdr.BlockNum, i)
			}

			if cap(keyBuf) < int(keyLenU64) {
				keyBuf = make([]byte, int(keyLenU64))
			} else {
				keyBuf = keyBuf[:int(keyLenU64)]
			}
			if _, err := io.ReadFull(&payloadLimit, keyBuf); err != nil {
				return fmt.Errorf("%w: read stream key at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
			}
			payloadPos += keyLenU64

			prevFileOff := off + StateFrameHeaderSize + payloadPos
			rowPrevLim.R = &payloadLimit
			rowPrevLim.N = int64(prevLenU64)
			if onRow != nil {
				if err := onRow(hdr, txNum, seq, keyBuf, prevExists, prevFileOff, uint32(prevLenU64), &rowPrevLim); err != nil {
					return err
				}
			}
			// Drain any unconsumed bytes so CRC32C covers the entire Prev payload.
			for rowPrevLim.N > 0 {
				n := int64(len(discardBuf))
				if rowPrevLim.N < n {
					n = rowPrevLim.N
				}
				if _, err := io.ReadFull(&rowPrevLim, discardBuf[:n]); err != nil {
					return fmt.Errorf("%w: drain stream prev at block %d row %d: %w", ErrCorruptFrame, hdr.BlockNum, i, err)
				}
			}
			payloadPos += prevLenU64
			prevTx = txNum
			prevSeq = seq
		}
		if payloadLimit.N != 0 {
			return fmt.Errorf("%w: trailing %d bytes in streamed state frame block %d", ErrCorruptFrame, payloadLimit.N, hdr.BlockNum)
		}
		if crcHasher.Sum32() != hdr.PayloadCRC32C {
			return fmt.Errorf("%w: streamed state payload crc32c mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
		}
		off += frameLen
	}
	return nil
}

func matchesStateBlockMeta(hdr StateFrameHeader, bm BlockMeta) bool {
	return hdr.BlockNum == bm.BlockNum &&
		hdr.BlockHash == bm.BlockHash &&
		hdr.BeginTxNum == bm.BeginTxNum &&
		hdr.EndTxNum == bm.EndTxNum &&
		hdr.RowCount == bm.RowCount &&
		uint64(StateFrameHeaderSize)+uint64(hdr.PayloadLen) == uint64(bm.FrameLen)
}

func matchesCallTraceBlockMeta(hdr CallTraceFrameHeader, bm BlockMeta) bool {
	endTx := hdr.BeginTxNum
	if hdr.TxCount > 0 {
		endTx = hdr.BeginTxNum + uint64(hdr.TxCount) - 1
	}
	return hdr.BlockNum == bm.BlockNum &&
		hdr.BlockHash == bm.BlockHash &&
		hdr.BeginTxNum == bm.BeginTxNum &&
		endTx == bm.EndTxNum &&
		hdr.TxCount == bm.RowCount &&
		uint64(CallTraceFrameHeaderSize)+uint64(hdr.PayloadLen) == uint64(bm.FrameLen)
}

// VerifyAndReadStateFrame reads the complete state block frame at bm from r
// and verifies both HeaderCRC32C and PayloadCRC32C, returning ErrCorruptFrame
// on any mismatch.
func VerifyAndReadStateFrame(r io.ReaderAt, bm BlockMeta) ([]byte, StateFrameHeader, error) {
	if bm.FrameOff > math.MaxInt64-uint64(bm.FrameLen) || bm.FrameLen < StateFrameHeaderSize {
		return nil, StateFrameHeader{}, fmt.Errorf("%w: invalid state frame length %d at block %d", ErrCorruptFrame, bm.FrameLen, bm.BlockNum)
	}
	frame := make([]byte, int(bm.FrameLen))
	if _, err := r.ReadAt(frame, int64(bm.FrameOff)); err != nil {
		return nil, StateFrameHeader{}, fmt.Errorf("%w: read state frame block %d: %w", ErrCorruptFrame, bm.BlockNum, err)
	}
	hdr, err := DecodeStateFrameHeader(frame)
	if err != nil {
		return nil, StateFrameHeader{}, err
	}
	if !matchesStateBlockMeta(hdr, bm) {
		return nil, StateFrameHeader{}, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
	}
	if crc32.Checksum(frame[StateFrameHeaderSize:], castagnoliTable) != hdr.PayloadCRC32C {
		return nil, StateFrameHeader{}, fmt.Errorf("%w: state frame payload crc32c mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
	}
	return frame, hdr, nil
}

// VerifyStateFrameAndExtract streams the complete state block frame at bm in
// bounded 64 KiB chunks verifying HeaderCRC32C and PayloadCRC32C while
// extracting [keyOff, keyOff+keyLen) and optionally [prevOff, prevOff+prevLen)
// in one single pass (avoiding multi-MB full-frame heap allocation).
func VerifyStateFrameAndExtract(
	r io.ReaderAt,
	bm BlockMeta,
	keyOff uint64, keyLen uint16,
	wantPrev bool, prevOff uint64, prevLen uint32,
) (hdr StateFrameHeader, keyBytes []byte, prevBytes []byte, err error) {
	if bm.FrameOff > math.MaxInt64-uint64(bm.FrameLen) || bm.FrameLen < StateFrameHeaderSize {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: invalid state frame length %d at block %d", ErrCorruptFrame, bm.FrameLen, bm.BlockNum)
	}
	var hdrRaw [StateFrameHeaderSize]byte
	if _, err := r.ReadAt(hdrRaw[:], int64(bm.FrameOff)); err != nil {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: read state header block %d: %w", ErrCorruptFrame, bm.BlockNum, err)
	}
	hdr, err = DecodeStateFrameHeader(hdrRaw[:])
	if err != nil {
		return StateFrameHeader{}, nil, nil, err
	}
	if !matchesStateBlockMeta(hdr, bm) {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: state frame metadata mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
	}
	payloadStart := bm.FrameOff + StateFrameHeaderSize
	payloadEnd := payloadStart + uint64(hdr.PayloadLen)
	keyEnd := keyOff + uint64(keyLen)
	if keyLen > 0 && (keyOff < payloadStart || keyEnd < keyOff || keyEnd > payloadEnd) {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: key range [%d,%d) outside frame [%d,%d)", ErrCorruptFrame, keyOff, keyEnd, payloadStart, payloadEnd)
	}
	prevEnd := prevOff + uint64(prevLen)
	if wantPrev && prevLen > 0 && (prevOff < payloadStart || prevEnd < prevOff || prevEnd > payloadEnd) {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: prev range [%d,%d) outside frame [%d,%d)", ErrCorruptFrame, prevOff, prevEnd, payloadStart, payloadEnd)
	}

	if keyLen > 0 {
		keyBytes = make([]byte, int(keyLen))
	}
	if wantPrev && prevLen > 0 {
		prevBytes = make([]byte, int(prevLen))
	}

	const chunkSize = 64 << 10
	scratch := make([]byte, min(int(hdr.PayloadLen), chunkSize))
	hasher := crc32.New(castagnoliTable)
	for cur := payloadStart; cur < payloadEnd; {
		take := min(uint64(len(scratch)), payloadEnd-cur)
		buf := scratch[:int(take)]
		if _, rerr := r.ReadAt(buf, int64(cur)); rerr != nil {
			return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: read state frame payload block %d: %w", ErrCorruptFrame, bm.BlockNum, rerr)
		}
		_, _ = hasher.Write(buf)
		chunkEnd := cur + take
		if keyLen > 0 && cur < keyEnd && chunkEnd > keyOff {
			ovStart := max(cur, keyOff)
			ovEnd := min(chunkEnd, keyEnd)
			copy(keyBytes[ovStart-keyOff:ovEnd-keyOff], buf[ovStart-cur:ovEnd-cur])
		}
		if wantPrev && prevLen > 0 && cur < prevEnd && chunkEnd > prevOff {
			ovStart := max(cur, prevOff)
			ovEnd := min(chunkEnd, prevEnd)
			copy(prevBytes[ovStart-prevOff:ovEnd-prevOff], buf[ovStart-cur:ovEnd-cur])
		}
		cur = chunkEnd
	}
	if hasher.Sum32() != hdr.PayloadCRC32C {
		return StateFrameHeader{}, nil, nil, fmt.Errorf("%w: state frame payload crc32c mismatch at block %d", ErrCorruptFrame, bm.BlockNum)
	}
	return hdr, keyBytes, prevBytes, nil
}

// CallTraceFrameHeader is the fixed 80-byte header preceding each CallTrace block frame.
type CallTraceFrameHeader struct {
	Flags                  uint32
	BlockNum               uint64
	BlockHash              common.Hash
	BeginTxNum             uint64
	TxCount                uint32
	PayloadLen             uint32
	PrecompilePresenceMask uint64
	PayloadCRC32C          uint32
}

// EncodeCallTraceBlockFrame encodes rec into a self-contained 80B GTCF frame.
func EncodeCallTraceBlockFrame(rec *rawdb.CallTraceBlockRecord, blockHash common.Hash, beginTxNum uint64) ([]byte, error) {
	return encodeCallTraceBlockFrame(rec, blockHash, beginTxNum, false)
}

// EncodeNormalizedCallTraceBlockFrame encodes an already-normalized CallTraceBlockRecord.
func EncodeNormalizedCallTraceBlockFrame(rec *rawdb.CallTraceBlockRecord, blockHash common.Hash, beginTxNum uint64) ([]byte, error) {
	return encodeCallTraceBlockFrame(rec, blockHash, beginTxNum, true)
}

func encodeCallTraceBlockFrame(rec *rawdb.CallTraceBlockRecord, blockHash common.Hash, beginTxNum uint64, normalized bool) ([]byte, error) {
	if rec == nil {
		return nil, errors.New("archivejournal: nil CallTraceBlockRecord")
	}
	var (
		payload []byte
		err     error
	)
	if normalized {
		payload, err = rawdb.EncodeNormalizedCallTraceBlock(rec)
	} else {
		payload, err = rawdb.EncodeCallTraceBlock(rec)
	}
	if err != nil {
		return nil, err
	}
	if len(payload) > MaxFramePayloadBytes {
		return nil, fmt.Errorf("archivejournal: calltrace block %d payload %d exceeds max %d", rec.BlockNum, len(payload), MaxFramePayloadBytes)
	}
	buf := make([]byte, CallTraceFrameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], CallTraceFrameMagic)
	binary.BigEndian.PutUint32(buf[4:8], 0)
	binary.BigEndian.PutUint64(buf[8:16], rec.BlockNum)
	copy(buf[16:48], blockHash[:])
	binary.BigEndian.PutUint64(buf[48:56], beginTxNum)
	binary.BigEndian.PutUint32(buf[56:60], rec.TxCount)
	binary.BigEndian.PutUint32(buf[60:64], uint32(len(payload)))
	binary.BigEndian.PutUint64(buf[64:72], rec.PrecompilePresenceMask)
	binary.BigEndian.PutUint32(buf[72:76], crc32.Checksum(payload, castagnoliTable))
	binary.BigEndian.PutUint32(buf[76:80], crc32.Checksum(buf[:76], castagnoliTable))
	copy(buf[CallTraceFrameHeaderSize:], payload)
	return buf, nil
}

func DecodeCallTraceFrameHeader(raw []byte) (CallTraceFrameHeader, error) {
	if len(raw) < CallTraceFrameHeaderSize {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: truncated calltrace header (%d bytes)", ErrCorruptFrame, len(raw))
	}
	if binary.BigEndian.Uint32(raw[0:4]) != CallTraceFrameMagic {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace frame magic mismatch", ErrCorruptFrame)
	}
	wantHdrCRC := binary.BigEndian.Uint32(raw[76:80])
	if crc32.Checksum(raw[:76], castagnoliTable) != wantHdrCRC {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace frame header crc32c mismatch", ErrCorruptFrame)
	}
	flags := binary.BigEndian.Uint32(raw[4:8])
	if flags != 0 {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: unsupported calltrace frame flags 0x%x", ErrCorruptFrame, flags)
	}
	payloadLen := binary.BigEndian.Uint32(raw[60:64])
	if payloadLen > MaxFramePayloadBytes {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace payload length %d exceeds limit %d", ErrCorruptFrame, payloadLen, MaxFramePayloadBytes)
	}
	var h common.Hash
	copy(h[:], raw[16:48])
	begin, count := binary.BigEndian.Uint64(raw[48:56]), binary.BigEndian.Uint32(raw[56:60])
	if count > 0 && begin > math.MaxUint64-uint64(count-1) {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace transaction range overflow", ErrCorruptFrame)
	}
	return CallTraceFrameHeader{
		Flags:                  flags,
		BlockNum:               binary.BigEndian.Uint64(raw[8:16]),
		BlockHash:              h,
		BeginTxNum:             begin,
		TxCount:                count,
		PayloadLen:             payloadLen,
		PrecompilePresenceMask: binary.BigEndian.Uint64(raw[64:72]),
		PayloadCRC32C:          binary.BigEndian.Uint32(raw[72:76]),
	}, nil
}

// ValidateCallTraceBlockFrame verifies a complete CallTrace block frame (header
// CRC32C, exact frame length, optional payload CRC32C, header/body metadata
// consistency, and complete structural body validation) with zero entry
// allocations using reusable scratch.
func ValidateCallTraceBlockFrame(frame []byte, verifyCRC bool, scratch *rawdb.CallTraceDecodeScratch) (CallTraceFrameHeader, error) {
	return VisitCallTraceBlockFrame(frame, verifyCRC, scratch, nil, nil)
}

// VisitCallTraceBlockFrame verifies a complete CallTrace block frame and, ONLY
// after header CRC, optional payload CRC, header/body metadata consistency, and
// complete structural body validation have ALL succeeded, invokes onHeader (if
// non-nil) followed by onEntry (if non-nil) for every normalized entry.
// This guarantees zero partial callback side effects on any malformed frame.
func VisitCallTraceBlockFrame(
	frame []byte,
	verifyCRC bool,
	scratch *rawdb.CallTraceDecodeScratch,
	onHeader func(CallTraceFrameHeader) error,
	onEntry func(addr common.AccountID, txIndex uint32, role rawdb.CallTraceRole) error,
) (CallTraceFrameHeader, error) {
	hdr, err := DecodeCallTraceFrameHeader(frame)
	if err != nil {
		return CallTraceFrameHeader{}, err
	}
	totalLen := CallTraceFrameHeaderSize + int(hdr.PayloadLen)
	if len(frame) != totalLen {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace frame length %d != %d", ErrCorruptFrame, len(frame), totalLen)
	}
	payload := frame[CallTraceFrameHeaderSize:]
	if verifyCRC && crc32.Checksum(payload, castagnoliTable) != hdr.PayloadCRC32C {
		return CallTraceFrameHeader{}, fmt.Errorf("%w: calltrace payload crc32c mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
	}
	var callbackErr error
	var onValidated func(uint32, uint64) error
	if onHeader != nil {
		onValidated = func(uint32, uint64) error {
			callbackErr = onHeader(hdr)
			return callbackErr
		}
	}
	var visitEntry func(common.AccountID, uint32, rawdb.CallTraceRole) error
	if onEntry != nil {
		visitEntry = func(addr common.AccountID, txIndex uint32, role rawdb.CallTraceRole) error {
			callbackErr = onEntry(addr, txIndex, role)
			return callbackErr
		}
	}
	_, _, err = rawdb.VisitCallTraceBlock(
		hdr.BlockNum,
		payload,
		scratch,
		func(txCount uint32, precompileMask uint64) error {
			if txCount != hdr.TxCount || precompileMask != hdr.PrecompilePresenceMask {
				return fmt.Errorf("%w: calltrace header/body metadata mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
			}
			return nil
		},
		onValidated,
		visitEntry,
	)
	if err != nil {
		if callbackErr != nil {
			return CallTraceFrameHeader{}, callbackErr
		}
		if errors.Is(err, ErrCorruptFrame) {
			return CallTraceFrameHeader{}, err
		}
		return CallTraceFrameHeader{}, fmt.Errorf("%w: decode calltrace block %d: %w", ErrCorruptFrame, hdr.BlockNum, err)
	}
	return hdr, nil
}

// DecodeCallTraceBlockFrame decodes a complete CallTrace block frame.
func DecodeCallTraceBlockFrame(frame []byte, verifyCRC bool) (CallTraceFrameHeader, *rawdb.CallTraceBlockRecord, error) {
	hdr, err := DecodeCallTraceFrameHeader(frame)
	if err != nil {
		return CallTraceFrameHeader{}, nil, err
	}
	totalLen := CallTraceFrameHeaderSize + int(hdr.PayloadLen)
	if len(frame) != totalLen {
		return CallTraceFrameHeader{}, nil, fmt.Errorf("%w: calltrace frame length %d != %d", ErrCorruptFrame, len(frame), totalLen)
	}
	payload := frame[CallTraceFrameHeaderSize:]
	if verifyCRC && crc32.Checksum(payload, castagnoliTable) != hdr.PayloadCRC32C {
		return CallTraceFrameHeader{}, nil, fmt.Errorf("%w: calltrace payload crc32c mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
	}
	rec, err := rawdb.DecodeCallTraceBlock(hdr.BlockNum, payload)
	if err != nil {
		return CallTraceFrameHeader{}, nil, fmt.Errorf("%w: decode calltrace block %d: %w", ErrCorruptFrame, hdr.BlockNum, err)
	}
	if rec.TxCount != hdr.TxCount || rec.PrecompilePresenceMask != hdr.PrecompilePresenceMask {
		return CallTraceFrameHeader{}, nil, fmt.Errorf("%w: calltrace header/body metadata mismatch at block %d", ErrCorruptFrame, hdr.BlockNum)
	}
	return hdr, rec, nil
}
