package snapshots

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/tronprotocol/go-tron/core/rawdb"
	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

const (
	eventLogV7RowFrameRows       = 2048
	eventLogV7PayloadTarget      = 128 << 10
	eventLogV7PayloadTagRawData  = byte(0x52) // 'R' (non-zero anchor preserves Zstd repeat-offset matching across zero-padded ABI words)
	eventLogV7PayloadTagProtobuf = byte(0x50) // 'P'
)

// BuildEventLogV7SegmentFromReader writes a self-contained V7 event-log segment
// (2048-row columnar Zstd-Better row frames, 128 KiB raw-data Zstd-Better
// payload frames, and Lookup V5 unified 32B topic dictionary).
func BuildEventLogV7SegmentFromReader(reader rawdb.EventLogReader, dir, relPath string, fromBlock, toBlock uint64) (SegmentRef, error) {
	ref, _, _, err := buildEventLogCompactSegmentWithKeys(reader, dir, relPath, fromBlock, toBlock, EventLogSegmentV7Version, eventLogPayloadWorkers())
	return ref, err
}

func buildEventLogV7PairFromReaderWorkers(reader rawdb.EventLogReader, dir string, fromBlock, toBlock uint64, workers int) (SegmentRef, SegmentRef, error) {
	return buildEventLogCompactPairFromReaderWorkersWithScope(reader, dir, fromBlock, toBlock, EventLogSegmentV7Version, workers, nil)
}

// encodeEventLogV7Payload encodes the stripped TransactionInfo_Log payload
// (Data + optional unknown fields; Address and Topics live in dictionaries).
// Empty Data with no unknown fields encodes to 0 bytes. Standard logs with no
// unknown fields emit tag 0x00 + raw log.Data directly (preserving fixed-stride
// 32-byte ABI alignment so Zstd LZ77 repeat-offset matches crush leading zero
// runs across 128 KiB frames while stripping protobuf wire framing). Logs with
// unknown fields or non-standard schemas fall back losslessly to tag 0x01 +
// protobuf.
func encodeEventLogV7Payload(log *corepb.TransactionInfo_Log) ([]byte, error) {
	if log == nil {
		return nil, nil
	}
	if !eventLogPayloadProjectionKnownSchema || len(log.ProtoReflect().GetUnknown()) > 0 {
		raw, err := proto.Marshal(eventLogPayloadProjection(log))
		if err != nil {
			return nil, err
		}
		out := make([]byte, 1+len(raw))
		out[0] = eventLogV7PayloadTagProtobuf
		copy(out[1:], raw)
		return out, nil
	}
	data := log.GetData()
	if len(data) == 0 {
		return nil, nil
	}
	out := make([]byte, 1+len(data))
	out[0] = eventLogV7PayloadTagRawData
	copy(out[1:], data)
	return out, nil
}

// decodeEventLogV7Payload reconstructs TransactionInfo_Log (Data + unknown
// fields) from a V7 payload slice. Non-canonical or unknown tags fail closed.
func decodeEventLogV7Payload(raw []byte, dst *corepb.TransactionInfo_Log) error {
	if len(raw) == 0 {
		dst.Data = nil
		return nil
	}
	switch raw[0] {
	case eventLogV7PayloadTagRawData:
		if len(raw) == 1 {
			return errors.New("snapshots: non-canonical empty V7 raw-data payload")
		}
		dst.Data = append([]byte(nil), raw[1:]...)
		return nil
	case eventLogV7PayloadTagProtobuf:
		if err := proto.Unmarshal(raw[1:], dst); err != nil {
			return err
		}
		if len(dst.GetAddress()) != 0 || len(dst.GetTopics()) != 0 {
			return errors.New("snapshots: V7 fallback protobuf payload contains address or topics")
		}
		return nil
	default:
		return fmt.Errorf("snapshots: unsupported V7 payload tag 0x%02x", raw[0])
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

// encodeEventLogV7Rows encodes a V7 row frame in columnar layout to maximize
// Zstd compression across repeated contract addresses, topics, and payload
// lengths. Within a frame, payload offsets are deterministically reconstructed
// from firstRowPayloadOffset, payloadFrame transitions, and payloadLength.
func encodeEventLogV7Rows(rows []eventLogV3Row) ([]byte, error) {
	if len(rows) == 0 {
		return nil, nil
	}
	raw := make([]byte, 0, len(rows)*14)

	// Column 1: blockID deltas.
	for i, row := range rows {
		v := row.blockID
		if i > 0 {
			if row.blockID < rows[i-1].blockID {
				return nil, errors.New("snapshots: V7 row blockID regressed")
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
				return nil, errors.New("snapshots: V7 row txIndex regressed within block")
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
				return nil, errors.New("snapshots: V7 row logIndex regressed within transaction")
			}
			v = row.logIndex - rows[i-1].logIndex
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 4: txID deltas.
	for i, row := range rows {
		v := row.txID
		if i > 0 {
			if row.txID < rows[i-1].txID {
				return nil, errors.New("snapshots: V7 row txID regressed")
			}
			v = row.txID - rows[i-1].txID
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 5: addressID (raw for row 0, zigzag delta thereafter).
	for i, row := range rows {
		v := row.addressID
		if i > 0 {
			v = zigzagEncodeDelta(row.addressID, rows[i-1].addressID)
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 6: payloadFrame deltas + row 0 starting payloadOffset.
	raw = binary.AppendUvarint(raw, rows[0].payloadOffset)
	for i, row := range rows {
		v := row.payloadFrame
		if i > 0 {
			if row.payloadFrame < rows[i-1].payloadFrame {
				return nil, errors.New("snapshots: V7 row payloadFrame regressed")
			}
			v = row.payloadFrame - rows[i-1].payloadFrame
			var wantOffset uint64
			if v == 0 {
				var overflow bool
				wantOffset, overflow = checkedAdd(rows[i-1].payloadOffset, rows[i-1].payloadLength)
				if overflow {
					return nil, errors.New("snapshots: V7 row payloadOffset overflow")
				}
			}
			if row.payloadOffset != wantOffset {
				return nil, fmt.Errorf("snapshots: V7 row %d payloadOffset %d != expected %d", i, row.payloadOffset, wantOffset)
			}
		}
		raw = binary.AppendUvarint(raw, v)
	}
	// Column 7: payloadLength.
	for _, row := range rows {
		raw = binary.AppendUvarint(raw, row.payloadLength)
	}
	// Column 8: topic counts + per-position topicID columns.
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

// decodeEventLogV7Rows decodes a columnar V7 row frame into count rows.
func decodeEventLogV7Rows(raw []byte, count int) ([]eventLogV3Row, int, error) {
	if count == 0 {
		if len(raw) != 0 {
			return nil, 0, errors.New("V7 empty row frame has trailing bytes")
		}
		return nil, 0, nil
	}
	rows := make([]eventLogV3Row, count)
	reader := bytes.NewReader(raw)

	// Column 1: blockID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].blockID < v {
				return nil, 0, errors.New("V7 blockID overflow")
			}
			v += rows[i-1].blockID
		}
		rows[i].blockID = v
	}
	// Column 2: txIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID {
			if math.MaxUint64-rows[i-1].txIndex < v {
				return nil, 0, errors.New("V7 txIndex overflow")
			}
			v += rows[i-1].txIndex
		}
		rows[i].txIndex = v
	}
	// Column 3: logIndex.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 && rows[i].blockID == rows[i-1].blockID && rows[i].txIndex == rows[i-1].txIndex {
			if math.MaxUint64-rows[i-1].logIndex < v {
				return nil, 0, errors.New("V7 logIndex overflow")
			}
			v += rows[i-1].logIndex
		}
		rows[i].logIndex = v
	}
	// Column 4: txID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].txID < v {
				return nil, 0, errors.New("V7 txID overflow")
			}
			v += rows[i-1].txID
		}
		rows[i].txID = v
	}
	// Column 5: addressID.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			var decErr error
			v, decErr = zigzagDecodeDelta(v, rows[i-1].addressID)
			if decErr != nil {
				return nil, 0, fmt.Errorf("V7 addressID: %w", decErr)
			}
		}
		rows[i].addressID = v
	}
	// Column 6: row 0 payloadOffset + payloadFrame deltas.
	firstPayloadOffset, err := binary.ReadUvarint(reader)
	if err != nil {
		return nil, 0, err
	}
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if i > 0 {
			if math.MaxUint64-rows[i-1].payloadFrame < v {
				return nil, 0, errors.New("V7 payloadFrame overflow")
			}
			v += rows[i-1].payloadFrame
		}
		rows[i].payloadFrame = v
	}
	// Column 7: payloadLength + deterministic payloadOffset reconstruction.
	for i := 0; i < count; i++ {
		v, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		rows[i].payloadLength = v
		if i == 0 {
			rows[i].payloadOffset = firstPayloadOffset
		} else if rows[i].payloadFrame == rows[i-1].payloadFrame {
			nextOff, overflow := checkedAdd(rows[i-1].payloadOffset, rows[i-1].payloadLength)
			if overflow {
				return nil, 0, errors.New("V7 payloadOffset overflow")
			}
			rows[i].payloadOffset = nextOff
		} else {
			rows[i].payloadOffset = 0
		}
	}
	// Column 8: topic counts.
	topicCounts := make([]int, count)
	var totalTopics uint64
	maxTopics := 0
	for i := 0; i < count; i++ {
		tc, err := binary.ReadUvarint(reader)
		if err != nil {
			return nil, 0, err
		}
		if tc > uint64(reader.Len()) || tc > uint64(math.MaxInt) {
			return nil, 0, errors.New("V7 topic dictionary id count exceeds row frame")
		}
		nextTotal, overflow := checkedAdd(totalTopics, tc)
		if overflow || nextTotal > uint64(reader.Len()) {
			return nil, 0, errors.New("V7 total topic ids exceed row frame")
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
		topicSlab = make([]uint64, int(totalTopics))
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
					return nil, 0, err
				}
				if !havePrev {
					havePrev = true
				} else {
					var decErr error
					v, decErr = zigzagDecodeDelta(v, prevTopic)
					if decErr != nil {
						return nil, 0, fmt.Errorf("V7 topicID: %w", decErr)
					}
				}
				rows[i].topicIDs[pos] = v
				prevTopic = v
			}
		}
	}
	if reader.Len() != 0 {
		return nil, 0, errors.New("V7 row frame has trailing bytes")
	}
	return rows, cap(topicSlab) * 8, nil
}
