package p2p

import (
	"fmt"

	"github.com/golang/snappy"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// WrapPostHandshake builds a CompressMessage wrapping [code || payload].
// Matches libp2p's ProtoUtil.compressMessage: tries snappy, keeps whichever
// is smaller. The inner bytes are always [1-byte type][payload].
//
// Returns the proto-marshaled CompressMessage — ready to be framed by WriteMsg
// (which prepends the varint length). The CompressMessage byte stream itself
// is what the peer expects to read as the post-handshake frame body.
func WrapPostHandshake(code byte, payload []byte) ([]byte, error) {
	if uint64(1+len(payload)) >= MaxMessageSize {
		return nil, fmt.Errorf("message too large: %d bytes (max <%d)", 1+len(payload), MaxMessageSize)
	}
	inner := make([]byte, 1+len(payload))
	inner[0] = code
	copy(inner[1:], payload)

	compressType := p2ppb.CompressMessage_uncompress
	outerData := inner
	compressed := snappy.Encode(nil, inner)
	if len(compressed) < len(inner) {
		compressType = p2ppb.CompressMessage_snappy
		outerData = compressed
	}

	wrap := &p2ppb.CompressMessage{
		Type: compressType,
		Data: outerData,
	}
	out, err := proto.Marshal(wrap)
	if err != nil {
		return nil, err
	}
	if uint64(len(out)) >= MaxMessageSize {
		return nil, fmt.Errorf("wrapped message too large: %d bytes (max <%d)", len(out), MaxMessageSize)
	}
	return out, nil
}

func decodeBoundedSnappy(compressed []byte) ([]byte, error) {
	decodedLen, err := snappy.DecodedLen(compressed)
	if err != nil {
		return nil, fmt.Errorf("snappy decoded len: %w", err)
	}
	if decodedLen <= 0 || uint32(decodedLen) >= MaxMessageSize {
		return nil, fmt.Errorf("snappy decoded length %d out of bounds (max <%d)", decodedLen, MaxMessageSize)
	}
	inner, err := snappy.Decode(make([]byte, decodedLen), compressed)
	if err != nil {
		return nil, fmt.Errorf("snappy decode: %w", err)
	}
	if len(inner) == 0 || uint32(len(inner)) >= MaxMessageSize {
		return nil, fmt.Errorf("snappy decoded length %d out of bounds (max <%d)", len(inner), MaxMessageSize)
	}
	return inner, nil
}

// UnwrapPostHandshake is the inverse of WrapPostHandshake. It parses a
// CompressMessage, decompresses if necessary, and returns (code, payload).
// The CompressMessage.data contains [type_byte][payload_bytes].
//
// `frame` is the complete post-handshake frame body (after the varint length
// prefix is stripped — i.e., what ReadMsg currently returns as (code, payload)
// concatenated). Pass `append([]byte{code}, payload...)` from a ReadMsg result.
func UnwrapPostHandshake(frame []byte) (byte, []byte, error) {
	// Normal Go and java-tron send the wrapper in canonical field order. For a
	// snappy frame the compressed bytes are consumed synchronously, so decode
	// directly from the frame instead of making proto.Unmarshal's redundant
	// copy first. Any non-canonical or extended wire form keeps the generated
	// protobuf decoder below, preserving its compatibility and error behavior.
	if compressed, ok := canonicalSnappyFrameData(frame); ok {
		inner, err := decodeBoundedSnappy(compressed)
		if err != nil {
			return 0, nil, err
		}
		return inner[0], inner[1:], nil
	}

	var msg p2ppb.CompressMessage
	if err := protoUnmarshalDiscardUnknown.Unmarshal(frame, &msg); err != nil {
		return 0, nil, fmt.Errorf("unwrap: %w", err)
	}
	var inner []byte
	switch msg.Type {
	case p2ppb.CompressMessage_uncompress:
		inner = msg.Data
	case p2ppb.CompressMessage_snappy:
		var err error
		inner, err = decodeBoundedSnappy(msg.Data)
		if err != nil {
			return 0, nil, err
		}
	default:
		return 0, nil, fmt.Errorf("unwrap: unsupported compress type %d", msg.Type)
	}
	if len(inner) == 0 {
		return 0, nil, fmt.Errorf("unwrap: empty inner payload")
	}
	if uint32(len(inner)) >= MaxMessageSize {
		return 0, nil, fmt.Errorf("unwrap: message too large: %d bytes (max <%d)", len(inner), MaxMessageSize)
	}
	return inner[0], inner[1:], nil
}

// canonicalSnappyFrameData recognizes exactly the normal protobuf encoding:
// field 1 (type=snappy), then field 2 (data), with canonical length encoding
// and no trailing fields. Restricting the fast path this tightly means unusual
// but valid protobuf forms continue through proto.Unmarshal.
func canonicalSnappyFrameData(frame []byte) ([]byte, bool) {
	// 0x08 = field 1/varint, 0x01 = snappy, 0x12 = field 2/bytes.
	if len(frame) < 4 || frame[0] != 0x08 || frame[1] != 0x01 || frame[2] != 0x12 {
		return nil, false
	}
	data, size := protowire.ConsumeBytes(frame[3:])
	if size < 0 || 3+size != len(frame) || size != protowire.SizeBytes(len(data)) {
		return nil, false
	}
	return data, true
}
