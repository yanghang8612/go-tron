package p2p

import (
	"encoding/binary"
	"fmt"
	"sync"

	"github.com/golang/snappy"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	// minSnappyInnerLen is the smallest inner frame size ([code || payload]) for
	// which Snappy output can mathematically be strictly shorter than the input:
	// Snappy encodes 1B length varint + 1B literal tag + 1B literal + 2B copy = 5B
	// minimum, so len(inner) <= 5 can never shrink.
	minSnappyInnerLen = 6

	// smallPooledCompressBuf splits small control/INV scratch buffers from large
	// block scratch buffers so small frames never poison the large-frame pool.
	smallPooledCompressBuf = 4 << 10

	// maxPooledCompressBuf caps scratch slices returned to compressScratchPool
	// (2 MiB accommodates 1 MiB blocks plus snappy.MaxEncodedLen without pinning
	// near-MaxMessageSize buffers).
	maxPooledCompressBuf = 2 << 20
)

var (
	smallCompressScratchPool = sync.Pool{}
	largeCompressScratchPool = sync.Pool{}
	emptyUnwrapPayload       = []byte{}
)

func compressPoolForCap(c int) *sync.Pool {
	if c <= smallPooledCompressBuf {
		return &smallCompressScratchPool
	}
	return &largeCompressScratchPool
}

func borrowCompressBuf(minCap int) *[]byte {
	pool := compressPoolForCap(minCap)
	if v := pool.Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= minCap {
			return bp
		}
		// Drop undersized buffers instead of putting them back, which would refill
		// the P-local private slot and force repeated reallocations on large frames.
	}
	b := make([]byte, 0, minCap)
	return &b
}

func returnCompressBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxPooledCompressBuf {
		return
	}
	*bp = (*bp)[:0]
	compressPoolForCap(cap(*bp)).Put(bp)
}

// WrapPostHandshake builds a CompressMessage wrapping [code || payload].
// Matches libp2p's ProtoUtil.compressMessage: tries snappy, keeps whichever
// is smaller. The inner bytes are always [1-byte type][payload].
//
// Returns the proto-marshaled CompressMessage — ready to be framed by WriteFrameBody
// (which prepends the varint length). The CompressMessage byte stream itself
// is what the peer expects to read as the post-handshake frame body.
func WrapPostHandshake(code byte, payload []byte) ([]byte, error) {
	return wrapPostHandshakeInto(nil, false, code, payload)
}

// wrapPostHandshakeInto builds a canonical CompressMessage directly into dst
// (optionally prepending the TCP varint32 frame length when includeVarint is true).
// Calling with dst == nil allocates a single exact-sized output slice.
func wrapPostHandshakeInto(dst []byte, includeVarint bool, code byte, payload []byte) ([]byte, error) {
	innerLen := 1 + len(payload)
	if uint64(innerLen) >= MaxMessageSize {
		return nil, fmt.Errorf("message too large: %d bytes (max <%d)", innerLen, MaxMessageSize)
	}

	var useSnappy bool
	var compressed []byte
	var snappyBP *[]byte
	if innerLen >= minSnappyInnerLen {
		innerBP := borrowCompressBuf(innerLen)
		inner := (*innerBP)[:innerLen]
		inner[0] = code
		copy(inner[1:], payload)

		maxEnc := snappy.MaxEncodedLen(innerLen)
		snappyBP = borrowCompressBuf(maxEnc)
		compressed = snappy.Encode((*snappyBP)[:cap(*snappyBP)], inner)
		returnCompressBuf(innerBP)
		if len(compressed) < innerLen {
			useSnappy = true
		} else {
			returnCompressBuf(snappyBP)
			snappyBP = nil
			compressed = nil
		}
	}
	if snappyBP != nil {
		defer returnCompressBuf(snappyBP)
	}

	var bodyLen int
	if useSnappy {
		// Canonical proto3 CompressMessage{Type: snappy(1), Data: compressed}:
		// [0x08, 0x01, 0x12, varint(len(compressed)), compressed...]
		bodyLen = 3 + protowire.SizeVarint(uint64(len(compressed))) + len(compressed)
	} else {
		// Canonical proto3 CompressMessage{Type: uncompress(0), Data: [code, payload...]}:
		// field 1 (default 0) omitted -> [0x12, varint(innerLen), code, payload...]
		bodyLen = 1 + protowire.SizeVarint(uint64(innerLen)) + innerLen
	}
	if uint64(bodyLen) >= MaxMessageSize {
		return nil, fmt.Errorf("wrapped message too large: %d bytes (max <%d)", bodyLen, MaxMessageSize)
	}

	vlen := 0
	if includeVarint {
		vlen = varint32Size(uint32(bodyLen))
	}
	totalLen := vlen + bodyLen

	var out []byte
	if cap(dst) >= totalLen {
		out = dst[:0]
	} else {
		out = make([]byte, 0, totalLen)
	}
	if includeVarint {
		var vbuf [5]byte
		n := binary.PutUvarint(vbuf[:], uint64(bodyLen))
		out = append(out, vbuf[:n]...)
	}
	if useSnappy {
		out = append(out, 0x08, 0x01, 0x12)
		out = protowire.AppendVarint(out, uint64(len(compressed)))
		out = append(out, compressed...)
	} else {
		out = append(out, 0x12)
		out = protowire.AppendVarint(out, uint64(innerLen))
		out = append(out, code)
		out = append(out, payload...)
	}
	return out, nil
}

// PreparedMsg holds an immutable application message whose post-handshake
// transport framing is computed lazily once per transport mode (compressed vs
// plain) and shared across multiple peers without re-running Snappy compression
// or protobuf wrapping on every peer's writeLoop.
type PreparedMsg struct {
	code        byte
	payload     []byte
	queuedBytes int64

	compOnce sync.Once
	compWire []byte // full TCP wire frame: [varint32(len(body))][CompressMessage]
	compErr  error
}

// NewPreparedMsg creates a reusable prepared message for broadcasting the same
// (code, payload) to multiple peers. Callers must not mutate payload after
// passing it to NewPreparedMsg.
func NewPreparedMsg(code byte, payload []byte) *PreparedMsg {
	return &PreparedMsg{
		code:        code,
		payload:     payload,
		queuedBytes: frameBudgetBytes(payload),
	}
}

// Code returns the application message type code.
func (m *PreparedMsg) Code() byte {
	if m == nil {
		return 0
	}
	return m.code
}

// Payload returns the raw application payload bytes.
func (m *PreparedMsg) Payload() []byte {
	if m == nil {
		return nil
	}
	return m.payload
}

// compressedWire lazily builds and caches the full post-handshake compressed
// TCP wire frame ([varint32][CompressMessage]) once across all concurrent peers.
func (m *PreparedMsg) compressedWire() ([]byte, error) {
	m.compOnce.Do(func() {
		m.compWire, m.compErr = wrapPostHandshakeInto(nil, true, m.code, m.payload)
	})
	return m.compWire, m.compErr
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
	// copy first. For an uncompressed frame, copy data[1:] directly into a newly
	// allocated owned slice to preserve caller ownership across frameBuf reuse.
	// Any non-canonical or extended wire form keeps the generated protobuf
	// decoder below, preserving its compatibility and error behavior.
	if compressed, ok := canonicalSnappyFrameData(frame); ok {
		inner, err := decodeBoundedSnappy(compressed)
		if err != nil {
			return 0, nil, err
		}
		return inner[0], inner[1:], nil
	}
	if data, ok := canonicalUncompressFrameData(frame); ok {
		if len(data) == 0 {
			return 0, nil, fmt.Errorf("unwrap: empty inner payload")
		}
		if uint32(len(data)) >= MaxMessageSize {
			return 0, nil, fmt.Errorf("unwrap: message too large: %d bytes (max <%d)", len(data), MaxMessageSize)
		}
		code := data[0]
		if len(data) == 1 {
			return code, emptyUnwrapPayload[:0:0], nil
		}
		payload := make([]byte, len(data)-1)
		copy(payload, data[1:])
		return code, payload, nil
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

// canonicalUncompressFrameData recognizes the canonical proto3 uncompressed
// CompressMessage encoding: omitted default field 1 (type=uncompress=0),
// followed solely by field 2 (0x12) with canonical varint length and no
// trailing fields. Any trailing field (including reordered field 1) falls back
// to proto.Unmarshal.
func canonicalUncompressFrameData(frame []byte) ([]byte, bool) {
	if len(frame) < 2 || frame[0] != 0x12 {
		return nil, false
	}
	data, size := protowire.ConsumeBytes(frame[1:])
	if size < 0 || 1+size != len(frame) || size != protowire.SizeBytes(len(data)) {
		return nil, false
	}
	return data, true
}
