package p2p

import (
	"fmt"
	"io"
)

// MaxHandshakeMessageSize bounds pre-handshake HANDSHAKE_HELLO and STATUS frames
// so unauthenticated connections cannot force large buffer allocations.
// Matches libp2p release-v2.3.0 Parameter.MAX_PRE_HANDSHAKE_LENGTH (1024 bytes).
const MaxHandshakeMessageSize uint32 = 1024

// WriteMsg writes one framed message: varint32(1+len(payload)) || code || payload.
// `length` covers the type byte and the payload. Max total frame = MaxMessageSize (5 MB).
func WriteMsg(w io.Writer, code byte, payload []byte) error {
	total := uint32(1 + len(payload))
	if total >= MaxMessageSize {
		return fmt.Errorf("message too large: %d bytes (max <%d)", total, MaxMessageSize)
	}
	if err := WriteVarint32(w, total); err != nil {
		return err
	}
	if _, err := w.Write([]byte{code}); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := w.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

// ReadMsg reads one framed message, returning (code, payload, error).
// Rejects frames where length == 0 or length > MaxMessageSize.
// Pre-handshake usage: first byte of the frame body is the message code.
func ReadMsg(r io.Reader) (byte, []byte, error) {
	return ReadMsgLimit(r, MaxMessageSize)
}

// ReadMsgLimit reads one framed message bounded by maxSize bytes.
func ReadMsgLimit(r io.Reader, maxSize uint32) (byte, []byte, error) {
	body, _, err := readFrameBodyLimit(r, nil, maxSize)
	if err != nil {
		return 0, nil, err
	}
	if len(body) == 0 {
		return 0, nil, fmt.Errorf("empty frame")
	}
	return body[0], body[1:], nil
}

// ReadFrameBody reads one varint32-framed message and returns the raw body
// bytes (without any per-frame parsing). Used post-handshake, where the
// body is a CompressMessage proto rather than [code][payload].
func ReadFrameBody(r io.Reader) ([]byte, error) {
	body, _, err := readFrameBodyLimit(r, nil, MaxMessageSize)
	return body, err
}

// readFrameBodyInto is ReadFrameBody with caller-owned scratch. The returned
// body aliases buf when its capacity is sufficient; callers must not reuse buf
// until they have finished consuming the body.
func readFrameBodyInto(r io.Reader, buf []byte) ([]byte, error) {
	body, _, err := readFrameBodyLimit(r, buf, MaxMessageSize)
	return body, err
}

func readFrameBodyLimit(r io.Reader, buf []byte, maxSize uint32) ([]byte, int, error) {
	if cap(buf) == 0 {
		buf = make([]byte, 0, 1)
	}
	length, vlen, err := readVarint32WithLen(r, buf[:1])
	if err != nil {
		return nil, vlen, err
	}
	if length == 0 {
		return nil, vlen, fmt.Errorf("empty frame")
	}
	if maxSize == 0 || maxSize > MaxMessageSize {
		maxSize = MaxMessageSize
	}
	if length >= maxSize {
		return nil, vlen, fmt.Errorf("frame too large: %d bytes", length)
	}
	const incrementalThreshold = 64 << 10
	if uint32(cap(buf)) >= length {
		buf = buf[:length]
		n, err := io.ReadFull(r, buf)
		if err != nil {
			return nil, vlen + n, err
		}
		return buf, vlen + n, nil
	}
	if length <= incrementalThreshold {
		out := make([]byte, length)
		n, err := io.ReadFull(r, out)
		if err != nil {
			return nil, vlen + n, err
		}
		return out, vlen + n, nil
	}
	// Read large frames incrementally in bounded chunks so a 4-byte varint header
	// cannot force a 5 MB allocation before payload bytes actually arrive.
	var out []byte
	remaining := int(length)
	var chunk [incrementalThreshold]byte
	for remaining > 0 {
		step := len(chunk)
		if remaining < step {
			step = remaining
		}
		n, err := io.ReadFull(r, chunk[:step])
		if err != nil {
			return nil, vlen + len(out) + n, err
		}
		out = append(out, chunk[:step]...)
		remaining -= step
	}
	return out, vlen + len(out), nil
}

// WriteFrameBody writes a varint32-framed message with the given body bytes.
// Used post-handshake, where the body is a serialized CompressMessage.
func WriteFrameBody(w io.Writer, body []byte) error {
	if uint32(len(body)) >= MaxMessageSize {
		return fmt.Errorf("message too large: %d bytes (max <%d)", len(body), MaxMessageSize)
	}
	if err := WriteVarint32(w, uint32(len(body))); err != nil {
		return err
	}
	_, err := w.Write(body)
	return err
}
