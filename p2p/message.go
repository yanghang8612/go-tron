package p2p

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
)

// MaxHandshakeMessageSize bounds pre-handshake HANDSHAKE_HELLO and STATUS frames
// so unauthenticated connections cannot force large buffer allocations.
// Matches libp2p release-v2.3.0 Parameter.MAX_PRE_HANDSHAKE_LENGTH (1024 bytes).
const MaxHandshakeMessageSize uint32 = 1024

const (
	smallCoalescedWriteSize = 4 << 10
	// maxCoalescedWriteSize bounds frames coalesced into a pooled contiguous write
	// buffer for single-syscall writes; larger frames use scatter/gather net.Buffers
	// (writev on TCP) to avoid copying multi-hundred-KiB payloads.
	maxCoalescedWriteSize = 64 << 10
)

var (
	smallWriteCoalescePool = sync.Pool{}
	largeWriteCoalescePool = sync.Pool{}
)

func writeCoalescePoolForCap(c int) *sync.Pool {
	if c <= smallCoalescedWriteSize+8 {
		return &smallWriteCoalescePool
	}
	return &largeWriteCoalescePool
}

func borrowWriteCoalesceBuf(minCap int) *[]byte {
	pool := writeCoalescePoolForCap(minCap)
	if v := pool.Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= minCap {
			return bp
		}
		// Drop undersized buffers instead of putting them back so the P-local
		// private slot upgrades cleanly to the larger working size.
	}
	size := minCap
	if size < 256 {
		size = 256
	}
	b := make([]byte, 0, size)
	return &b
}

func returnWriteCoalesceBuf(bp *[]byte) {
	if bp == nil || cap(*bp) > maxCoalescedWriteSize+8 {
		return
	}
	*bp = (*bp)[:0]
	writeCoalescePoolForCap(cap(*bp)).Put(bp)
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

// WriteMsg writes one framed message: varint32(1+len(payload)) || code || payload.
// `length` covers the type byte and the payload. Max total frame = MaxMessageSize (5 MB).
func WriteMsg(w io.Writer, code byte, payload []byte) error {
	total := uint32(1 + len(payload))
	if total >= MaxMessageSize {
		return fmt.Errorf("message too large: %d bytes (max <%d)", total, MaxMessageSize)
	}
	if len(payload) <= maxCoalescedWriteSize {
		bp := borrowWriteCoalesceBuf(6 + len(payload))
		buf := binary.AppendUvarint((*bp)[:0], uint64(total))
		buf = append(buf, code)
		buf = append(buf, payload...)
		err := writeAll(w, buf)
		*bp = buf[:0]
		returnWriteCoalesceBuf(bp)
		return err
	}
	var hdr [6]byte
	hlen := binary.PutUvarint(hdr[:], uint64(total))
	hdr[hlen] = code
	hlen++
	bufs := net.Buffers{hdr[:hlen], payload}
	_, err := bufs.WriteTo(w)
	return err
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
	var scratch []byte
	if cap(buf) >= 1 {
		scratch = buf[:1]
	}
	length, vlen, err := readVarint32WithLen(r, scratch)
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
	// Read large frames incrementally, growing out by at most 2x the bytes
	// already received (and never past length) so a 4-byte varint header cannot
	// force a 5 MB allocation before payload bytes actually arrive, while calling
	// io.ReadFull directly into the newly extended tail without an intermediate chunk copy.
	total := int(length)
	out := make([]byte, 0, incrementalThreshold)
	for len(out) < total {
		prev := len(out)
		step := cap(out) - prev
		if step == 0 {
			nextCap := cap(out) * 2
			if nextCap > total {
				nextCap = total
			}
			grown := make([]byte, prev, nextCap)
			copy(grown, out)
			out = grown
			step = nextCap - prev
		}
		if rem := total - prev; step > rem {
			step = rem
		}
		out = out[:prev+step]
		n, err := io.ReadFull(r, out[prev:])
		if err != nil {
			return nil, vlen + prev + n, err
		}
	}
	return out, vlen + len(out), nil
}

// WriteFrameBody writes a varint32-framed message with the given body bytes.
// Used post-handshake, where the body is a serialized CompressMessage.
func WriteFrameBody(w io.Writer, body []byte) error {
	if uint32(len(body)) >= MaxMessageSize {
		return fmt.Errorf("message too large: %d bytes (max <%d)", len(body), MaxMessageSize)
	}
	if len(body) <= maxCoalescedWriteSize {
		bp := borrowWriteCoalesceBuf(5 + len(body))
		buf := binary.AppendUvarint((*bp)[:0], uint64(len(body)))
		buf = append(buf, body...)
		err := writeAll(w, buf)
		*bp = buf[:0]
		returnWriteCoalesceBuf(bp)
		return err
	}
	var hdr [5]byte
	hlen := binary.PutUvarint(hdr[:], uint64(len(body)))
	bufs := net.Buffers{hdr[:hlen], body}
	_, err := bufs.WriteTo(w)
	return err
}
