package p2p

import (
	"bytes"
	"fmt"
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

var frameBodyBenchmarkSink []byte

func BenchmarkReadFrameBody(b *testing.B) {
	for _, size := range []int{64, 16 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := make([]byte, size)
			var framed bytes.Buffer
			if err := WriteFrameBody(&framed, payload); err != nil {
				b.Fatal(err)
			}
			frame := framed.Bytes()
			var reader bytes.Reader
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for b.Loop() {
				reader.Reset(frame)
				body, err := ReadFrameBody(&reader)
				if err != nil {
					b.Fatal(err)
				}
				frameBodyBenchmarkSink = body
			}
		})
	}
}

func BenchmarkReadFrameBodyReuse(b *testing.B) {
	for _, size := range []int{64, 16 << 10, 128 << 10, 256 << 10} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := make([]byte, size)
			var framed bytes.Buffer
			if err := WriteFrameBody(&framed, payload); err != nil {
				b.Fatal(err)
			}
			frame := framed.Bytes()
			var reader bytes.Reader
			bodyBuf := make([]byte, 0, size)
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for b.Loop() {
				reader.Reset(frame)
				body, err := readFrameBodyInto(&reader, bodyBuf)
				if err != nil {
					b.Fatal(err)
				}
				frameBodyBenchmarkSink = body
				bodyBuf = body[:0]
			}
		})
	}
}

// BenchmarkReadFrameBodyAlternatingSmallLarge exercises the readLoop frameBuf
// retention rule when alternating 128B frames and 512 KiB (> 256 KiB) frames:
// preserving frameBuf prevents re-allocating small buffers after every large frame.
func BenchmarkReadFrameBodyAlternatingSmallLarge(b *testing.B) {
	var smallFramed, largeFramed bytes.Buffer
	if err := WriteFrameBody(&smallFramed, make([]byte, 128)); err != nil {
		b.Fatal(err)
	}
	if err := WriteFrameBody(&largeFramed, make([]byte, 512<<10)); err != nil {
		b.Fatal(err)
	}
	small := smallFramed.Bytes()
	large := largeFramed.Bytes()

	var reader bytes.Reader
	frameBuf := make([]byte, 0, 128<<10)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		if i%16 == 0 {
			reader.Reset(large)
		} else {
			reader.Reset(small)
		}
		body, err := readFrameBodyInto(&reader, frameBuf)
		if err != nil {
			b.Fatal(err)
		}
		frameBodyBenchmarkSink = body
		if cap(body) <= maxReusableFrameBodyCapacity && cap(body) >= cap(frameBuf) {
			frameBuf = body[:0]
		}
	}
}

func TestEncodeDecodeMessage(t *testing.T) {
	inv := &corepb.Inventory{
		Type: corepb.Inventory_BLOCK,
		Ids:  [][]byte{{1, 2, 3}},
	}
	data, _ := proto.Marshal(inv)

	var buf bytes.Buffer
	err := WriteMsg(&buf, MsgInventory, data)
	if err != nil {
		t.Fatal(err)
	}

	code, payload, err := ReadMsg(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if code != MsgInventory {
		t.Fatalf("code: want 0x%02x, got 0x%02x", MsgInventory, code)
	}
	if !bytes.Equal(payload, data) {
		t.Fatal("payload mismatch")
	}
}

func TestReadMsgTooLarge(t *testing.T) {
	var buf bytes.Buffer
	// Write a varint frame claiming 20 MB — exceeds MaxMessageSize (5 MB).
	WriteVarint32(&buf, 20*1024*1024)
	_, _, err := ReadMsg(&buf)
	if err == nil {
		t.Fatal("expected error for oversized message")
	}
}

func TestPingPongEmptyPayload(t *testing.T) {
	var buf bytes.Buffer
	err := WriteMsg(&buf, MsgPing, nil)
	if err != nil {
		t.Fatal(err)
	}
	code, payload, err := ReadMsg(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if code != MsgPing {
		t.Fatalf("code: want 0x%02x, got 0x%02x", MsgPing, code)
	}
	if len(payload) != 0 {
		t.Fatalf("expected empty payload, got %d bytes", len(payload))
	}
}

func TestExactMaxMessageSizeRejected(t *testing.T) {
	var buf bytes.Buffer
	WriteVarint32(&buf, MaxMessageSize)
	if _, _, err := ReadMsg(&buf); err == nil {
		t.Fatal("expected error for exact MaxMessageSize frame")
	}
	if err := WriteMsg(&buf, MsgBlock, make([]byte, MaxMessageSize-1)); err == nil {
		t.Fatal("expected WriteMsg error for total == MaxMessageSize")
	}
	if err := WriteFrameBody(&buf, make([]byte, MaxMessageSize)); err == nil {
		t.Fatal("expected WriteFrameBody error for len == MaxMessageSize")
	}
}

type countingWriter struct {
	buf    bytes.Buffer
	writes int
}

func (c *countingWriter) Write(p []byte) (int, error) {
	c.writes++
	return c.buf.Write(p)
}

func TestWriteFrameBodyAndWriteMsgCoalescedAndLargeRoundtrip(t *testing.T) {
	// Small/medium frames (<= 64 KiB) must coalesce into a single Write call.
	for _, sz := range []int{0, 1, 64, 4096, 64 << 10} {
		payload := bytes.Repeat([]byte{byte(sz%251 + 1)}, sz)
		var cw countingWriter
		if err := WriteMsg(&cw, MsgInventory, payload); err != nil {
			t.Fatalf("WriteMsg(%d): %v", sz, err)
		}
		if cw.writes != 1 {
			t.Fatalf("WriteMsg(%d) issued %d writes, want 1", sz, cw.writes)
		}
		code, got, err := ReadMsg(&cw.buf)
		if err != nil || code != MsgInventory || !bytes.Equal(got, payload) {
			t.Fatalf("ReadMsg(%d) mismatch: code=%#x len=%d err=%v", sz, code, len(got), err)
		}

		if sz > 0 {
			var cw2 countingWriter
			if err := WriteFrameBody(&cw2, payload); err != nil {
				t.Fatalf("WriteFrameBody(%d): %v", sz, err)
			}
			if cw2.writes != 1 {
				t.Fatalf("WriteFrameBody(%d) issued %d writes, want 1", sz, cw2.writes)
			}
			body, err := ReadFrameBody(&cw2.buf)
			if err != nil || !bytes.Equal(body, payload) {
				t.Fatalf("ReadFrameBody(%d) mismatch: len=%d err=%v", sz, len(body), err)
			}
		}
	}

	// Large frames (> 64 KiB, including 128 KiB, 256 KiB, 512 KiB, 1 MiB) roundtrip
	// accurately with exact final capacity and incremental DoS protection.
	for _, sz := range []int{128 << 10, 256 << 10, 512 << 10, 1 << 20} {
		payload := make([]byte, sz)
		for i := range payload {
			payload[i] = byte(i*31 + 7)
		}
		var buf bytes.Buffer
		if err := WriteFrameBody(&buf, payload); err != nil {
			t.Fatalf("WriteFrameBody(%d): %v", sz, err)
		}
		body, err := ReadFrameBody(&buf)
		if err != nil {
			t.Fatalf("ReadFrameBody(%d): %v", sz, err)
		}
		if !bytes.Equal(body, payload) {
			t.Fatalf("ReadFrameBody(%d) data mismatch", sz)
		}
		if cap(body) != sz {
			t.Fatalf("ReadFrameBody(%d) cap=%d, want exact %d", sz, cap(body), sz)
		}

		// Also verify WriteMsg + ReadMsg for large uncompressed payloads.
		var buf2 bytes.Buffer
		if err := WriteMsg(&buf2, MsgBlock, payload); err != nil {
			t.Fatalf("WriteMsg(%d): %v", sz, err)
		}
		code, got, err := ReadMsg(&buf2)
		if err != nil || code != MsgBlock || !bytes.Equal(got, payload) {
			t.Fatalf("ReadMsg(%d) mismatch: code=%#x len=%d err=%v", sz, code, len(got), err)
		}
	}

	// DoS check: truncated 4 MiB frame returns error + exact wireLen without reading past EOF.
	var trunc bytes.Buffer
	_ = WriteVarint32(&trunc, 4<<20)
	trunc.Write(make([]byte, 100))
	_, wireLen, err := readFrameBodyLimit(&trunc, nil, MaxMessageSize)
	if err == nil {
		t.Fatal("expected error on truncated 4 MiB frame")
	}
	wantWireLen := varint32Size(4<<20) + 100
	if wireLen != wantWireLen {
		t.Fatalf("truncated wireLen = %d, want %d", wireLen, wantWireLen)
	}
}
