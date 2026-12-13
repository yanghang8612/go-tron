package p2p

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"runtime"
	"testing"

	"github.com/golang/snappy"
	p2ppb "github.com/tronprotocol/go-tron/proto/p2p"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

var unwrapPayloadBenchmarkSink []byte

func BenchmarkUnwrapPostHandshakeSnappy(b *testing.B) {
	for _, size := range []int{1024, 64 << 10} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := make([]byte, size)
			wrapped, err := WrapPostHandshake(MsgBlock, payload)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for b.Loop() {
				_, got, err := UnwrapPostHandshake(wrapped)
				if err != nil {
					b.Fatal(err)
				}
				unwrapPayloadBenchmarkSink = got
			}
		})
	}
}

func TestCompressRoundtripUncompressed(t *testing.T) {
	payload := []byte("hello world")
	wrapped, err := WrapPostHandshake(0x20, payload)
	if err != nil {
		t.Fatal(err)
	}
	code, got, err := UnwrapPostHandshake(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0x20 {
		t.Fatalf("code: got %#x want 0x20", code)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload: got %q want %q", got, payload)
	}
}

func TestCompressRoundtripHighlyCompressible(t *testing.T) {
	// Snappy should win on this — all zeros.
	payload := make([]byte, 10000)
	wrapped, err := WrapPostHandshake(0x08, payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(wrapped) >= len(payload) {
		t.Fatalf("expected wrapped < payload for compressible input; got wrapped=%d payload=%d",
			len(wrapped), len(payload))
	}
	code, got, err := UnwrapPostHandshake(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0x08 {
		t.Fatalf("code: got %#x want 0x08", code)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload mismatch")
	}
}

func TestCompressRoundtripEmptyPayload(t *testing.T) {
	wrapped, err := WrapPostHandshake(0xFF, nil)
	if err != nil {
		t.Fatal(err)
	}
	code, got, err := UnwrapPostHandshake(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0xFF {
		t.Fatalf("code: got %#x want 0xFF", code)
	}
	if len(got) != 0 {
		t.Fatalf("payload: got %d bytes, want 0", len(got))
	}
}

func TestUnwrapPayloadOwnsFrameBytes(t *testing.T) {
	want := []byte("payload retained after the frame scratch is reused")
	wrapped, err := WrapPostHandshake(0x20, want)
	if err != nil {
		t.Fatal(err)
	}
	code, got, err := UnwrapPostHandshake(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	clear(wrapped)
	if code != 0x20 || !bytes.Equal(got, want) {
		t.Fatalf("payload changed after frame reuse: code=%#x got=%q want=%q", code, got, want)
	}
}

func TestCanonicalSnappyFrameFastPathAndFallback(t *testing.T) {
	want := bytes.Repeat([]byte{0xab}, 10_000)
	wrapped, err := WrapPostHandshake(MsgBlock, want)
	if err != nil {
		t.Fatal(err)
	}
	compressed, ok := canonicalSnappyFrameData(wrapped)
	if !ok {
		t.Fatal("normal snappy wrapper missed the canonical fast path")
	}

	// Unknown fields are valid protobuf and must use the generated-decoder
	// fallback rather than being silently accepted by the narrow fast path.
	extended := protowire.AppendTag(append([]byte(nil), wrapped...), 100, protowire.VarintType)
	extended = protowire.AppendVarint(extended, 7)
	if _, ok := canonicalSnappyFrameData(extended); ok {
		t.Fatal("extended wrapper incorrectly accepted as canonical")
	}
	code, got, err := UnwrapPostHandshake(extended)
	if err != nil || code != MsgBlock || !bytes.Equal(got, want) {
		t.Fatalf("fallback wrapper decode = code %#x payload %d err %v", code, len(got), err)
	}

	// A valid field-order permutation likewise falls back and retains protobuf
	// compatibility. compressed aliases wrapped only while this test builds it.
	reordered := protowire.AppendTag(nil, 2, protowire.BytesType)
	reordered = protowire.AppendBytes(reordered, compressed)
	reordered = protowire.AppendTag(reordered, 1, protowire.VarintType)
	reordered = protowire.AppendVarint(reordered, 1)
	if _, ok := canonicalSnappyFrameData(reordered); ok {
		t.Fatal("reordered wrapper incorrectly accepted as canonical")
	}
	code, got, err = UnwrapPostHandshake(reordered)
	if err != nil || code != MsgBlock || !bytes.Equal(got, want) {
		t.Fatalf("reordered wrapper decode = code %#x payload %d err %v", code, len(got), err)
	}
}

func TestUnwrapRejectsSnappyBombAndUnsupportedType(t *testing.T) {
	// Snappy stream whose header claims MaxMessageSize uncompressed bytes.
	bomb := protowire.AppendVarint(nil, uint64(MaxMessageSize))
	bomb = append(bomb, 0x00, 0x00) // invalid literal body after declared length

	canonical := protowire.AppendTag(nil, 1, protowire.VarintType)
	canonical = protowire.AppendVarint(canonical, 1) // CompressMessage_snappy
	canonical = protowire.AppendTag(canonical, 2, protowire.BytesType)
	canonical = protowire.AppendBytes(canonical, bomb)
	if _, _, err := UnwrapPostHandshake(canonical); err == nil {
		t.Fatal("expected canonical path to reject snappy bomb >= MaxMessageSize")
	}

	// Fallback path (reordered fields) must also reject snappy bomb.
	reordered := protowire.AppendTag(nil, 2, protowire.BytesType)
	reordered = protowire.AppendBytes(reordered, bomb)
	reordered = protowire.AppendTag(reordered, 1, protowire.VarintType)
	reordered = protowire.AppendVarint(reordered, 1)
	if _, _, err := UnwrapPostHandshake(reordered); err == nil {
		t.Fatal("expected fallback path to reject snappy bomb >= MaxMessageSize")
	}

	// Unsupported CompressType must be rejected.
	badType := protowire.AppendTag(nil, 1, protowire.VarintType)
	badType = protowire.AppendVarint(badType, 99)
	badType = protowire.AppendTag(badType, 2, protowire.BytesType)
	badType = protowire.AppendBytes(badType, []byte{0x20, 0x01})
	if _, _, err := UnwrapPostHandshake(badType); err == nil {
		t.Fatal("expected unsupported compress type error")
	}

	// WrapPostHandshake rejects payload of MaxMessageSize-1 (total 1+payload == MaxMessageSize).
	if _, err := WrapPostHandshake(MsgBlock, make([]byte, MaxMessageSize-1)); err == nil {
		t.Fatal("expected WrapPostHandshake to reject total >= MaxMessageSize")
	}
}

func makePseudoRandomPayload(n int) []byte {
	out := make([]byte, n)
	var state [32]byte
	for off := 0; off < n; off += len(state) {
		state = sha256.Sum256(state[:])
		copy(out[off:], state[:])
	}
	return out
}

func TestWrapPostHandshakeWireParityWithProtoMarshal(t *testing.T) {
	sizes := []int{0, 1, 2, 4, 5, 6, 7, 64, 1024, 65536}
	for _, compressible := range []bool{false, true} {
		for _, sz := range sizes {
			var payload []byte
			if compressible {
				payload = bytes.Repeat([]byte{0x42}, sz)
			} else {
				payload = makePseudoRandomPayload(sz)
			}
			got, err := WrapPostHandshake(MsgBlock, payload)
			if err != nil {
				t.Fatalf("WrapPostHandshake(compressible=%v, sz=%d): %v", compressible, sz, err)
			}

			// Reference encoding using proto.Marshal(&p2ppb.CompressMessage{}).
			inner := make([]byte, 1+len(payload))
			inner[0] = MsgBlock
			copy(inner[1:], payload)
			cType := p2ppb.CompressMessage_uncompress
			outerData := inner
			if comp := snappy.Encode(nil, inner); len(comp) < len(inner) {
				cType = p2ppb.CompressMessage_snappy
				outerData = comp
			}
			want, err := proto.Marshal(&p2ppb.CompressMessage{Type: cType, Data: outerData})
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("wire mismatch (compressible=%v, sz=%d): got %x want %x", compressible, sz, got, want)
			}

			code, decoded, err := UnwrapPostHandshake(got)
			if err != nil || code != MsgBlock || !bytes.Equal(decoded, payload) {
				t.Fatalf("roundtrip failed (compressible=%v, sz=%d): code=%#x len=%d err=%v", compressible, sz, code, len(decoded), err)
			}
		}
	}
}

func TestCanonicalUncompressFastPathOwnershipAndFallback(t *testing.T) {
	// 1. Canonical uncompressed frame hits canonicalUncompressFrameData and owns its bytes.
	want := makePseudoRandomPayload(128)
	wrapped, err := WrapPostHandshake(MsgInventory, want)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := canonicalUncompressFrameData(wrapped); !ok {
		t.Fatal("expected canonical uncompressed frame to hit fast path")
	}
	code, got, err := UnwrapPostHandshake(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	clear(wrapped)
	if code != MsgInventory || !bytes.Equal(got, want) {
		t.Fatalf("canonical uncompress aliased frame bytes: code=%#x equal=%v", code, bytes.Equal(got, want))
	}

	// 2. Empty payload (1-byte inner [code]) hits canonicalUncompressFrameData cleanly.
	emptyWrapped, err := WrapPostHandshake(MsgLibp2pKeepAlivePing, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := canonicalUncompressFrameData(emptyWrapped); !ok {
		t.Fatal("expected 1-byte uncompressed frame to hit fast path")
	}
	code, got, err = UnwrapPostHandshake(emptyWrapped)
	if err != nil || code != MsgLibp2pKeepAlivePing || len(got) != 0 {
		t.Fatalf("empty payload unwrap = code %#x len %d err %v", code, len(got), err)
	}

	// 3. Explicit type=0 (0x08 0x00 0x12 ...) falls back to proto.Unmarshal and decodes.
	explicitZero := protowire.AppendTag(nil, 1, protowire.VarintType)
	explicitZero = protowire.AppendVarint(explicitZero, 0)
	explicitZero = protowire.AppendTag(explicitZero, 2, protowire.BytesType)
	explicitZero = protowire.AppendBytes(explicitZero, append([]byte{MsgPbftMsg}, want...))
	if _, ok := canonicalUncompressFrameData(explicitZero); ok {
		t.Fatal("explicit type=0 should use fallback, not canonical uncompress fast path")
	}
	code, got, err = UnwrapPostHandshake(explicitZero)
	if err != nil || code != MsgPbftMsg || !bytes.Equal(got, want) {
		t.Fatalf("explicit type=0 fallback failed: code=%#x err=%v", code, err)
	}

	// 4. Unknown trailing field falls back to proto.Unmarshal.
	wrappedFresh, _ := WrapPostHandshake(MsgInventory, want)
	extended := protowire.AppendTag(append([]byte(nil), wrappedFresh...), 99, protowire.VarintType)
	extended = protowire.AppendVarint(extended, 1)
	if _, ok := canonicalUncompressFrameData(extended); ok {
		t.Fatal("extended uncompressed frame must not hit canonical fast path")
	}
	code, got, err = UnwrapPostHandshake(extended)
	if err != nil || code != MsgInventory || !bytes.Equal(got, want) {
		t.Fatalf("extended fallback failed: code=%#x err=%v", code, err)
	}

	// 5. Reordered fields (data first, then type=snappy) MUST NOT be misclassified as uncompress.
	compWant := bytes.Repeat([]byte{0xcd}, 4096)
	compWrapped, err := WrapPostHandshake(MsgBlock, compWant)
	if err != nil {
		t.Fatal(err)
	}
	compData, ok := canonicalSnappyFrameData(compWrapped)
	if !ok {
		t.Fatal("expected snappy frame")
	}
	reordered := protowire.AppendTag(nil, 2, protowire.BytesType)
	reordered = protowire.AppendBytes(reordered, compData)
	reordered = protowire.AppendTag(reordered, 1, protowire.VarintType)
	reordered = protowire.AppendVarint(reordered, 1)
	if _, ok := canonicalUncompressFrameData(reordered); ok {
		t.Fatal("reordered snappy frame must NOT match canonicalUncompressFrameData")
	}
	code, got, err = UnwrapPostHandshake(reordered)
	if err != nil || code != MsgBlock || !bytes.Equal(got, compWant) {
		t.Fatalf("reordered snappy fallback failed: code=%#x len=%d err=%v", code, len(got), err)
	}

	// 6. Canonical empty data (0x12 0x00) returns empty inner payload error.
	if _, _, err := UnwrapPostHandshake([]byte{0x12, 0x00}); err == nil {
		t.Fatal("expected error for empty data in canonical uncompress frame")
	}
}

func BenchmarkWrapPostHandshake(b *testing.B) {
	cases := []struct {
		name    string
		code    byte
		payload []byte
	}{
		{"empty_1B", MsgLibp2pKeepAlivePing, nil},
		{"tiny_4B", MsgPing, []byte{1, 2, 3, 4}},
		{"incomp_64B", MsgInventory, makePseudoRandomPayload(64)},
		{"comp_128KiB", MsgBlock, bytes.Repeat([]byte{0xab}, 128<<10)},
		{"comp_512KiB", MsgBlock, bytes.Repeat([]byte{0xab}, 512<<10)},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(1 + len(tc.payload)))
			b.ResetTimer()
			for b.Loop() {
				out, err := WrapPostHandshake(tc.code, tc.payload)
				if err != nil {
					b.Fatal(err)
				}
				unwrapPayloadBenchmarkSink = out
			}
		})
	}
}

func BenchmarkUnwrapPostHandshakeUncompress(b *testing.B) {
	for _, size := range []int{0, 64, 1024} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			payload := makePseudoRandomPayload(size)
			wrapped, err := WrapPostHandshake(MsgInventory, payload)
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.SetBytes(int64(size))
			b.ResetTimer()
			for b.Loop() {
				_, got, err := UnwrapPostHandshake(wrapped)
				if err != nil {
					b.Fatal(err)
				}
				unwrapPayloadBenchmarkSink = got
			}
		})
	}
}

func BenchmarkPreparedMsgFanout30Peers(b *testing.B) {
	for _, size := range []int{64, 128 << 10, 512 << 10} {
		payload := bytes.Repeat([]byte{0x5a}, size)
		b.Run(fmt.Sprintf("Prepared/%d", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size) * 30)
			b.ResetTimer()
			for b.Loop() {
				pm := NewPreparedMsg(MsgBlock, payload)
				for range 30 {
					wire, err := pm.compressedWire()
					if err != nil {
						b.Fatal(err)
					}
					unwrapPayloadBenchmarkSink = wire
				}
			}
		})
		b.Run(fmt.Sprintf("PerPeerWrap/%d", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size) * 30)
			b.ResetTimer()
			for b.Loop() {
				for range 30 {
					body, err := WrapPostHandshake(MsgBlock, payload)
					if err != nil {
						b.Fatal(err)
					}
					unwrapPayloadBenchmarkSink = body
				}
			}
		})
	}
}

// BenchmarkMixedSizePoolUpgrade verifies that warming sync.Pool with small frames
// under GOMAXPROCS=1 never poisons subsequent large WrapPostHandshake or
// WriteFrameBody allocations.
func BenchmarkMixedSizePoolUpgrade(b *testing.B) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)

	smallPayload := makePseudoRandomPayload(64)
	largePayload := bytes.Repeat([]byte{0xab}, 512<<10)
	medWritePayload := make([]byte, 32<<10)

	b.Run("WrapPostHandshake_SmallWarmupThen512KiB", func(b *testing.B) {
		for range 8 {
			_, _ = WrapPostHandshake(MsgInventory, smallPayload)
		}
		// One large call upgrades the large pool slot; steady state must stay 1 alloc/op.
		_, _ = WrapPostHandshake(MsgBlock, largePayload)
		b.ReportAllocs()
		b.SetBytes(int64(len(largePayload)))
		b.ResetTimer()
		for b.Loop() {
			out, err := WrapPostHandshake(MsgBlock, largePayload)
			if err != nil {
				b.Fatal(err)
			}
			unwrapPayloadBenchmarkSink = out
		}
	})

	b.Run("WriteFrameBody_SmallWarmupThen32KiB", func(b *testing.B) {
		for range 8 {
			_ = WriteFrameBody(io.Discard, smallPayload)
		}
		_ = WriteFrameBody(io.Discard, medWritePayload)
		b.ReportAllocs()
		b.SetBytes(int64(len(medWritePayload)))
		b.ResetTimer()
		for b.Loop() {
			if err := WriteFrameBody(io.Discard, medWritePayload); err != nil {
				b.Fatal(err)
			}
		}
	})
}
