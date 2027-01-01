package snapshots

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"

	"github.com/tronprotocol/go-tron/core/rawdb"
)

func TestCallTraceAppendEncodedPostingRun(t *testing.T) {
	full := make([]callTracePosting, callTraceBigChunkRows)
	for i := range full {
		full[i] = callTracePosting{uint64(i * 128), rawdb.CallTraceRole(i%3 + 1)}
	}
	for _, tc := range []struct {
		name    string
		run     []callTracePosting
		wantErr string
	}{
		{"empty", nil, "snapshots: empty call-trace posting run"},
		{"zero", []callTracePosting{{0, 1}}, ""},
		{"small", []callTracePosting{{1, 1}, {128, 2}, {256, 4}, {16640, 8}}, ""},
		{"full", full, ""},
		{"largeFirst", []callTracePosting{{math.MaxUint64 - 1, 1}, {math.MaxUint64, 2}}, ""},
		{"largeDelta", []callTracePosting{{0, 1}, {math.MaxUint64, 2}}, ""},
		{"equal", []callTracePosting{{1, 1}, {1, 2}}, "snapshots: call-trace postings not strictly ascending"},
		{"decreasing", []callTracePosting{{1, 1}, {5, 2}, {4, 4}}, "snapshots: call-trace postings not strictly ascending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Independent wire reference: all deltas followed by all roles.
			var want []byte
			var agg rawdb.CallTraceRole
			var prev uint64
			for _, p := range tc.run {
				want = binary.AppendUvarint(want, p.relTxNum-prev)
				prev = p.relTxNum
				agg |= p.role
			}
			for _, p := range tc.run {
				want = append(want, byte(p.role))
			}
			buf := make([]byte, 1+len(want))
			buf[0] = 0xff
			got, role, err := appendEncodedPostingRun(buf[:1], tc.run)
			fresh, freshRole, freshErr := encodePostingRun(tc.run)
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr || freshErr == nil || freshErr.Error() != tc.wantErr ||
					got != nil || fresh != nil || role != 0 || freshRole != 0 || !bytes.Equal(buf[1:], make([]byte, len(want))) {
					t.Fatalf("invalid run changed destination or returned unexpected errors %v / %v", err, freshErr)
				}
				return
			}
			if err != nil || freshErr != nil || role != agg || freshRole != agg || !bytes.Equal(fresh, want) ||
				len(got) != len(buf) || &got[0] != &buf[0] || got[0] != 0xff || !bytes.Equal(got[1:], want) {
				t.Fatalf("encoding mismatch, roles %x / %x want %x, errors %v / %v", role, freshRole, agg, err, freshErr)
			}
		})
	}
}

func TestCallTraceCompressPayloadInto(t *testing.T) {
	// Distinct bytes force raw fallback and grow the initially empty scratch.
	random := make([]byte, 256)
	for i := range random {
		random[i] = byte(i)
	}
	original := bytes.Clone(random)
	var scratch []byte
	for _, raw := range [][]byte{random, nil, bytes.Repeat([]byte("trace"), 2048), random} {
		stored, next, n, err := compressCallTracePayloadInto(scratch, raw)
		if err != nil {
			t.Fatal(err)
		}
		want, wantLen, err := compressCallTracePayload(raw)
		if err != nil || n != wantLen || !bytes.Equal(stored, want) {
			t.Fatalf("stored bytes differ for %d raw bytes, lengths %x / %x, err %v", len(raw), n, wantLen, err)
		}
		if len(next) != 0 || cap(next) < cap(scratch) {
			t.Fatal("lost compression scratch")
		}
		switch len(raw) {
		case 0:
			if stored != nil || n != callTraceStoredRawBit {
				t.Fatal("empty payload did not use the empty raw representation")
			}
		case len(random):
			if n != uint32(len(raw))|callTraceStoredRawBit || &stored[0] != &raw[0] || cap(next) < len(raw) {
				t.Fatal("raw fallback lost input identity or grown scratch")
			}
		default:
			if n != uint32(len(stored)) || len(stored) >= len(raw) {
				t.Fatal("expected compressed frame")
			}
		}
		decoded, err := decompressCallTracePayload(stored, n, len(raw), crc32.Checksum(raw, castagnoliTable))
		if err != nil || !bytes.Equal(decoded, raw) {
			t.Fatalf("payload roundtrip failed: %v", err)
		}
		scratch = next
		clear(scratch[:cap(scratch)])
		if !bytes.Equal(random, original) {
			t.Fatal("scratch aliased the raw input")
		}
	}
}

func BenchmarkAppendEncodedPostingRun(b *testing.B) {
	run := make([]callTracePosting, callTraceBigChunkRows)
	for i := range run {
		run[i] = callTracePosting{uint64(i), rawdb.CallTraceRoleFrom}
	}
	b.Run("owned", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := encodePostingRun(run); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("reuse", func(b *testing.B) {
		buf, _, err := encodePostingRun(run)
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			buf, _, err = appendEncodedPostingRun(buf[:0], run)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}
