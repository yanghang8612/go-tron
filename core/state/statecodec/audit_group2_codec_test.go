package statecodec

import (
	"bytes"
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
)

// STATE-19: UnmarshalDelegationPage must reject non-canonical/overlong uvarints
// (both count and entry size), allocate zero bytes on malformed inputs, and
// round-trip valid pages identically.
func TestUnmarshalDelegationPageCanonicalValidationAndZeroAllocMalformed(t *testing.T) {
	validList := [][]byte{
		bytes.Repeat([]byte{0x41}, 21),
		bytes.Repeat([]byte{0x42}, 21),
		{},
	}
	encoded, err := MarshalDelegationPage(validList)
	if err != nil {
		t.Fatalf("MarshalDelegationPage: %v", err)
	}
	got, err := UnmarshalDelegationPage(encoded)
	if err != nil {
		t.Fatalf("UnmarshalDelegationPage valid: %v", err)
	}
	if len(got) != len(validList) {
		t.Fatalf("len=%d want %d", len(got), len(validList))
	}
	for i := range validList {
		if !bytes.Equal(got[i], validList[i]) {
			t.Fatalf("entry %d=%x want %x", i, got[i], validList[i])
		}
	}

	// Non-canonical overlong uvarint for count (0x81 0x00 encodes 1 in 2 bytes instead of 1).
	overlongCount := append([]byte("DPP1"), 0x81, 0x00, 0x01, 0xaa)
	if _, err := UnmarshalDelegationPage(overlongCount); err == nil {
		t.Fatal("accepted non-canonical overlong count uvarint")
	}
	// Non-canonical overlong uvarint for entry length (0x81 0x00 encodes 1 in 2 bytes).
	overlongEntryLen := append([]byte("DPP1"), 0x01, 0x81, 0x00, 0xaa)
	if _, err := UnmarshalDelegationPage(overlongEntryLen); err == nil {
		t.Fatal("accepted non-canonical overlong entry length uvarint")
	}
	// Truncated entry & trailing bytes.
	truncated := append([]byte("DPP1"), 0x01, 0x05, 0xaa, 0xbb)
	if _, err := UnmarshalDelegationPage(truncated); err == nil {
		t.Fatal("accepted truncated delegation page")
	}
	trailing := append(bytes.Clone(encoded), 0xff)
	if _, err := UnmarshalDelegationPage(trailing); err == nil {
		t.Fatal("accepted trailing bytes")
	}

	// Large malformed input must not clone the 64 KiB buffer before rejecting.
	hugeMalformed := make([]byte, 64<<10)
	copy(hugeMalformed, "DPP1")
	hugeMalformed[4] = 0x01 // count=1
	hugeMalformed[5] = 0x02 // size=2
	// Remaining ~64 KiB are trailing bytes -> must fail without cloning 64 KiB.
	benchRes := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, err := UnmarshalDelegationPage(hugeMalformed)
			if err == nil {
				b.Fatal("expected error")
			}
		}
	})
	if gotBytes := benchRes.AllocedBytesPerOp(); gotBytes >= 1024 {
		t.Fatalf("malformed UnmarshalDelegationPage allocated %d B/op (64 KiB clone regression!), want < 1024 B/op", gotBytes)
	}
}

// STATE-23: Differential test comparing HasNonEmptyAccountVotes against ReadAccountVotes
// across empty, non-empty, native, legacy protobuf, and corrupt inputs, plus 0 allocs/op check.
func TestHasNonEmptyAccountVotesDifferential(t *testing.T) {
	emptyAcc := &corepb.Account{}
	nonEmptyVotes := &corepb.Account{
		Address: bytes.Repeat([]byte{0x41}, 21),
		Votes: []*corepb.Vote{
			{VoteAddress: bytes.Repeat([]byte{0x11}, 21), VoteCount: 100},
			{VoteAddress: bytes.Repeat([]byte{0x22}, 21), VoteCount: 250},
		},
	}
	nonEmptyNoVotes := &corepb.Account{
		Balance: 42,
	}

	nativeEmpty, err := Marshal(emptyAcc)
	if err != nil {
		t.Fatal(err)
	}
	nativeVotes, err := Marshal(nonEmptyVotes)
	if err != nil {
		t.Fatal(err)
	}
	nativeNoVotes, err := Marshal(nonEmptyNoVotes)
	if err != nil {
		t.Fatal(err)
	}
	protoVotes, err := proto.Marshal(nonEmptyVotes)
	if err != nil {
		t.Fatal(err)
	}
	protoEmpty, err := proto.Marshal(emptyAcc)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		raw  []byte
	}{
		{"native_empty", nativeEmpty},
		{"native_votes", nativeVotes},
		{"native_no_votes", nativeNoVotes},
		{"proto_votes", protoVotes},
		{"proto_empty", protoEmpty},
		{"nil_empty", nil},
		{"corrupt_native_truncated", nativeVotes[:len(nativeVotes)-2]},
		{"corrupt_native_garbage", append(bytes.Clone(magic[:]), 0xff, 0xff, 0xff)},
		{"corrupt_proto", []byte{0xff, 0xff, 0xff, 0xff}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, wantNonEmpty, wantErr := ReadAccountVotes(tc.raw)
			gotNonEmpty, gotErr := HasNonEmptyAccountVotes(tc.raw)
			if (gotErr != nil) != (wantErr != nil) {
				t.Fatalf("err mismatch: got=%v want=%v", gotErr, wantErr)
			}
			if gotNonEmpty != wantNonEmpty {
				t.Fatalf("nonEmpty mismatch: got=%v want=%v", gotNonEmpty, wantNonEmpty)
			}
		})
	}

	// Native inputs must perform 0 allocs/op.
	if allocs := testing.AllocsPerRun(100, func() {
		ok, err := HasNonEmptyAccountVotes(nativeVotes)
		if err != nil || !ok {
			t.Fatalf("HasNonEmptyAccountVotes=(%v, %v)", ok, err)
		}
	}); allocs != 0 {
		t.Fatalf("HasNonEmptyAccountVotes(nativeVotes) allocated %.1f times, want 0", allocs)
	}
}

func BenchmarkHasNonEmptyAccountVotesNative(b *testing.B) {
	acc := &corepb.Account{
		Address: bytes.Repeat([]byte{0x41}, 21),
		Votes:   make([]*corepb.Vote, 10),
	}
	for i := range acc.Votes {
		acc.Votes[i] = &corepb.Vote{
			VoteAddress: bytes.Repeat([]byte{byte(i + 1)}, 21),
			VoteCount:   int64((i + 1) * 1000),
		}
	}
	raw, err := Marshal(acc)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ok, err := HasNonEmptyAccountVotes(raw)
		if err != nil || !ok {
			b.Fatalf("HasNonEmptyAccountVotes=(%v, %v)", ok, err)
		}
	}
}
