package statecodec

import (
	"bytes"
	"encoding/binary"
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestVotesSchema(t *testing.T) {
	votesFields := new(corepb.Votes).ProtoReflect().Descriptor().Fields()
	if votesFields.Len() != 3 {
		t.Fatalf("corepb.Votes has %d fields, update votes.go fast codec", votesFields.Len())
	}
	wantVotes := []struct {
		num  protoreflect.FieldNumber
		kind protoreflect.Kind
		list bool
	}{
		{1, protoreflect.BytesKind, false},
		{2, protoreflect.MessageKind, true},
		{3, protoreflect.MessageKind, true},
	}
	for _, w := range wantVotes {
		fd := votesFields.ByNumber(w.num)
		if fd == nil || fd.Kind() != w.kind || fd.IsList() != w.list || fd.IsMap() {
			t.Fatalf("corepb.Votes field %d changed: %v", w.num, fd)
		}
	}

	voteFields := new(corepb.Vote).ProtoReflect().Descriptor().Fields()
	if voteFields.Len() != 2 {
		t.Fatalf("corepb.Vote has %d fields, update votes.go fast codec", voteFields.Len())
	}
	wantVote := []struct {
		num  protoreflect.FieldNumber
		kind protoreflect.Kind
	}{
		{1, protoreflect.BytesKind},
		{2, protoreflect.Int64Kind},
	}
	for _, w := range wantVote {
		fd := voteFields.ByNumber(w.num)
		if fd == nil || fd.Kind() != w.kind || fd.IsList() || fd.IsMap() {
			t.Fatalf("corepb.Vote field %d changed: %v", w.num, fd)
		}
	}
}

func votesWithUnknown() *corepb.Votes {
	v := &corepb.Votes{
		Address: []byte{0x41, 0x01, 0x02},
		OldVotes: []*corepb.Vote{
			{VoteAddress: []byte{0x41, 0xaa}, VoteCount: 10},
		},
		NewVotes: []*corepb.Vote{
			{VoteAddress: []byte{0x41, 0xbb}, VoteCount: -7},
		},
	}
	var unk []byte
	unk = protowire.AppendTag(unk, 99, protowire.VarintType)
	unk = protowire.AppendVarint(unk, 42)
	v.ProtoReflect().SetUnknown(unk)
	var voteUnk []byte
	voteUnk = protowire.AppendTag(voteUnk, 77, protowire.BytesType)
	voteUnk = protowire.AppendBytes(voteUnk, []byte("extra"))
	v.NewVotes[0].ProtoReflect().SetUnknown(voteUnk)
	return v
}

func TestVotesMarshalUnmarshalMatchesGeneric(t *testing.T) {
	if _, err := MarshalVotes(nil); err == nil {
		t.Fatal("MarshalVotes(nil) succeeded, want error")
	}
	if err := UnmarshalVotesInto(nil, nil); err == nil {
		t.Fatal("UnmarshalVotesInto(nil, nil) succeeded, want error")
	}

	cases := []*corepb.Votes{
		{},
		{Address: []byte{0x41, 0x11}},
		{OldVotes: []*corepb.Vote{{VoteAddress: []byte{0x41, 0x01}, VoteCount: 1}}},
		{NewVotes: []*corepb.Vote{{VoteAddress: []byte{0x41, 0x02}, VoteCount: 999999999999}}},
		{
			Address: bytes.Repeat([]byte{0x41}, 21),
			OldVotes: []*corepb.Vote{
				{},
				{VoteAddress: bytes.Repeat([]byte{0x01}, 21)},
				{VoteCount: 123},
				{VoteAddress: bytes.Repeat([]byte{0x02}, 21), VoteCount: -1},
			},
			NewVotes: []*corepb.Vote{
				{VoteAddress: bytes.Repeat([]byte{0x03}, 21), VoteCount: 55},
				nil,
				{VoteAddress: bytes.Repeat([]byte{0x04}, 21), VoteCount: 1<<62 - 1},
			},
		},
		votesWithUnknown(),
	}
	for i, tc := range cases {
		gotRaw, err := MarshalVotes(tc)
		if err != nil {
			t.Fatalf("case %d MarshalVotes: %v", i, err)
		}
		wantRaw, err := marshalGeneric(tc)
		if err != nil {
			t.Fatalf("case %d marshalGeneric: %v", i, err)
		}
		if !bytes.Equal(gotRaw, wantRaw) {
			t.Fatalf("case %d wire mismatch:\ngot  %x\nwant %x", i, gotRaw, wantRaw)
		}

		gotMsg, err := UnmarshalVotes(gotRaw)
		if err != nil {
			t.Fatalf("case %d UnmarshalVotes: %v", i, err)
		}
		var wantMsg corepb.Votes
		if err := unmarshalGeneric(wantRaw, &wantMsg); err != nil {
			t.Fatalf("case %d unmarshalGeneric: %v", i, err)
		}
		if !proto.Equal(gotMsg, &wantMsg) {
			t.Fatalf("case %d decoded mismatch:\ngot  %+v\nwant %+v", i, gotMsg, &wantMsg)
		}

		// Verify mutating the input buffer after UnmarshalVotes does not alias
		// the decoded message's byte slices.
		corrupted := bytes.Clone(gotRaw)
		gotOwned, err := UnmarshalVotes(corrupted)
		if err != nil {
			t.Fatalf("case %d UnmarshalVotes(clone): %v", i, err)
		}
		for j := range corrupted {
			corrupted[j] ^= 0xff
		}
		if !proto.Equal(gotOwned, &wantMsg) {
			t.Fatalf("case %d decoded output aliased input buffer", i)
		}
		// Verify appending to OldVotes does not overwrite NewVotes.
		if len(gotMsg.OldVotes) > 0 && len(gotMsg.NewVotes) > 0 {
			savedNew0 := proto.Clone(gotMsg.NewVotes[0]).(*corepb.Vote)
			gotMsg.OldVotes = append(gotMsg.OldVotes, &corepb.Vote{VoteCount: 999})
			if !proto.Equal(gotMsg.NewVotes[0], savedNew0) {
				t.Fatalf("case %d OldVotes append aliased NewVotes", i)
			}
		}
	}
}

func TestVotesUnmarshalRejectsMalformedLikeGeneric(t *testing.T) {
	valid, err := MarshalVotes(&corepb.Votes{
		Address:  []byte{0x41, 0x01},
		OldVotes: []*corepb.Vote{{VoteAddress: []byte{0x41, 0x02}, VoteCount: 5}},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Construct non-canonical explicit zero VoteCount inside a Vote element.
	var zeroCountVote []byte
	zeroCountVote = append(zeroCountVote, 1) // 1 field
	zeroCountVote = append(zeroCountVote, 2, byte(protoreflect.Int64Kind), 8)
	zeroCountVote = binary.BigEndian.AppendUint64(zeroCountVote, 0)
	zeroCountVote = append(zeroCountVote, 0) // 0 unknown
	var zeroCountVotes []byte
	zeroCountVotes = append(zeroCountVotes, magic[:]...)
	zeroCountVotes = append(zeroCountVotes, 1) // 1 field
	zeroCountVotes = append(zeroCountVotes, 2, shapeList|byte(protoreflect.MessageKind))
	var listBody []byte
	listBody = append(listBody, 1) // 1 elem
	listBody = binary.AppendUvarint(listBody, uint64(len(zeroCountVote)))
	listBody = append(listBody, zeroCountVote...)
	zeroCountVotes = binary.AppendUvarint(zeroCountVotes, uint64(len(listBody)))
	zeroCountVotes = append(zeroCountVotes, listBody...)
	zeroCountVotes = append(zeroCountVotes, 0)

	// Non-canonical empty bytes Address (field 1 len 0).
	emptyAddr := append(append([]byte{}, magic[:]...), 1, 1, byte(protoreflect.BytesKind), 0, 0)
	// Non-canonical empty list (field 2 count 0).
	emptyList := append(append([]byte{}, magic[:]...), 1, 2, shapeList|byte(protoreflect.MessageKind), 1, 0, 0)
	// Malformed present-but-zero-length list fields (payload length 0).
	zeroLenOldVotes := append(append([]byte{}, magic[:]...), 1, 2, shapeList|byte(protoreflect.MessageKind), 0, 0)
	zeroLenNewVotes := append(append([]byte{}, magic[:]...), 1, 3, shapeList|byte(protoreflect.MessageKind), 0, 0)
	// Out-of-order fields (field 3 then field 1).
	outOfOrder := append(append([]byte{}, magic[:]...), 2, 3, shapeList|byte(protoreflect.MessageKind), 1, 0, 1, byte(protoreflect.BytesKind), 1, 0x41, 0)
	// Trailing byte after unknown trailer.
	trailing := append(bytes.Clone(valid), 0x00)
	// Non-canonical uvarint (0x80, 0x00 for 0).
	nonCanonVarint := append(append([]byte{}, magic[:]...), 0x80, 0x00, 0x00)

	badInputs := [][]byte{
		nil,
		{},
		[]byte("not-native"),
		valid[:len(valid)-1],
		zeroCountVotes,
		emptyAddr,
		emptyList,
		zeroLenOldVotes,
		zeroLenNewVotes,
		outOfOrder,
		trailing,
		nonCanonVarint,
	}
	for i, bad := range badInputs {
		var want corepb.Votes
		wantErr := unmarshalGeneric(bad, &want)
		_, gotErr := UnmarshalVotes(bad)
		if wantErr == nil {
			t.Fatalf("case %d: generic decoder unexpectedly accepted malformed input %x", i, bad)
		}
		if gotErr == nil {
			t.Fatalf("case %d: UnmarshalVotes accepted malformed input %x (generic err: %v)", i, bad, wantErr)
		}
		if gotErr.Error() != wantErr.Error() {
			t.Fatalf("case %d: error mismatch: got %q, want %q", i, gotErr.Error(), wantErr.Error())
		}
	}
}

func votesBenchFixture(n int) *corepb.Votes {
	v := &corepb.Votes{
		Address:  bytes.Repeat([]byte{0x41}, 21),
		OldVotes: make([]*corepb.Vote, n),
		NewVotes: make([]*corepb.Vote, n),
	}
	for i := 0; i < n; i++ {
		addr := make([]byte, 21)
		addr[0] = 0x41
		addr[20] = byte(i + 1)
		v.OldVotes[i] = &corepb.Vote{VoteAddress: addr, VoteCount: int64(1000 + i)}
		addr2 := make([]byte, 21)
		addr2[0] = 0x41
		addr2[20] = byte(i + 31)
		v.NewVotes[i] = &corepb.Vote{VoteAddress: addr2, VoteCount: int64(2000 + i)}
	}
	return v
}

func TestVotesMarshalUnmarshalAllocs(t *testing.T) {
	msg := votesBenchFixture(10)
	raw, err := MarshalVotes(msg)
	if err != nil {
		t.Fatal(err)
	}
	marshalAllocs := testing.AllocsPerRun(100, func() {
		out, err := MarshalVotes(msg)
		if err != nil || len(out) == 0 {
			t.Fatal(err)
		}
	})
	if marshalAllocs != 1 {
		t.Fatalf("MarshalVotes allocated %.1f times, want 1", marshalAllocs)
	}
	var dst corepb.Votes
	unmarshalAllocs := testing.AllocsPerRun(100, func() {
		if err := UnmarshalVotesInto(raw, &dst); err != nil {
			t.Fatal(err)
		}
	})
	if unmarshalAllocs > 4 {
		t.Fatalf("UnmarshalVotesInto allocated %.1f times for 20 votes, want <= 4", unmarshalAllocs)
	}
}

func BenchmarkMarshalVotes(b *testing.B) {
	msg := votesBenchFixture(10)
	b.Run("Fast", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := MarshalVotes(msg); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Generic", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := marshalGeneric(msg); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkUnmarshalVotes(b *testing.B) {
	msg := votesBenchFixture(10)
	raw, err := MarshalVotes(msg)
	if err != nil {
		b.Fatal(err)
	}
	b.Run("Fast", func(b *testing.B) {
		b.ReportAllocs()
		var out corepb.Votes
		for i := 0; i < b.N; i++ {
			if err := UnmarshalVotesInto(raw, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Generic", func(b *testing.B) {
		b.ReportAllocs()
		var out corepb.Votes
		for i := 0; i < b.N; i++ {
			if err := unmarshalGeneric(raw, &out); err != nil {
				b.Fatal(err)
			}
		}
	})
}
