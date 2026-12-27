package statecodec

import (
	"encoding/binary"
	"errors"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// MarshalVotes encodes a pending-vote ledger record in exactly the same native
// format as Marshal. Its concrete schema avoids protoreflect reflection and
// intermediate per-field buffers, completing in a single output allocation.
func MarshalVotes(msg *corepb.Votes) ([]byte, error) {
	if msg == nil {
		return nil, errors.New("statecodec: nil message")
	}
	unknown := msg.ProtoReflect().GetUnknown()
	fieldCount := byte(0)
	size := len(magic) + 1 + delegationUvarintSize(len(unknown)) + len(unknown)
	if len(msg.Address) != 0 {
		fieldCount++
		size += 2 + delegationUvarintSize(len(msg.Address)) + len(msg.Address)
	}
	oldSize, newSize := 0, 0
	if len(msg.OldVotes) != 0 {
		fieldCount++
		oldSize = voteListSize(msg.OldVotes)
		size += 2 + delegationUvarintSize(oldSize) + oldSize
	}
	if len(msg.NewVotes) != 0 {
		fieldCount++
		newSize = voteListSize(msg.NewVotes)
		size += 2 + delegationUvarintSize(newSize) + newSize
	}
	out := make([]byte, 0, size)
	out = append(out, magic[:]...)
	out = append(out, fieldCount)
	if len(msg.Address) != 0 {
		out = append(out, 1, byte(protoreflect.BytesKind))
		out = binary.AppendUvarint(out, uint64(len(msg.Address)))
		out = append(out, msg.Address...)
	}
	if len(msg.OldVotes) != 0 {
		out = appendVoteList(out, 2, oldSize, msg.OldVotes)
	}
	if len(msg.NewVotes) != 0 {
		out = appendVoteList(out, 3, newSize, msg.NewVotes)
	}
	out = binary.AppendUvarint(out, uint64(len(unknown)))
	out = append(out, unknown...)
	return out, nil
}

func voteBodySize(v *corepb.Vote) int {
	if v == nil {
		return 2 // fieldCount=0, unknownLen=0
	}
	unknown := v.ProtoReflect().GetUnknown()
	size := 1 + delegationUvarintSize(len(unknown)) + len(unknown)
	if len(v.VoteAddress) != 0 {
		size += 2 + delegationUvarintSize(len(v.VoteAddress)) + len(v.VoteAddress)
	}
	if v.VoteCount != 0 {
		size += 3 + 8
	}
	return size
}

func voteListSize(list []*corepb.Vote) int {
	size := delegationUvarintSize(len(list))
	for _, v := range list {
		elemSize := voteBodySize(v)
		size += delegationUvarintSize(elemSize) + elemSize
	}
	return size
}

func appendVoteBody(dst []byte, v *corepb.Vote) []byte {
	if v == nil {
		return append(dst, 0, 0)
	}
	unknown := v.ProtoReflect().GetUnknown()
	fieldCount := byte(0)
	if len(v.VoteAddress) != 0 {
		fieldCount++
	}
	if v.VoteCount != 0 {
		fieldCount++
	}
	dst = append(dst, fieldCount)
	if len(v.VoteAddress) != 0 {
		dst = append(dst, 1, byte(protoreflect.BytesKind))
		dst = binary.AppendUvarint(dst, uint64(len(v.VoteAddress)))
		dst = append(dst, v.VoteAddress...)
	}
	if v.VoteCount != 0 {
		dst = append(dst, 2, byte(protoreflect.Int64Kind), 8)
		dst = binary.BigEndian.AppendUint64(dst, uint64(v.VoteCount))
	}
	dst = binary.AppendUvarint(dst, uint64(len(unknown)))
	return append(dst, unknown...)
}

func appendVoteList(dst []byte, number byte, size int, list []*corepb.Vote) []byte {
	dst = append(dst, number, shapeList|byte(protoreflect.MessageKind))
	dst = binary.AppendUvarint(dst, uint64(size))
	dst = binary.AppendUvarint(dst, uint64(len(list)))
	for _, v := range list {
		elemSize := voteBodySize(v)
		dst = binary.AppendUvarint(dst, uint64(elemSize))
		dst = appendVoteBody(dst, v)
	}
	return dst
}

// UnmarshalVotes decodes a native Votes record with the same validation and
// ownership guarantees as Unmarshal, backing all vote structs, slice headers,
// and byte payloads in contiguous arenas with capped slice capacities. Invalid
// rows fall back to the generic decoder to preserve exact error diagnostics.
func UnmarshalVotes(data []byte) (*corepb.Votes, error) {
	out := new(corepb.Votes)
	if err := UnmarshalVotesInto(data, out); err != nil {
		return nil, err
	}
	return out, nil
}

// UnmarshalVotesInto decodes a native Votes record into out.
func UnmarshalVotesInto(data []byte, out *corepb.Votes) error {
	if out == nil {
		return errors.New("statecodec: nil message")
	}
	if fields, unknown, ok := parseVotesFields(data); ok {
		oldCount, oldBytes, oldOK := validateVoteList(fields[1])
		newCount, newBytes, newOK := validateVoteList(fields[2])
		if oldOK && newOK {
			proto.Reset(out)
			totalVotes := oldCount + newCount
			totalBytes := len(fields[0]) + oldBytes + newBytes + len(unknown)
			var arena []byte
			if totalBytes > 0 {
				arena = make([]byte, totalBytes)
			}
			var (
				voteVals []corepb.Vote
				votePtrs []*corepb.Vote
			)
			if totalVotes > 0 {
				voteVals = make([]corepb.Vote, totalVotes)
				votePtrs = make([]*corepb.Vote, totalVotes)
			}
			if len(fields[0]) != 0 {
				out.Address, arena = delegationCopyBytes(arena, fields[0])
			}
			if oldCount != 0 {
				out.OldVotes = votePtrs[:oldCount:oldCount]
				arena = decodeVoteList(fields[1], voteVals[:oldCount], out.OldVotes, arena)
			}
			if newCount != 0 {
				out.NewVotes = votePtrs[oldCount:totalVotes:totalVotes]
				arena = decodeVoteList(fields[2], voteVals[oldCount:totalVotes], out.NewVotes, arena)
			}
			if len(unknown) != 0 {
				ownedUnknown, _ := delegationCopyBytes(arena, unknown)
				out.ProtoReflect().SetUnknown(ownedUnknown)
			}
			return nil
		}
	}
	return unmarshalGeneric(data, out)
}

func parseVotesFields(data []byte) (fields [3][]byte, unknown []byte, ok bool) {
	if !IsNative(data) {
		return fields, nil, false
	}
	count, rest, err := consumeUvarint(data[len(magic):])
	if err != nil || count > uint64(len(fields)) {
		return fields, nil, false
	}
	var prev uint64
	for i := uint64(0); i < count; i++ {
		number, tail, err := consumeUvarint(rest)
		if err != nil || number == 0 || number > uint64(len(fields)) || number <= prev {
			return fields, nil, false
		}
		prev = number
		if len(tail) == 0 {
			return fields, nil, false
		}
		typeCode := tail[0]
		payload, next, err := consumeBytes(tail[1:])
		if err != nil {
			return fields, nil, false
		}
		switch number {
		case 1:
			if typeCode != byte(protoreflect.BytesKind) || len(payload) == 0 {
				return fields, nil, false
			}
		case 2, 3:
			if typeCode != shapeList|byte(protoreflect.MessageKind) || len(payload) == 0 {
				return fields, nil, false
			}
		}
		fields[number-1] = payload
		rest = next
	}
	unknownLen, tail, err := consumeUvarint(rest)
	if err != nil || unknownLen != uint64(len(tail)) {
		return fields, nil, false
	}
	return fields, tail, true
}

func validateVoteList(data []byte) (count int, totalBytes int, ok bool) {
	if data == nil {
		return 0, 0, true
	}
	rawCount, rest, err := consumeUvarint(data)
	if err != nil || rawCount == 0 || rawCount > uint64(len(rest)) {
		return 0, 0, false
	}
	for i := uint64(0); i < rawCount; i++ {
		elem, next, err := consumeBytes(rest)
		if err != nil {
			return 0, 0, false
		}
		addr, _, unknown, elemOK := parseVoteBody(elem)
		if !elemOK {
			return 0, 0, false
		}
		totalBytes += len(addr) + len(unknown)
		rest = next
	}
	if len(rest) != 0 {
		return 0, 0, false
	}
	return int(rawCount), totalBytes, true
}

func parseVoteBody(data []byte) (voteAddr []byte, voteCount int64, unknown []byte, ok bool) {
	count, rest, err := consumeUvarint(data)
	if err != nil || count > 2 {
		return nil, 0, nil, false
	}
	var prev uint64
	for i := uint64(0); i < count; i++ {
		number, tail, err := consumeUvarint(rest)
		if err != nil || number == 0 || number > 2 || number <= prev {
			return nil, 0, nil, false
		}
		prev = number
		if len(tail) == 0 {
			return nil, 0, nil, false
		}
		typeCode := tail[0]
		payload, next, err := consumeBytes(tail[1:])
		if err != nil {
			return nil, 0, nil, false
		}
		switch number {
		case 1:
			if typeCode != byte(protoreflect.BytesKind) || len(payload) == 0 {
				return nil, 0, nil, false
			}
			voteAddr = payload
		case 2:
			if typeCode != byte(protoreflect.Int64Kind) || len(payload) != 8 {
				return nil, 0, nil, false
			}
			voteCount = int64(binary.BigEndian.Uint64(payload))
			if voteCount == 0 {
				return nil, 0, nil, false
			}
		}
		rest = next
	}
	unknownLen, tail, err := consumeUvarint(rest)
	if err != nil || unknownLen != uint64(len(tail)) {
		return nil, 0, nil, false
	}
	return voteAddr, voteCount, tail, true
}

func decodeVoteList(data []byte, vals []corepb.Vote, ptrs []*corepb.Vote, arena []byte) []byte {
	rawCount, rest, _ := consumeUvarint(data)
	for i := uint64(0); i < rawCount; i++ {
		elem, next, _ := consumeBytes(rest)
		voteAddr, voteCount, unknown, _ := parseVoteBody(elem)
		v := &vals[i]
		if len(voteAddr) != 0 {
			v.VoteAddress, arena = delegationCopyBytes(arena, voteAddr)
		}
		v.VoteCount = voteCount
		if len(unknown) != 0 {
			var ownedUnknown []byte
			ownedUnknown, arena = delegationCopyBytes(arena, unknown)
			v.ProtoReflect().SetUnknown(ownedUnknown)
		}
		ptrs[i] = v
		rest = next
	}
	return arena
}
