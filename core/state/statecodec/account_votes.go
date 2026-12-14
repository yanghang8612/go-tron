package statecodec

import (
	"bytes"
	"encoding/binary"
	"math"
	"unicode/utf8"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// AccountVote holds the decoded Vote fields extracted from a native Account
// row without allocating the full protobuf Account graph.
type AccountVote struct {
	VoteAddress []byte
	VoteCount   int64
}

type accountFieldSpec struct {
	typeCode byte
	message  map[uint64]accountFieldSpec
}

var accountFrozenSchema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.Int64Kind)},
	2: {typeCode: byte(protoreflect.Int64Kind)},
}

var accountVoteSchema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.BytesKind)},
	2: {typeCode: byte(protoreflect.Int64Kind)},
}

var accountKeySchema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.BytesKind)},
	2: {typeCode: byte(protoreflect.Int64Kind)},
}

var accountPermissionSchema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.EnumKind)},
	2: {typeCode: byte(protoreflect.Int32Kind)},
	3: {typeCode: byte(protoreflect.StringKind)},
	4: {typeCode: byte(protoreflect.Int64Kind)},
	5: {typeCode: byte(protoreflect.Int32Kind)},
	6: {typeCode: byte(protoreflect.BytesKind)},
	7: {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountKeySchema},
}

var accountResourceSchema = map[uint64]accountFieldSpec{
	1:  {typeCode: byte(protoreflect.Int64Kind)},
	2:  {typeCode: byte(protoreflect.MessageKind), message: accountFrozenSchema},
	3:  {typeCode: byte(protoreflect.Int64Kind)},
	4:  {typeCode: byte(protoreflect.Int64Kind)},
	5:  {typeCode: byte(protoreflect.Int64Kind)},
	6:  {typeCode: byte(protoreflect.Int64Kind)},
	7:  {typeCode: byte(protoreflect.Int64Kind)},
	8:  {typeCode: byte(protoreflect.Int64Kind)},
	9:  {typeCode: byte(protoreflect.Int64Kind)},
	10: {typeCode: byte(protoreflect.Int64Kind)},
	11: {typeCode: byte(protoreflect.Int64Kind)},
	12: {typeCode: byte(protoreflect.BoolKind)},
}

var accountFreezeV2Schema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.EnumKind)},
	2: {typeCode: byte(protoreflect.Int64Kind)},
}

var accountUnFreezeV2Schema = map[uint64]accountFieldSpec{
	1: {typeCode: byte(protoreflect.EnumKind)},
	3: {typeCode: byte(protoreflect.Int64Kind)},
	4: {typeCode: byte(protoreflect.Int64Kind)},
}

// accountSchema mirrors every field of corepb.Account (checked by
// TestAccountVotesSchema against the generated protobuf descriptor) so
// ReadAccountVotes validates native rows as strictly as Unmarshal without
// allocating the protobuf Account graph.
var accountSchema = map[uint64]accountFieldSpec{
	1:  {typeCode: byte(protoreflect.BytesKind)},
	2:  {typeCode: byte(protoreflect.EnumKind)},
	3:  {typeCode: byte(protoreflect.BytesKind)},
	4:  {typeCode: byte(protoreflect.Int64Kind)},
	5:  {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountVoteSchema},
	6:  {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	7:  {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountFrozenSchema},
	8:  {typeCode: byte(protoreflect.Int64Kind)},
	9:  {typeCode: byte(protoreflect.Int64Kind)},
	10: {typeCode: byte(protoreflect.Int64Kind)},
	11: {typeCode: byte(protoreflect.Int64Kind)},
	12: {typeCode: byte(protoreflect.Int64Kind)},
	13: {typeCode: byte(protoreflect.BytesKind)},
	14: {typeCode: byte(protoreflect.BoolKind)},
	15: {typeCode: byte(protoreflect.BoolKind)},
	16: {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountFrozenSchema},
	17: {typeCode: byte(protoreflect.BytesKind)},
	18: {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	19: {typeCode: byte(protoreflect.Int64Kind)},
	20: {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	21: {typeCode: byte(protoreflect.Int64Kind)},
	22: {typeCode: byte(protoreflect.Int64Kind)},
	23: {typeCode: byte(protoreflect.BytesKind)},
	24: {typeCode: byte(protoreflect.Int64Kind)},
	25: {typeCode: byte(protoreflect.BoolKind)},
	26: {typeCode: byte(protoreflect.MessageKind), message: accountResourceSchema},
	30: {typeCode: byte(protoreflect.BytesKind)},
	31: {typeCode: byte(protoreflect.MessageKind), message: accountPermissionSchema},
	32: {typeCode: byte(protoreflect.MessageKind), message: accountPermissionSchema},
	33: {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountPermissionSchema},
	34: {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountFreezeV2Schema},
	35: {typeCode: shapeList | byte(protoreflect.MessageKind), message: accountUnFreezeV2Schema},
	36: {typeCode: byte(protoreflect.Int64Kind)},
	37: {typeCode: byte(protoreflect.Int64Kind)},
	41: {typeCode: byte(protoreflect.Int64Kind)},
	42: {typeCode: byte(protoreflect.Int64Kind)},
	46: {typeCode: byte(protoreflect.Int64Kind)},
	47: {typeCode: byte(protoreflect.MessageKind), message: accountFrozenSchema},
	56: {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	57: {typeCode: byte(protoreflect.BytesKind)},
	58: {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	59: {typeCode: shapeMap | byte(protoreflect.MessageKind)}, // map<string,int64>
	60: {typeCode: byte(protoreflect.BoolKind)},
}

// ReadAccountVotes extracts Account.votes (field 5) and reports whether the
// serialized Account protobuf would be non-empty, validating every native
// field as strictly as Unmarshal without allocating unrelated Account maps,
// permissions, or submessages. Any mismatch falls back to Unmarshal so error
// diagnostics remain identical.
func ReadAccountVotes(data []byte) ([]AccountVote, bool, error) {
	if IsNative(data) {
		if votes, nonEmpty, ok := readNativeAccountVotes(data[len(magic):]); ok {
			return votes, nonEmpty, nil
		}
	}
	var account corepb.Account
	if err := Unmarshal(data, &account); err != nil {
		return nil, false, err
	}
	var votes []AccountVote
	if len(account.Votes) > 0 {
		votes = make([]AccountVote, len(account.Votes))
		for i, v := range account.Votes {
			votes[i] = AccountVote{
				VoteAddress: v.GetVoteAddress(),
				VoteCount:   v.GetVoteCount(),
			}
		}
	}
	return votes, proto.Size(&account) > 0, nil
}

// HasNonEmptyAccountVotes reports whether data decodes to a non-empty Account
// protobuf, applying the exact same native/protobuf validation as
// ReadAccountVotes without allocating the vote slice or copying vote addresses.
func HasNonEmptyAccountVotes(data []byte) (bool, error) {
	if IsNative(data) {
		if nonEmpty, ok := hasNativeNonEmptyAccountVotes(data[len(magic):]); ok {
			return nonEmpty, nil
		}
	}
	var account corepb.Account
	if err := Unmarshal(data, &account); err != nil {
		return false, err
	}
	return proto.Size(&account) > 0, nil
}

func hasNativeNonEmptyAccountVotes(data []byte) (bool, bool) {
	count, data, err := consumeUvarint(data)
	if err != nil || count > uint64(len(accountSchema)) {
		return false, false
	}
	var previous uint64
	for i := uint64(0); i < count; i++ {
		number, rest, err := consumeUvarint(data)
		if err != nil || number <= previous || len(rest) == 0 {
			return false, false
		}
		previous = number
		spec, exists := accountSchema[number]
		if !exists || rest[0] != spec.typeCode {
			return false, false
		}
		payload, rest, err := consumeBytes(rest[1:])
		if err != nil || !validateAccountField(payload, spec) {
			return false, false
		}
		data = rest
	}
	unknownLen, rest, err := consumeUvarint(data)
	if err != nil || unknownLen != uint64(len(rest)) {
		return false, false
	}
	return count > 0 || unknownLen > 0, true
}

func readNativeAccountVotes(data []byte) ([]AccountVote, bool, bool) {
	count, data, err := consumeUvarint(data)
	if err != nil || count > uint64(len(accountSchema)) {
		return nil, false, false
	}
	var (
		previous uint64
		votes    []AccountVote
	)
	for i := uint64(0); i < count; i++ {
		number, rest, err := consumeUvarint(data)
		if err != nil || number <= previous || len(rest) == 0 {
			return nil, false, false
		}
		previous = number
		spec, exists := accountSchema[number]
		if !exists || rest[0] != spec.typeCode {
			return nil, false, false
		}
		payload, rest, err := consumeBytes(rest[1:])
		if err != nil {
			return nil, false, false
		}
		if number == 5 {
			parsed, ok := readNativeVoteList(payload)
			if !ok {
				return nil, false, false
			}
			votes = parsed
		} else if !validateAccountField(payload, spec) {
			return nil, false, false
		}
		data = rest
	}
	unknownLen, rest, err := consumeUvarint(data)
	if err != nil || unknownLen != uint64(len(rest)) {
		return nil, false, false
	}
	nonEmpty := count > 0 || unknownLen > 0
	return votes, nonEmpty, true
}

func validateAccountMessage(data []byte, schema map[uint64]accountFieldSpec) bool {
	count, data, err := consumeUvarint(data)
	if err != nil || count > uint64(len(schema)) {
		return false
	}
	var previous uint64
	for i := uint64(0); i < count; i++ {
		number, rest, err := consumeUvarint(data)
		if err != nil || number <= previous || len(rest) == 0 {
			return false
		}
		previous = number
		spec, exists := schema[number]
		if !exists || rest[0] != spec.typeCode {
			return false
		}
		payload, rest, err := consumeBytes(rest[1:])
		if err != nil || !validateAccountField(payload, spec) {
			return false
		}
		data = rest
	}
	unknownLen, rest, err := consumeUvarint(data)
	return err == nil && unknownLen == uint64(len(rest))
}

func validateAccountField(data []byte, spec accountFieldSpec) bool {
	switch spec.typeCode {
	case byte(protoreflect.BytesKind):
		return len(data) != 0
	case byte(protoreflect.StringKind):
		return len(data) != 0 && utf8.Valid(data)
	case byte(protoreflect.BoolKind):
		return len(data) == 1 && data[0] == 1
	case byte(protoreflect.Int64Kind):
		return len(data) == 8 && binary.BigEndian.Uint64(data) != 0
	case byte(protoreflect.Int32Kind), byte(protoreflect.EnumKind):
		if len(data) != 8 {
			return false
		}
		value := int64(binary.BigEndian.Uint64(data))
		return value != 0 && value >= math.MinInt32 && value <= math.MaxInt32
	case byte(protoreflect.MessageKind):
		return validateAccountMessage(data, spec.message)
	case shapeList | byte(protoreflect.MessageKind):
		count, data, err := consumeUvarint(data)
		if err != nil || count == 0 || count > uint64(len(data)) {
			return false
		}
		for i := uint64(0); i < count; i++ {
			payload, rest, err := consumeBytes(data)
			if err != nil || !validateAccountMessage(payload, spec.message) {
				return false
			}
			data = rest
		}
		return len(data) == 0
	case shapeMap | byte(protoreflect.MessageKind):
		// Every map field on corepb.Account is map<string, int64>.
		count, data, err := consumeUvarint(data)
		if err != nil || count == 0 || count > uint64(len(data)) {
			return false
		}
		var prevKey []byte
		for i := uint64(0); i < count; i++ {
			keyData, rest, err := consumeBytes(data)
			if err != nil || !utf8.Valid(keyData) {
				return false
			}
			valData, rest2, err := consumeBytes(rest)
			if err != nil || len(valData) != 8 {
				return false
			}
			if prevKey != nil && bytes.Compare(prevKey, keyData) >= 0 {
				return false
			}
			prevKey = keyData
			data = rest2
		}
		return len(data) == 0
	default:
		return false
	}
}

func readNativeVoteList(data []byte) ([]AccountVote, bool) {
	count, data, err := consumeUvarint(data)
	if err != nil || count == 0 || count > uint64(len(data)) {
		return nil, false
	}
	votes := make([]AccountVote, 0, int(count))
	for i := uint64(0); i < count; i++ {
		elem, rest, err := consumeBytes(data)
		if err != nil {
			return nil, false
		}
		v, ok := readNativeVote(elem)
		if !ok {
			return nil, false
		}
		votes = append(votes, v)
		data = rest
	}
	if len(data) != 0 {
		return nil, false
	}
	return votes, true
}

func readNativeVote(data []byte) (AccountVote, bool) {
	count, data, err := consumeUvarint(data)
	if err != nil || count > 2 {
		return AccountVote{}, false
	}
	var (
		previous uint64
		vote     AccountVote
	)
	for i := uint64(0); i < count; i++ {
		number, rest, err := consumeUvarint(data)
		if err != nil || number <= previous || number > 2 || len(rest) == 0 {
			return AccountVote{}, false
		}
		previous = number
		typeCode := rest[0]
		payload, rest, err := consumeBytes(rest[1:])
		if err != nil {
			return AccountVote{}, false
		}
		switch number {
		case 1: // vote_address (bytes)
			if typeCode != byte(protoreflect.BytesKind) || len(payload) == 0 {
				return AccountVote{}, false
			}
			vote.VoteAddress = append([]byte(nil), payload...)
		case 2: // vote_count (int64)
			if typeCode != byte(protoreflect.Int64Kind) || len(payload) != 8 {
				return AccountVote{}, false
			}
			val := int64(binary.BigEndian.Uint64(payload))
			if val == 0 {
				return AccountVote{}, false
			}
			vote.VoteCount = val
		}
		data = rest
	}
	unknownLen, rest, err := consumeUvarint(data)
	if err != nil || unknownLen != uint64(len(rest)) {
		return AccountVote{}, false
	}
	return vote, true
}
