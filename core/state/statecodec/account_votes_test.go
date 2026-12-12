package statecodec

import (
	"bytes"
	"testing"

	corepb "github.com/tronprotocol/go-tron/proto/core"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestAccountVotesSchema(t *testing.T) {
	var check func(protoreflect.MessageDescriptor, map[uint64]accountFieldSpec)
	check = func(desc protoreflect.MessageDescriptor, schema map[uint64]accountFieldSpec) {
		t.Helper()
		if desc.Fields().Len() != len(schema) {
			t.Fatalf("%s schema has %d fields, validator has %d; update account_votes.go", desc.FullName(), desc.Fields().Len(), len(schema))
		}
		for i := 0; i < desc.Fields().Len(); i++ {
			fd := desc.Fields().Get(i)
			num := uint64(fd.Number())
			spec, ok := schema[num]
			if !ok {
				t.Fatalf("%s field %d (%s) missing from account_votes validator", desc.FullName(), num, fd.Name())
			}
			wantShape := shapeScalar
			if fd.IsMap() {
				wantShape = shapeMap
				if fd.MapKey().Kind() != protoreflect.StringKind || fd.MapValue().Kind() != protoreflect.Int64Kind {
					t.Fatalf("%s map field %d (%s) is not map<string,int64>; update account_votes validator", desc.FullName(), num, fd.Name())
				}
			} else if fd.IsList() {
				wantShape = shapeList
			}
			wantType := wantShape | byte(fd.Kind())
			if spec.typeCode != wantType {
				t.Fatalf("%s field %d (%s) typeCode=%#x, want %#x", desc.FullName(), num, fd.Name(), spec.typeCode, wantType)
			}
			if !fd.IsMap() && fd.Kind() == protoreflect.MessageKind {
				check(fd.Message(), spec.message)
			}
		}
	}
	check(new(corepb.Account).ProtoReflect().Descriptor(), accountSchema)
}

func TestReadAccountVotesMatchesUnmarshal(t *testing.T) {
	cases := []*corepb.Account{
		{},
		{
			Address: []byte{0x41, 0x01, 0x02},
			Balance: 100,
		},
		{
			AccountName: []byte("alice"),
			Type:        corepb.AccountType_Contract,
			Address:     []byte{0x41, 0x01, 0x02},
			Balance:     100,
			Votes: []*corepb.Vote{
				{VoteAddress: []byte{0x41, 0xaa}, VoteCount: 123},
				{VoteAddress: []byte{0x41, 0xbb}, VoteCount: -5},
				{},
			},
			Asset:              map[string]int64{"t1": 10, "t2": 0},
			AssetV2:            map[string]int64{"1000001": 99},
			Frozen:             []*corepb.Account_Frozen{{FrozenBalance: 500, ExpireTime: 1000}, {}},
			AssetOptimized:     true,
			IsWitness:          true,
			NetWindowOptimized: true,
			AccountResource: &corepb.Account_AccountResource{
				EnergyUsage:            77,
				FrozenBalanceForEnergy: &corepb.Account_Frozen{FrozenBalance: 10},
				EnergyWindowOptimized:  true,
			},
			OwnerPermission: &corepb.Permission{
				Type:           corepb.Permission_Owner,
				Id:             1,
				PermissionName: "owner",
				Threshold:      1,
				Keys:           []*corepb.Key{{Address: []byte{0x41, 0x01}, Weight: 1}},
			},
			ActivePermission: []*corepb.Permission{
				{Type: corepb.Permission_Active, Id: 2, PermissionName: "active", Threshold: 2, Operations: []byte{0xff}},
			},
			FrozenV2:   []*corepb.Account_FreezeV2{{Type: corepb.ResourceCode_ENERGY, Amount: 42}},
			UnfrozenV2: []*corepb.Account_UnFreezeV2{{Type: corepb.ResourceCode_BANDWIDTH, UnfreezeAmount: 11, UnfreezeExpireTime: 22}},
		},
	}
	withUnknown := &corepb.Account{
		Votes: []*corepb.Vote{{VoteAddress: []byte{0x41, 0xcc}, VoteCount: 7}},
	}
	withUnknown.ProtoReflect().SetUnknown([]byte{0x98, 0x07, 0x01})
	cases = append(cases, withUnknown)

	for i, acct := range cases {
		raw, err := Marshal(acct)
		if err != nil {
			t.Fatalf("case %d: Marshal: %v", i, err)
		}
		// Must stay on native fast path (no fallback needed for valid rows).
		if _, _, fastOK := readNativeAccountVotes(raw[len(magic):]); !fastOK {
			t.Fatalf("case %d: valid native row unexpectedly missed fast path", i)
		}
		gotVotes, gotNonEmpty, err := ReadAccountVotes(raw)
		if err != nil {
			t.Fatalf("case %d: ReadAccountVotes: %v", i, err)
		}
		var want corepb.Account
		if err := Unmarshal(raw, &want); err != nil {
			t.Fatalf("case %d: Unmarshal: %v", i, err)
		}
		wantNonEmpty := proto.Size(&want) > 0
		if gotNonEmpty != wantNonEmpty {
			t.Fatalf("case %d: nonEmpty=%v, want %v", i, gotNonEmpty, wantNonEmpty)
		}
		if len(gotVotes) != len(want.Votes) {
			t.Fatalf("case %d: len(votes)=%d, want %d", i, len(gotVotes), len(want.Votes))
		}
		for j := range gotVotes {
			if !bytes.Equal(gotVotes[j].VoteAddress, want.Votes[j].GetVoteAddress()) ||
				gotVotes[j].VoteCount != want.Votes[j].GetVoteCount() {
				t.Fatalf("case %d vote[%d] = %+v, want %+v", i, j, gotVotes[j], want.Votes[j])
			}
		}
	}

	// Non-native / corrupt inputs (including corruption in non-field-5 fields!)
	// must fail with the exact same error as Unmarshal.
	withMagic := func(body ...byte) []byte {
		return append(append([]byte(nil), magic[:]...), body...)
	}
	badInputs := [][]byte{
		nil,
		{},
		[]byte("not-native"),
		withMagic(0xff, 0xff),
		withMagic(1, 5, shapeScalar|1, 1, 0, 0), // wrong typeCode on field 5
		withMagic(1, 99, byte(protoreflect.Int64Kind), 8, 0, 0, 0, 0, 0, 0, 0, 1, 0),                           // unknown field 99
		withMagic(1, 4, byte(protoreflect.Int64Kind), 8, 0, 0, 0, 0, 0, 0, 0, 0, 0),                            // explicit zero Balance
		withMagic(1, 4, byte(protoreflect.Int64Kind), 3, 1, 2, 3, 0),                                           // truncated int64 Balance
		withMagic(1, 14, byte(protoreflect.BoolKind), 1, 2, 0),                                                 // invalid bool 0x02
		withMagic(1, 6, shapeMap|byte(protoreflect.MessageKind), 1, 0, 0),                                      // empty map
		withMagic(1, 6, shapeMap|byte(protoreflect.MessageKind), 11, 1, 1, 0xff, 8, 0, 0, 0, 0, 0, 0, 0, 1, 0), // invalid UTF-8 map key
	}
	for i, bad := range badInputs {
		var want corepb.Account
		wantErr := Unmarshal(bad, &want)
		_, _, gotErr := ReadAccountVotes(bad)
		if wantErr == nil {
			t.Fatalf("bad[%d] unexpectedly accepted by Unmarshal", i)
		}
		if gotErr == nil || gotErr.Error() != wantErr.Error() {
			t.Fatalf("bad[%d]: gotErr=%v wantErr=%v", i, gotErr, wantErr)
		}
	}
}
